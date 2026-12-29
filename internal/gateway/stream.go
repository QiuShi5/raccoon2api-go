package gateway

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"time"
)

type frame struct {
	raw, data []byte
	event     string
	err       error
}

func scanFrames(ctx context.Context, r io.Reader, out chan<- frame) {
	defer close(out)
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 32768), 8<<20)
	var raw, data bytes.Buffer
	event := ""
	emit := func(err error) bool {
		f := frame{raw: bytes.Clone(raw.Bytes()), data: bytes.TrimSpace(bytes.Clone(data.Bytes())), event: event, err: err}
		raw.Reset()
		data.Reset()
		event = ""
		select {
		case <-ctx.Done():
			return false
		case out <- f:
			return true
		}
	}
	for s.Scan() {
		line := s.Text()
		if line == "" {
			if raw.Len() > 0 && !emit(nil) {
				return
			}
			continue
		}
		if raw.Len()+len(line) > 8<<20 {
			emit(fmt.Errorf("SSE event too large"))
			return
		}
		raw.WriteString(line)
		raw.WriteByte('\n')
		if v, ok := strings.CutPrefix(line, "data:"); ok {
			data.WriteString(strings.TrimPrefix(v, " "))
			data.WriteByte('\n')
		}
		if v, ok := strings.CutPrefix(line, "event:"); ok {
			event = strings.TrimSpace(v)
		}
	}
	if s.Err() != nil {
		emit(s.Err())
	} else if raw.Len() > 0 {
		emit(nil)
	}
}
func relay(ctx context.Context, w http.ResponseWriter, body io.Reader, anth bool, c Config, observe func(*problem)) (res result) {
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	frames := make(chan frame, 1)
	go scanFrames(streamCtx, body, frames)
	idle := c.BodyTimeout
	if idle == 0 {
		idle = c.StreamTimeout
	}
	timer := time.NewTimer(seconds(idle))
	defer timer.Stop()
	var beat <-chan time.Time
	if c.Heartbeat > 0 {
		t := time.NewTicker(seconds(c.Heartbeat))
		defer t.Stop()
		beat = t.C
	}
	rc := http.NewResponseController(w)
	send := func(b []byte) bool {
		if !res.sent {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.Header().Set("X-Accel-Buffering", "no")
			w.WriteHeader(200)
			res.sent = true
		}
		_ = rc.SetWriteDeadline(time.Now().Add(30 * time.Second))
		_, e := w.Write(b)
		if e == nil {
			e = rc.Flush()
		}
		_ = rc.SetWriteDeadline(time.Time{})
		if e != nil {
			res.p = fail(499, "cancelled", "client disconnected")
			return false
		}
		return true
	}
	done := []byte("data: [DONE]\n\n")
	if anth {
		done = []byte("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	}
	defer func() {
		observe(res.p)
		if !res.sent || res.p == nil || res.p.Status == 499 {
			return
		}
		payload := obj{"error": obj{"message": res.p.Message, "code": res.p.Code, "type": "server_error"}}
		prefix := "data: "
		if anth {
			prefix = "event: error\ndata: "
			payload["type"] = "error"
			object(payload["error"])["type"] = "api_error"
		}
		if send([]byte(prefix + string(encode(payload)) + "\n\n")) {
			send(done)
		}
	}()
	var tail string
	last := time.Now()
	finished := false
	res.usage = obj{}
	for {
		select {
		case <-ctx.Done():
			res.p = netProblem(ctx.Err())
			return
		case <-timer.C:
			res.p = netProblem(context.DeadlineExceeded)
			return
		case <-beat:
			if res.sent && time.Since(last) >= seconds(c.Heartbeat) {
				if !send([]byte(": keep-alive\n\n")) {
					return
				}
			}
		case f, ok := <-frames:
			if !ok || f.err != nil {
				if !ok && finished {
					send(done)
					return
				}
				res.p = fail(502, "incomplete_stream", "upstream stream ended prematurely")
				return
			}
			timer.Reset(seconds(idle))
			last = time.Now()
			if len(f.data) == 0 {
				if res.sent && !send(append(f.raw, '\n')) {
					return
				}
				continue
			}
			if string(f.data) == "[DONE]" {
				send(done)
				return
			}
			var m obj
			if decode(f.data, &m) != nil || m == nil {
				if f.event == "error" || restrictedMessage(string(f.data)) {
					res.p = classifyText(502, string(f.data))
				} else {
					res.p = fail(502, "bad_stream", "invalid SSE JSON")
				}
				return
			}
			if p := classify(200, m); p != nil {
				res.p = p
				return
			}
			if f.event == "error" || m["type"] == "error" {
				res.p = classify(502, m)
				return
			}
			maps.Copy(res.usage, object(object(m["message"])["usage"]))
			maps.Copy(res.usage, object(m["usage"]))
			if c.Guard {
				tail += outputText(m)
				if len(tail) > 8192 {
					tail = tail[len(tail)-8192:]
				}
				if looping(tail) {
					res.p = fail(502, "loop_guard", "repetitive upstream output")
					return
				}
			}
			for _, choice := range list(m["choices"]) {
				if object(choice)["finish_reason"] != nil {
					finished = true
				}
			}
			if object(m["delta"])["stop_reason"] != nil {
				finished = true
			}
			if !send(append(f.raw, '\n')) {
				return
			}
			if anth && (m["type"] == "message_stop" || f.event == "message_stop") {
				return
			}
		}
	}
}
