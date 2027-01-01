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
	"sync"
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

// The heartbeat covers admission and upstream headers as well as the body.
// The first write commits HTTP 200. Before that point we can still return an
// ordinary HTTP error. All subsequent errors are sent as SSE events.
type streamOutput struct {
	response     *responseState
	w            http.ResponseWriter
	mu           sync.Mutex
	sent, closed bool
	last         time.Time
	anth         bool
	expected     int
	stop         context.CancelFunc
}

func newStreamOutput(ctx context.Context, w http.ResponseWriter, anth bool, n, interval int, abort context.CancelFunc) *streamOutput {
	ctx, stop := context.WithCancel(ctx)
	s := &streamOutput{w: w, anth: anth, expected: max(1, n), last: time.Now(), stop: stop}
	if interval > 0 {
		go func() {
			gap := seconds(interval)
			t := time.NewTimer(gap)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					s.mu.Lock()
					if s.closed || ctx.Err() != nil {
						s.mu.Unlock()
						return
					}
					remaining := gap - time.Since(s.last)
					if remaining <= 0 {
						if !s.writeLocked([]byte(": keep-alive\n\n")) {
							s.mu.Unlock()
							abort()
							return
						}
						remaining = gap
					}
					t.Reset(remaining)
					s.mu.Unlock()
				}
			}
		}()
	}
	return s
}

func (s *streamOutput) writeLocked(b []byte) bool {
	if !s.sent {
		s.w.Header().Set("Content-Type", "text/event-stream")
		s.w.Header().Set("Cache-Control", "no-cache")
		s.w.Header().Set("X-Accel-Buffering", "no")
		s.w.WriteHeader(200)
		s.sent = true
	}
	rc := http.NewResponseController(s.w)
	_ = rc.SetWriteDeadline(time.Now().Add(30 * time.Second))
	_, err := s.w.Write(b)
	if err == nil {
		err = rc.Flush()
	}
	_ = rc.SetWriteDeadline(time.Time{})
	s.last = time.Now()
	return err == nil
}
func (s *streamOutput) done() []byte {
	if s.anth {
		return []byte("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	}
	return []byte("data: [DONE]\n\n")
}
func (s *streamOutput) finish(res *result) {
	s.stop()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	res.sent = s.sent
	if s.sent && res.p != nil && res.p.Status != 499 {
		if s.response != nil {
			s.response.failLocked(s, res.p)
			return
		}
		payload := obj{"error": obj{"message": res.p.Message, "code": res.p.Code, "type": "server_error"}}
		prefix := "data: "
		if s.anth {
			prefix = "event: error\ndata: "
			payload["type"] = "error"
			object(payload["error"])["type"] = "api_error"
		}
		if s.writeLocked([]byte(prefix + string(encode(payload)) + "\n\n")) {
			// Anthropic clients treat message_stop as a successful terminal
			// event. An error stream must end at the error event so callers do
			// not mistake a failed generation for a completed message.
			if !s.anth {
				s.writeLocked(s.done())
			}
		}
	}
}

func decodeStreamFrame(f frame) (obj, *problem) {
	var m obj
	if decode(f.data, &m) != nil || m == nil {
		if f.event == "error" || restrictedMessage(string(f.data)) {
			return nil, classifyText(502, string(f.data))
		}
		return nil, fail(502, "bad_stream", "invalid SSE JSON")
	}
	if p := classify(200, m); p != nil {
		return nil, p
	}
	if f.event == "error" || m["type"] == "error" {
		return nil, classify(502, m)
	}
	return m, nil
}

func relay(ctx context.Context, out *streamOutput, body io.Reader, c Config, observe func(*problem)) (res result) {
	anth := out.anth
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
	defer func() { observe(res.p) }()
	send := func(b []byte, terminal bool) bool {
		out.mu.Lock()
		defer out.mu.Unlock()
		res.sent = true
		if terminal {
			out.closed = true
			out.stop()
		}
		if !out.writeLocked(b) {
			res.p = fail(499, "cancelled", "client disconnected")
			return false
		}
		return true
	}
	done := out.done()
	var tail string
	stopped := false
	choices := make(map[int]bool)
	complete := func() bool {
		if anth {
			return stopped
		}
		if len(choices) < out.expected {
			return false
		}
		for _, finished := range choices {
			if !finished {
				return false
			}
		}
		return true
	}
	res.usage = obj{}
	for {
		select {
		case <-ctx.Done():
			res.p = netProblem(ctx.Err())
			return
		case <-timer.C:
			res.p = netProblem(context.DeadlineExceeded)
			return
		case f, ok := <-frames:
			if !ok || f.err != nil {
				if ctx.Err() != nil {
					res.p = netProblem(ctx.Err())
					return
				}
				if !ok && complete() {
					send(done, true)
					return
				}
				res.p = fail(502, "incomplete_stream", "upstream stream ended prematurely")
				return
			}
			timer.Reset(seconds(idle))
			if len(f.data) == 0 {
				if res.sent && !send(append(f.raw, '\n'), false) {
					return
				}
				continue
			}
			if string(f.data) == "[DONE]" {
				if !anth && (len(choices) == 0 || (out.expected > 1 || len(choices) > 1) && !complete()) {
					res.p = fail(502, "incomplete_stream", "upstream choices incomplete")
					return
				}
				send(done, true)
				return
			}
			m, p := decodeStreamFrame(f)
			if p != nil {
				res.p = p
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
			for i, raw := range list(m["choices"]) {
				choice := object(raw)
				if choice["index"] != nil {
					i = int(number(choice["index"]))
				}
				choices[i] = choices[i] || str(choice["finish_reason"]) != ""
			}
			if object(m["delta"])["stop_reason"] != nil {
				stopped = true
			}
			if !anth {
				f.raw = cleanToolDelta(f.raw, m)
			}
			terminal := anth && (m["type"] == "message_stop" || f.event == "message_stop")
			if !send(append(f.raw, '\n'), terminal) || terminal {
				return
			}
		}
	}
}
