package gateway

import (
	"context"
	"io"
	"maps"
	"time"
)

// All event writes share streamOutput's heartbeat lock. A terminal error can
// also arrive after a heartbeat but before the first upstream delta.
func (s *responseState) emitLocked(out *streamOutput, event string, fields obj) {
	if s.disconnected {
		return
	}
	event = "response." + event
	fields["type"], fields["sequence_number"] = event, s.seq
	s.seq++
	b := append([]byte("event: "+event+"\ndata: "), encode(fields)...)
	if !out.writeLocked(append(b, '\n', '\n')) {
		s.disconnected = true
	}
}

func (s *responseState) startLocked(out *streamOutput) {
	if s.seq == 0 {
		s.emitLocked(out, "created", obj{"response": s.base})
		s.emitLocked(out, "in_progress", obj{"response": s.base})
	}
}

func (s *responseState) failLocked(out *streamOutput, p *problem) {
	s.startLocked(out)
	s.base["status"] = "failed"
	s.base["completed_at"] = nil
	s.base["error"] = obj{"code": p.Code, "message": p.Message}
	s.emitLocked(out, "failed", obj{"response": s.base})
}

func (s *responseState) deltaLocked(out *streamOutput, i *responseItem, value string) {
	fields := obj{"item_id": i.id, "output_index": i.index, "delta": value}
	event := i.kind
	switch i.kind {
	case "function_call":
		event = "function_call_arguments"
	case "reasoning":
		event = "reasoning_summary_text"
		fields["summary_index"] = 0
	default:
		fields["content_index"] = 0
		if i.kind == "output_text" {
			fields["logprobs"] = []any{}
		}
	}
	s.emitLocked(out, event+".delta", fields)
}

func (s *responseState) doneLocked(out *streamOutput) {
	out.closed = true
	out.stop()
	for _, i := range s.items {
		key := obj{"output_index": i.index, "item_id": i.id}
		value := i.value.String()
		switch i.kind {
		case "function_call":
			if s.base["status"] == "completed" {
				key["name"], key["arguments"] = i.name, value
				s.emitLocked(out, "function_call_arguments.done", key)
			}
		case "reasoning":
			key["summary_index"], key["text"] = 0, value
			s.emitLocked(out, "reasoning_summary_text.done", key)
			delete(key, "text")
			key["part"] = i.part(value)
			s.emitLocked(out, "reasoning_summary_part.done", key)
		default:
			key["content_index"] = 0
			if i.kind == "refusal" {
				key["refusal"] = value
			} else {
				key["text"], key["logprobs"] = value, []any{}
			}
			s.emitLocked(out, i.kind+".done", key)
			s.emitLocked(out, "content_part.done", obj{"item_id": i.id, "output_index": i.index, "content_index": 0, "part": i.part(value)})
		}
		s.emitLocked(out, "output_item.done", obj{"output_index": i.index, "item": list(s.base["output"])[i.index]})
	}
	s.emitLocked(out, str(s.base["status"]), obj{"response": s.base})
}

func (g *gateway) relayResponses(ctx context.Context, x *call, body io.Reader, c Config, observe func(*problem)) (res result) {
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
	s, out := x.response, x.output
	res.usage = obj{}
	var tail string
	size := 0
	for {
		select {
		case <-ctx.Done():
			res.p = netProblem(ctx.Err())
			return
		case <-timer.C:
			res.p = netProblem(context.DeadlineExceeded)
			return
		case f, ok := <-frames:
			if ctx.Err() != nil {
				res.p = netProblem(ctx.Err())
				return
			}
			if f.err != nil || !ok && s.finish == "" {
				res.p = fail(502, "incomplete_stream", "upstream stream ended prematurely")
				return
			}
			if !ok || string(f.data) == "[DONE]" {
				if s.seq == 0 || len(s.items) == 0 && s.finish == "" {
					res.p = fail(502, "incomplete_stream", "upstream stream contained no output")
					return
				}
				if _, res.p = g.finishResponse(x, res.usage); res.p != nil {
					return
				}
				out.mu.Lock()
				s.doneLocked(out)
				out.mu.Unlock()
				if s.disconnected {
					res.p = fail(499, "cancelled", "client disconnected")
				}
				return
			}
			timer.Reset(seconds(idle))
			if len(f.data) == 0 {
				continue
			}
			size += len(f.data)
			if size > 64<<20 {
				res.p = fail(502, "response_too_large", "upstream stream exceeds size limit")
				return
			}
			m, p := decodeStreamFrame(f)
			if p != nil {
				res.p = p
				return
			}
			maps.Copy(res.usage, object(m["usage"]))
			choices := list(m["choices"])
			if len(choices) == 0 {
				continue
			}
			if len(choices) != 1 {
				res.p = invalidCompletion()
				return
			}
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
			out.mu.Lock()
			s.startLocked(out)
			res.sent = true
			res.p = s.consume(out, object(choices[0]))
			out.mu.Unlock()
			if s.disconnected {
				res.p = fail(499, "cancelled", "client disconnected")
			}
			if res.p != nil {
				return
			}
		}
	}
}
