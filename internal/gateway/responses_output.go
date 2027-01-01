package gateway

import (
	"strings"
	"time"
)

// JSON responses and SSE use the same accumulator and validation. Each tool
// has its own slot because a provider may interleave argument deltas.
type responseState struct {
	base                     obj
	items                    []*responseItem
	text, reasoning, refusal *responseItem
	tools                    map[int]*responseItem
	finish                   string
	seq                      int
	disconnected             bool
}

type responseItem struct {
	kind, id, name, callID string
	index                  int
	value                  strings.Builder
}

func (i *responseItem) part(value string) obj {
	switch i.kind {
	case "reasoning":
		return obj{"type": "summary_text", "text": value}
	case "refusal":
		return obj{"type": "refusal", "refusal": value}
	default:
		return obj{"type": "output_text", "text": value, "annotations": []any{}, "logprobs": []any{}}
	}
}

func (i *responseItem) snapshot(status string) obj {
	m := obj{"id": i.id, "type": i.kind, "status": status}
	switch i.kind {
	case "function_call":
		m["name"], m["call_id"], m["arguments"] = i.name, i.callID, ""
		if status == "completed" {
			m["arguments"] = i.value.String()
		}
	case "reasoning":
		m["summary"] = []any{}
		if status != "in_progress" {
			m["summary"] = []any{i.part(i.value.String())}
		}
	default:
		m["type"], m["role"], m["content"] = "message", "assistant", []any{}
		if status != "in_progress" {
			m["content"] = []any{i.part(i.value.String())}
		}
	}
	return m
}

func (s *responseState) add(out *streamOutput, i *responseItem) {
	i.index = len(s.items)
	s.items = append(s.items, i)
	if out == nil {
		return
	}
	s.emitLocked(out, "output_item.added", obj{"output_index": i.index, "item": i.snapshot("in_progress")})
	if i.kind == "function_call" {
		return
	}
	event, key := "content_part.added", "content_index"
	if i.kind == "reasoning" {
		event, key = "reasoning_summary_part.added", "summary_index"
	}
	s.emitLocked(out, event, obj{"item_id": i.id, "output_index": i.index, key: 0, "part": i.part("")})
}

func (s *responseState) appendText(out *streamOutput, slot **responseItem, kind, value string) {
	if value == "" {
		return
	}
	if *slot == nil {
		prefix := "msg_"
		if kind == "reasoning" {
			prefix = "rs_"
		}
		*slot = &responseItem{kind: kind, id: prefix + nonce(12)}
		s.add(out, *slot)
	}
	i := *slot
	i.value.WriteString(value)
	if out != nil {
		s.deltaLocked(out, i, value)
	}
}

func invalidCompletion() *problem {
	return fail(502, "unexpected_response", "invalid upstream completion or tool call")
}

func (s *responseState) tool(out *streamOutput, index int, raw obj) *problem {
	if raw == nil || raw["type"] != nil && raw["type"] != "" && raw["type"] != "function" {
		return invalidCompletion()
	}
	if raw["index"] != nil && (decode(encode(raw["index"]), &index) != nil || index < 0 || index >= 128) {
		return invalidCompletion()
	}
	t := s.tools[index]
	if t == nil {
		if len(s.tools) >= 128 {
			return invalidCompletion()
		}
		t = &responseItem{kind: "function_call", index: -1, id: "fc_" + nonce(12)}
		s.tools[index] = t
	}
	fn := object(raw["function"])
	if id := anthStr(raw["id"]); id != "" {
		if len(id) > 512 || strings.TrimSpace(id) == "" || t.callID != "" && id != t.callID {
			return invalidCompletion()
		}
		t.callID = id
	}
	if name := anthStr(fn["name"]); name != "" {
		if !functionName.MatchString(name) || t.name != "" && t.name != name {
			return invalidCompletion()
		}
		t.name = name
	}
	args, ok := fn["arguments"].(string)
	if !ok && fn["arguments"] != nil {
		return invalidCompletion()
	}
	t.value.WriteString(args)
	if t.index < 0 {
		if t.name == "" || t.callID == "" {
			return nil
		}
		for _, other := range s.tools {
			if t != other && t.callID == other.callID {
				return invalidCompletion()
			}
		}
		s.add(out, t)
		args = t.value.String()
	}
	if out != nil && args != "" {
		s.deltaLocked(out, t, args)
	}
	return nil
}

func (s *responseState) consume(out *streamOutput, choice obj) *problem {
	d := object(choice["delta"])
	if d == nil {
		d = object(choice["message"])
	}
	if d == nil && choice["finish_reason"] == nil {
		return invalidCompletion()
	}
	tools := list(d["tool_calls"])
	if d["function_call"] != nil || d["tool_calls"] != nil && tools == nil {
		return invalidCompletion()
	}
	content, ok := d["content"].(string)
	if !ok && d["content"] != nil {
		return invalidCompletion()
	}
	refusal := anthStr(d["refusal"])
	reasoning := anthStr(d["reasoning_content"])
	if reasoning == "" {
		reasoning = anthStr(d["reasoning"])
	}
	if s.finish != "" && (content != "" || reasoning != "" || refusal != "" || len(tools) > 0) {
		return invalidCompletion()
	}
	s.appendText(out, &s.reasoning, "reasoning", reasoning)
	s.appendText(out, &s.text, "output_text", content)
	s.appendText(out, &s.refusal, "refusal", refusal)
	for index, raw := range tools {
		if p := s.tool(out, index, object(raw)); p != nil {
			return p
		}
	}
	if reason := anthStr(choice["finish_reason"]); reason != "" {
		if s.finish != "" && s.finish != reason {
			return invalidCompletion()
		}
		s.finish = reason
	}
	return nil
}

func responseUsage(raw obj) obj {
	u := usageDetails(raw)
	in := int(number(first(u, "prompt_tokens", "input_tokens")))
	out := int(number(first(u, "completion_tokens", "output_tokens")))
	total, ok := u["total_tokens"].(int)
	if !ok {
		total = in + out
	}
	detail := func(primary, alt, key string) int {
		if v, ok := object(u[primary])[key].(int); ok {
			return v
		}
		return int(number(object(u[alt])[key]))
	}
	return obj{"input_tokens": in, "output_tokens": out, "total_tokens": total,
		"input_tokens_details":  obj{"cached_tokens": detail("prompt_tokens_details", "input_tokens_details", "cached_tokens")},
		"output_tokens_details": obj{"reasoning_tokens": detail("completion_tokens_details", "output_tokens_details", "reasoning_tokens")}}
}

func (s *responseState) history(x *call) []byte {
	messages := list(x.data["messages"])
	if s.base["instructions"] != nil {
		messages = messages[1:]
	}
	assistant := obj{"role": "assistant", "content": nil}
	var calls []any
	var reasoning strings.Builder
	for _, i := range s.items {
		switch i.kind {
		case "reasoning":
			reasoning.WriteString(i.value.String())
		case "output_text", "refusal":
			assistant["content"] = anthStr(assistant["content"]) + i.value.String()
		case "function_call":
			calls = append(calls, obj{"id": i.callID, "type": "function", "function": obj{"name": i.name, "arguments": i.value.String()}})
		}
	}
	if reasoning.Len() > 0 {
		assistant["reasoning_content"] = reasoning.String()
	}
	if len(calls) > 0 {
		assistant["tool_calls"] = calls
	}
	return encode(append(messages, assistant))
}

// Validate the entire turn before emitting any completed tool calls. Truncated
// and filtered responses never contain executable arguments or enter history.
func (g *gateway) finishResponse(x *call, usage obj) ([]byte, *problem) {
	s := x.response
	status := "completed"
	switch s.finish {
	case "length", "content_filter":
		status = "incomplete"
		reason := s.finish
		if reason == "length" {
			reason = "max_output_tokens"
		}
		s.base["incomplete_details"] = obj{"reason": reason}
	case "", "stop", "tool_calls":
		if x.stream && (len(s.items) == 0 || len(s.tools) > 0 && s.finish == "") {
			return nil, fail(502, "incomplete_stream", "upstream stream contained no output or unconfirmed tool calls")
		}
		if s.text == nil && s.refusal == nil && len(s.tools) == 0 || s.finish == "tool_calls" && len(s.tools) == 0 || s.refusal != nil && len(s.tools) > 0 {
			return nil, invalidCompletion()
		}
		for _, t := range s.tools {
			if t.index < 0 || !validFunctionArgs(t.value.String()) {
				return nil, invalidCompletion()
			}
		}
		s.base["completed_at"] = time.Now().Unix()
	default:
		return nil, invalidCompletion()
	}
	items := make([]any, 0, len(s.items))
	for _, i := range s.items {
		items = append(items, i.snapshot(status))
	}
	s.base["output"], s.base["status"], s.base["usage"] = items, status, responseUsage(usage)
	var body []byte
	if !x.stream || s.base["store"] == true && status == "completed" {
		body = encode(s.base)
	}
	if s.base["store"] == true && status == "completed" {
		if p := g.responses.put(str(s.base["id"]), savedResponse{body: body, history: s.history(x), session: x.session}); p != nil {
			return nil, p
		}
	}
	return body, nil
}

func (g *gateway) completeResponse(x *call, m obj) ([]byte, *problem) {
	choices := list(m["choices"])
	if len(choices) != 1 {
		return nil, invalidCompletion()
	}
	if p := x.response.consume(nil, object(choices[0])); p != nil {
		return nil, p
	}
	return g.finishResponse(x, object(m["usage"]))
}
