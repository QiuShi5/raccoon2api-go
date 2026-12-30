package gateway

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func responseContent(v any, images bool) (any, *problem) {
	if text, ok := v.(string); ok {
		return text, nil
	}
	invalid := func() (any, *problem) {
		return nil, fail(400, "input", "expected text or supported message content parts")
	}
	if len(list(v)) == 0 {
		return invalid()
	}
	var parts []any
	var text strings.Builder
	hasImage := false
	for _, raw := range list(v) {
		part := object(raw)
		switch part["type"] {
		case "input_text", "output_text", "text", "refusal":
			key := "text"
			if part["type"] == "refusal" {
				key = "refusal"
			}
			s, ok := part[key].(string)
			if !ok {
				return invalid()
			}
			text.WriteString(s)
			parts = append(parts, obj{"type": "text", "text": s})
		case "input_image":
			src := anthStr(part["image_url"])
			u, err := url.Parse(src)
			if !images || err != nil || !(strings.HasPrefix(src, "data:image/") || (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" && u.User == nil) {
				return invalid()
			}
			image := obj{"url": src}
			if d := part["detail"]; d != nil {
				image["detail"] = d
			}
			hasImage = true
			parts = append(parts, obj{"type": "image_url", "image_url": image})
		default:
			return invalid()
		}
	}
	if !hasImage {
		return text.String(), nil
	}
	return parts, nil
}

func validFunctionArgs(args string) bool {
	return strings.HasPrefix(strings.TrimSpace(args), "{") && json.Valid([]byte(args))
}

func responseReasoningText(item obj) string {
	var b strings.Builder
	for _, field := range []string{"summary", "content"} {
		for _, raw := range list(item[field]) {
			part := object(raw)
			if part == nil {
				continue
			}
			if s := anthStr(part["text"]); s != "" {
				b.WriteString(s)
			}
		}
	}
	if b.Len() == 0 {
		if s := anthStr(item["text"]); s != "" {
			b.WriteString(s)
		}
	}
	return b.String()
}

func responseInput(input any) ([]any, *problem) {
	if s, ok := input.(string); ok {
		return []any{obj{"role": "user", "content": s}}, nil
	}
	var messages []any
	pendingReasoning := ""
	appendReasoning := func(msg obj) {
		if pendingReasoning == "" {
			return
		}
		msg["reasoning_content"] = anthStr(msg["reasoning_content"]) + pendingReasoning
		pendingReasoning = ""
	}
	for _, raw := range list(input) {
		item := object(raw)
		if item == nil {
			return nil, fail(400, "input", "invalid input item")
		}
		switch item["type"] {
		case nil, "message":
			role := anthStr(item["role"])
			switch role {
			case "user", "assistant", "system", "developer":
			default:
				return nil, fail(400, "input", "invalid message role")
			}
			content, p := responseContent(item["content"], role == "user")
			if p != nil {
				return nil, p
			}
			msg := obj{"role": role, "content": content}
			if role == "assistant" {
				appendReasoning(msg)
			} else {
				pendingReasoning = ""
			}
			messages = append(messages, msg)
		case "function_call":
			name, args := anthStr(item["name"]), anthStr(item["arguments"])
			if !functionName.MatchString(name) || !validFunctionArgs(args) || item["status"] == "incomplete" {
				return nil, fail(400, "input", "invalid function call")
			}
			tool := obj{"id": item["call_id"], "type": "function", "function": obj{"name": name, "arguments": args}}
			// Responses API emits assistant reasoning, text, and function_call as sibling items
			// for the same turn. Merge them into a single OpenAI assistant message so upstream
			// models do not see split text-only assistant turns followed by separate tool turns.
			if n := len(messages); n > 0 {
				if prev := object(messages[n-1]); prev != nil && prev["role"] == "assistant" {
					appendReasoning(prev)
					prev["tool_calls"] = append(list(prev["tool_calls"]), tool)
					continue
				}
			}
			msg := obj{"role": "assistant", "content": nil, "tool_calls": []any{tool}}
			appendReasoning(msg)
			messages = append(messages, msg)
		case "function_call_output":
			pendingReasoning = ""
			content, p := responseContent(item["output"], false)
			if p != nil {
				return nil, p
			}
			messages = append(messages, obj{"role": "tool", "tool_call_id": item["call_id"], "content": content})
		case "reasoning":
			if s := responseReasoningText(item); s != "" {
				pendingReasoning += s
			}
		default:
			return nil, fail(400, "input", "unsupported Responses input item")
		}
	}
	if len(messages) == 0 {
		return nil, fail(400, "input", "input must be a string or a non-empty array of messages or function items")
	}
	return messages, nil
}

func responseTools(m, chat obj) *problem {
	if m["tools"] != nil && list(m["tools"]) == nil {
		return fail(400, "tools", "tools must be an array")
	}
	var tools []any
	names := map[string]bool{}
	for _, raw := range list(m["tools"]) {
		t := object(raw)
		name := anthStr(t["name"])
		if t["type"] != "function" || !functionName.MatchString(name) || names[name] || t["parameters"] != nil && object(t["parameters"]) == nil {
			return fail(400, "tools", "only uniquely named function tools with JSON schemas are supported")
		}
		names[name] = true
		fn := obj{"name": name}
		for _, k := range []string{"description", "strict", "parameters"} {
			if t[k] != nil {
				fn[k] = t[k]
			}
		}
		tools = append(tools, obj{"type": "function", "function": fn})
	}
	if len(tools) > 0 {
		chat["tools"] = tools
	}
	choice := m["tool_choice"]
	switch choice {
	case nil, "auto", "none", "required":
		if choice == "required" && len(tools) == 0 {
			return fail(400, "tool_choice", "required needs at least one function")
		}
		if choice != nil {
			chat["tool_choice"] = choice
		}
	default:
		t := object(choice)
		name := anthStr(t["name"])
		if t["type"] != "function" || !names[name] {
			return fail(400, "tool_choice", "expected auto, none, required or a declared function")
		}
		chat["tool_choice"] = obj{"type": "function", "function": obj{"name": name}}
	}
	return nil
}

func (g *gateway) prepareResponses(r *http.Request, m obj, c Config) (*call, *problem) {
	if m["metadata"] != nil && object(m["metadata"]) == nil {
		return nil, fail(400, "metadata", "metadata must be an object")
	}
	if m["max_output_tokens"] != nil {
		var n int
		if decode(encode(m["max_output_tokens"]), &n) != nil || n <= 0 {
			return nil, fail(400, "max_output_tokens", "max_output_tokens must be a positive integer")
		}
	}
	for _, k := range []string{"store", "background", "parallel_tool_calls"} {
		if _, ok := m[k].(bool); !ok && m[k] != nil {
			return nil, fail(400, k, k+" must be a boolean")
		}
	}
	if m["background"] == true || m["conversation"] != nil || m["max_tool_calls"] != nil || m["truncation"] != nil && m["truncation"] != "disabled" {
		return nil, fail(400, "unsupported_parameter", "background jobs, conversation objects, max_tool_calls and automatic truncation are unsupported")
	}
	items, p := responseInput(m["input"])
	if p != nil {
		return nil, p
	}
	var messages []any
	if m["instructions"] != nil {
		s, ok := m["instructions"].(string)
		if !ok {
			return nil, fail(400, "instructions", "instructions must be a string")
		}
		messages = append(messages, obj{"role": "system", "content": s})
	}
	var priorSession string
	if m["previous_response_id"] != nil {
		id, ok := m["previous_response_id"].(string)
		if !ok || id == "" {
			return nil, fail(400, "previous_response_id", "invalid response ID")
		}
		saved, p := g.responses.get(id, false)
		if p != nil {
			return nil, p
		}
		var previous []any
		if decode(saved.history, &previous) != nil {
			return nil, fail(500, "response_history", "unreadable response history")
		}
		messages = append(messages, previous...)
		priorSession = saved.session
	}
	messages = append(messages, items...)
	if priorSession != "" && len(encode(messages)) > envInt("RACCOON_MAX_PAYLOAD_BYTES", 16<<20) {
		return nil, fail(413, "payload_limit", "combined response history exceeds payload limit")
	}
	chat := obj{"messages": messages}
	for _, key := range []string{"model", "stream", "max_output_tokens", "temperature", "top_p", "parallel_tool_calls", "session_id", "conversation_id", "service_tier"} {
		if m[key] != nil {
			chat[key] = m[key]
		}
	}
	if m["stream"] == true {
		chat["stream_options"] = obj{"include_usage": true}
	}
	if p := responseTools(m, chat); p != nil {
		return nil, p
	}
	text := object(m["text"])
	if m["text"] != nil && text == nil {
		return nil, fail(400, "text", "text must be an object")
	}
	if text["format"] != nil {
		format := object(text["format"])
		switch format["type"] {
		case "text", "json_object":
			chat["response_format"] = obj{"type": format["type"]}
		case "json_schema":
			if !functionName.MatchString(anthStr(format["name"])) || object(format["schema"]) == nil {
				return nil, fail(400, "text", "invalid JSON schema format")
			}
			schema := maps.Clone(format)
			delete(schema, "type")
			chat["response_format"] = obj{"type": "json_schema", "json_schema": schema}
		default:
			return nil, fail(400, "text", "unsupported text.format")
		}
	}
	// Let prepareChat extract session hints without forwarding client metadata.
	if meta := object(m["metadata"]); meta != nil {
		chat["metadata"] = maps.Clone(meta)
	}
	x, p := prepareChat(r, chat, false, c)
	if p != nil {
		return nil, p
	}
	delete(chat, "metadata")
	if priorSession != "" {
		x.session, x.sessionSource = priorSession, "previous_response_id"
	}
	model := x.clientModel
	if model == "" {
		model = x.model
	}
	base := obj{
		"id": "resp_" + nonce(16), "object": "response", "created_at": time.Now().Unix(), "completed_at": nil,
		"model": model, "status": "in_progress", "output": []any{}, "usage": nil, "error": nil, "incomplete_details": nil,
		"background": false, "store": m["store"] == true, "instructions": m["instructions"], "max_output_tokens": m["max_output_tokens"],
		"previous_response_id": m["previous_response_id"], "metadata": obj{}, "tools": []any{}, "tool_choice": "auto", "parallel_tool_calls": true,
		"temperature": 1, "top_p": 1, "text": obj{"format": obj{"type": "text"}}, "truncation": "disabled",
	}
	for _, key := range []string{"metadata", "tools", "tool_choice", "parallel_tool_calls", "temperature", "top_p", "text", "service_tier"} {
		if m[key] != nil {
			base[key] = m[key]
		}
	}
	x.kind = "responses"
	x.response = &responseState{base: base, tools: map[int]*responseItem{}}
	return x, nil
}
