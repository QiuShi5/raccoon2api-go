package gateway

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"time"
)

// Anthropic Messages <-> OpenAI Chat Completions translation (upstream has no native /messages).
const anthDefaultMaxTokens = 4096

var anthStopReasons = map[string]string{
	"stop":           "end_turn",
	"length":         "max_tokens",
	"tool_calls":     "tool_use",
	"function_call":  "tool_use",
	"content_filter": "end_turn",
}

// anthStr extracts a string without trimming whitespace (critical for SSE deltas).
func anthStr(v any) string {
	s, _ := v.(string)
	return s
}

func anthTextOf(content any) string {
	switch v := content.(type) {
	case string:
		return v
	case []any:
		var b strings.Builder
		for _, raw := range v {
			switch blk := raw.(type) {
			case string:
				b.WriteString(blk)
			case map[string]any:
				if str(blk["type"]) == "text" {
					b.WriteString(anthStr(blk["text"]))
				}
			}
		}
		return b.String()
	case nil:
		return ""
	default:
		return str(v)
	}
}

func anthImageBlock(block obj) (obj, bool) {
	src := object(block["source"])
	if src == nil {
		return nil, false
	}
	switch strings.ToLower(str(src["type"])) {
	case "base64":
		media := strings.TrimSpace(str(src["media_type"]))
		if media == "" {
			media = "image/png"
		}
		data := strings.TrimSpace(str(src["data"]))
		if data == "" {
			return nil, false
		}
		return obj{"type": "image_url", "image_url": obj{"url": "data:" + media + ";base64," + data}}, true
	case "url":
		u := strings.TrimSpace(str(src["url"]))
		if u == "" {
			return nil, false
		}
		return obj{"type": "image_url", "image_url": obj{"url": u}}, true
	}
	return nil, false
}

func anthBlocksContent(blocks []any) any {
	out := []any{}
	for _, raw := range blocks {
		if s, ok := raw.(string); ok {
			out = append(out, obj{"type": "text", "text": s})
			continue
		}
		b := object(raw)
		if b == nil {
			continue
		}
		switch strings.ToLower(str(b["type"])) {
		case "text":
			out = append(out, obj{"type": "text", "text": anthStr(b["text"])})
		case "image":
			if img, ok := anthImageBlock(b); ok {
				out = append(out, img)
			}
		}
	}
	if len(out) == 0 {
		return ""
	}
	if len(out) == 1 && object(out[0])["type"] == "text" {
		return object(out[0])["text"]
	}
	return out
}

func anthToolResultContent(content any) any {
	if _, ok := content.(string); ok {
		return content
	}
	if blocks := list(content); blocks != nil {
		return anthBlocksContent(blocks)
	}
	return anthTextOf(content)
}

func anthToOpenAI(payload obj) (obj, *problem) {
	messages := []any{}
	if sys := strings.TrimSpace(anthTextOf(payload["system"])); sys != "" {
		messages = append(messages, obj{"role": "system", "content": sys})
	}
	rawMessages := list(payload["messages"])
	if len(rawMessages) == 0 {
		return nil, fail(400, "messages", "messages must be a non-empty array")
	}
	for _, raw := range rawMessages {
		m := object(raw)
		if m == nil {
			return nil, fail(400, "messages", "invalid message")
		}
		role := strings.ToLower(str(m["role"]))
		if role != "user" && role != "assistant" && role != "system" && role != "tool" {
			role = "user"
		}
		blocks := list(m["content"])
		if blocks == nil && m["content"] != nil {
			blocks = []any{obj{"type": "text", "text": anthTextOf(m["content"])}}
		}
		var toolCalls []any
		var toolResults []any
		var reasoning strings.Builder
		for _, br := range blocks {
			b := object(br)
			if b == nil {
				continue
			}
			switch strings.ToLower(str(b["type"])) {
			case "thinking":
				reasoning.WriteString(anthStr(b["thinking"]))
			case "tool_use":
				args := "{}"
				if s, ok := b["input"].(string); ok {
					if strings.TrimSpace(s) != "" {
						args = s
					}
				} else if b["input"] != nil {
					args = string(encode(b["input"]))
				}
				id := str(b["id"])
				if id == "" {
					id = "toolu_" + nonce(8)
				}
				toolCalls = append(toolCalls, obj{
					"id": id, "type": "function",
					"function": obj{"name": str(b["name"]), "arguments": args},
				})
			case "tool_result":
				toolResults = append(toolResults, obj{
					"role": "tool", "tool_call_id": str(b["tool_use_id"]), "content": anthToolResultContent(b["content"]),
				})
			}
		}
		content := anthBlocksContent(blocks)
		hasContent := false
		if s, ok := content.(string); ok {
			hasContent = strings.TrimSpace(s) != ""
		} else if arr, ok := content.([]any); ok {
			hasContent = len(arr) > 0
		}
		// A single user message may contain both tool results and a follow-up.
		// Complete the pending calls before starting the next chat turn.
		messages = append(messages, toolResults...)
		switch {
		case role == "assistant" && len(toolCalls) > 0:
			var cval any = content
			if s, ok := content.(string); ok && s == "" {
				cval = nil
			}
			msg := obj{"role": "assistant", "content": cval, "tool_calls": toolCalls}
			if reasoning.Len() > 0 {
				msg["reasoning_content"] = reasoning.String()
			}
			messages = append(messages, msg)
		case role == "tool":
			messages = append(messages, obj{"role": "tool", "tool_call_id": str(m["tool_call_id"]), "content": content})
		case role == "assistant" && !hasContent:
			// Drop reasoning-only/blank assistant history entries that break strict upstreams.
		case hasContent || len(toolResults) == 0:
			msg := obj{"role": role, "content": content}
			if role == "assistant" && reasoning.Len() > 0 {
				msg["reasoning_content"] = reasoning.String()
			}
			messages = append(messages, msg)
		}
	}

	out := obj{"messages": messages, "stream": payload["stream"] == true}
	if out["stream"] == true {
		out["stream_options"] = obj{"include_usage": true}
	}
	if s := str(payload["model"]); s != "" {
		out["model"] = s
	}
	switch mt := payload["max_tokens"].(type) {
	case json.Number:
		if n, err := mt.Int64(); err == nil {
			out["max_tokens"] = n
		} else {
			out["max_tokens"] = anthDefaultMaxTokens
		}
	case float64:
		out["max_tokens"] = int64(mt)
	case int:
		out["max_tokens"] = mt
	case int64:
		out["max_tokens"] = mt
	default:
		out["max_tokens"] = anthDefaultMaxTokens
	}
	for _, k := range []string{"temperature", "top_p"} {
		if v := payload[k]; v != nil {
			if _, ok := v.(bool); !ok {
				out[k] = v
			}
		}
	}
	// normalizeOpenAI validates the original JSON array without trimming it.
	out["stop"] = list(payload["stop_sequences"])
	if tools := list(payload["tools"]); len(tools) > 0 {
		converted := []any{}
		for _, tr := range tools {
			t := object(tr)
			if t == nil {
				continue
			}
			name := strings.TrimSpace(str(t["name"]))
			if name == "" {
				continue
			}
			schema := object(t["input_schema"])
			if schema == nil {
				schema = obj{"type": "object", "properties": obj{}}
			}
			converted = append(converted, obj{"type": "function", "function": obj{
				"name": name, "description": str(t["description"]), "parameters": schema,
			}})
		}
		if len(converted) > 0 {
			out["tools"] = converted
		}
	}
	if tc := object(payload["tool_choice"]); tc != nil {
		switch strings.ToLower(str(tc["type"])) {
		case "auto":
			out["tool_choice"] = "auto"
		case "any":
			out["tool_choice"] = "required"
		case "none":
			out["tool_choice"] = "none"
		case "tool":
			if name := strings.TrimSpace(str(tc["name"])); name != "" {
				out["tool_choice"] = obj{"type": "function", "function": obj{"name": name}}
			}
		}
	}
	if md := object(payload["metadata"]); md != nil {
		if u := strings.TrimSpace(str(md["user_id"])); u != "" {
			out["user"] = u
		}
	}
	return out, nil
}

func parseToolInput(raw any) obj {
	text := str(raw)
	if text == "" {
		return obj{}
	}
	var m obj
	if decode([]byte(text), &m) != nil || m == nil {
		return obj{}
	}
	return m
}

func anthUsageFromOpenAI(u obj) obj {
	in := int64(number(first(u, "prompt_tokens", "input_tokens")))
	out := int64(number(first(u, "completion_tokens", "output_tokens")))
	return obj{"input_tokens": in, "output_tokens": out}
}

func anthModelID(raw string) string {
	if raw == "" {
		return "msg_raccoon"
	}
	return "msg_" + raw
}

func openAIRespToAnthropic(result obj, clientModel string) obj {
	choice := obj{}
	if ch := list(result["choices"]); len(ch) > 0 {
		choice, _ = ch[0].(obj)
	}
	msg := object(choice["message"])
	blocks := []any{}
	reasoning := anthStr(first(msg, "reasoning_content", "reasoning"))
	if strings.TrimSpace(reasoning) != "" {
		blocks = append(blocks, obj{"type": "thinking", "thinking": reasoning})
	}
	if text := anthStr(msg["content"]); text != "" {
		blocks = append(blocks, obj{"type": "text", "text": text})
	}
	hasTool := false
	for _, cr := range list(msg["tool_calls"]) {
		c := object(cr)
		if c == nil {
			continue
		}
		fn := object(c["function"])
		id := str(c["id"])
		if id == "" {
			id = "toolu_" + nonce(8)
		}
		blocks = append(blocks, obj{"type": "tool_use", "id": id, "name": str(fn["name"]), "input": parseToolInput(fn["arguments"])})
		hasTool = true
	}
	if len(blocks) == 0 {
		blocks = append(blocks, obj{"type": "text", "text": ""})
	}
	finish := str(choice["finish_reason"])
	if finish == "" {
		finish = "stop"
	}
	stopReason := anthStopReasons[finish]
	if stopReason == "" {
		stopReason = "end_turn"
	}
	if stopReason == "end_turn" && hasTool {
		stopReason = "tool_use"
	}
	model := clientModel
	if model == "" {
		model = str(result["model"])
	}
	return obj{
		"id":            anthModelID(str(result["id"])),
		"type":          "message",
		"role":          "assistant",
		"model":         model,
		"content":       blocks,
		"stop_reason":   stopReason,
		"stop_sequence": nil,
		"usage":         anthUsageFromOpenAI(object(result["usage"])),
	}
}

type anthToolSlot struct {
	id, name string
	args     strings.Builder
}

// relayAnthropic converts upstream OpenAI chat.completion.chunk SSE frames into an
// Anthropic Messages SSE event stream using streamOutput directly.
func relayAnthropic(ctx context.Context, out *streamOutput, body io.Reader, c Config, model string, observe func(*problem)) (res result) {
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

	sendEvent := func(event string, payload obj) bool {
		b := []byte("event: " + event + "\ndata: " + string(encode(payload)) + "\n\n")
		out.mu.Lock()
		defer out.mu.Unlock()
		if event == "message_stop" {
			out.closed = true
			out.stop()
		}
		if !out.writeLocked(b) {
			res.p = fail(499, "cancelled", "client disconnected")
			return false
		}
		res.sent = true
		return true
	}

	msgID := anthModelID(nonce(10))
	started := false
	openIndex := -1
	openKind := ""
	nextIndex := 0
	toolSlots := map[int]*anthToolSlot{}
	var streaming *anthToolSlot
	var allSlots, queued []*anthToolSlot
	buffered := 0
	pendingFinish := ""
	usageIn, usageOut, usageCached := int64(0), int64(0), int64(0)
	var tail strings.Builder

	sendMessageStart := func() bool {
		if started {
			return true
		}
		started = true
		return sendEvent("message_start", obj{
			"type": "message_start",
			"message": obj{
				"id": msgID, "type": "message", "role": "assistant", "model": model,
				"content": []any{}, "stop_reason": nil, "stop_sequence": nil,
				"usage": obj{"input_tokens": usageIn, "output_tokens": 0},
			},
		})
	}
	closeBlock := func() bool {
		if openIndex < 0 {
			openKind = ""
			return true
		}
		idx := openIndex
		openIndex = -1
		openKind = ""
		return sendEvent("content_block_stop", obj{"type": "content_block_stop", "index": idx})
	}
	startTool := func(slot *anthToolSlot) bool {
		if slot.name == "" {
			res.p = fail(502, "bad_stream", "missing upstream tool name")
			return false
		}
		if slot.id == "" {
			slot.id = "toolu_" + nonce(8)
		}
		if !closeBlock() {
			return false
		}
		openIndex, openKind = nextIndex, "tool_use"
		nextIndex++
		return sendEvent("content_block_start", obj{
			"type": "content_block_start", "index": openIndex,
			"content_block": obj{"type": "tool_use", "id": slot.id, "name": slot.name, "input": obj{}},
		})
	}
	sendArgs := func(args string) bool {
		return args == "" || sendEvent("content_block_delta", obj{
			"type": "content_block_delta", "index": openIndex,
			"delta": obj{"type": "input_json_delta", "partial_json": args},
		})
	}
	finishTail := func() {
		if !sendMessageStart() || !closeBlock() {
			return
		}
		for _, slot := range queued {
			if !startTool(slot) || !sendArgs(slot.args.String()) || !closeBlock() {
				return
			}
		}
		finish := pendingFinish
		if finish == "" {
			finish = "stop"
		}
		stopReason := anthStopReasons[finish]
		if stopReason == "" {
			stopReason = "end_turn"
		}
		if stopReason == "end_turn" && len(allSlots) > 0 {
			stopReason = "tool_use"
		}
		deltaUsage := obj{"input_tokens": usageIn, "output_tokens": usageOut}
		if usageCached > 0 {
			deltaUsage["cache_read_input_tokens"] = usageCached
		}
		if !sendEvent("message_delta", obj{
			"type":  "message_delta",
			"delta": obj{"stop_reason": stopReason, "stop_sequence": nil},
			"usage": deltaUsage,
		}) {
			return
		}
		if !sendEvent("message_stop", obj{"type": "message_stop"}) {
			return
		}
		res.usage = obj{"prompt_tokens": usageIn, "completion_tokens": usageOut, "input_tokens": usageIn, "output_tokens": usageOut}
		if usageCached > 0 {
			res.usage["cache_read_input_tokens"] = usageCached
			res.usage["prompt_tokens_details"] = obj{"cached_tokens": usageCached}
		}
	}
	appendTail := func(s string) bool {
		if s == "" {
			return true
		}
		tail.WriteString(s)
		if tail.Len() > 8192 {
			tailStr := tail.String()
			tail.Reset()
			tail.WriteString(tailStr[len(tailStr)-8192:])
		}
		if c.Guard && looping(tail.String()) {
			res.p = fail(502, "loop_guard", "repetitive upstream output")
			return false
		}
		return true
	}
	openTextOrThinking := func(kind string, contentBlock obj) bool {
		if openKind == kind && openIndex >= 0 {
			return true
		}
		if !closeBlock() {
			return false
		}
		openIndex = nextIndex
		nextIndex++
		openKind = kind
		return sendEvent("content_block_start", obj{"type": "content_block_start", "index": openIndex, "content_block": contentBlock})
	}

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
			if !ok || f.err != nil {
				if !ok && pendingFinish != "" {
					finishTail()
					return
				}
				res.p = fail(502, "incomplete_stream", "upstream stream ended prematurely")
				return
			}
			timer.Reset(seconds(idle))
			if len(f.data) == 0 {
				continue
			}
			if string(f.data) == "[DONE]" {
				finishTail()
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
				p := classify(502, m)
				if p == nil {
					p = fail(502, "upstream_error", "upstream request failed")
				}
				res.p = p
				return
			}
			if u := object(m["usage"]); u != nil {
				if v := u["prompt_tokens"]; v != nil {
					usageIn = int64(number(v))
				} else if v := u["input_tokens"]; v != nil {
					usageIn = int64(number(v))
				}
				if v := u["completion_tokens"]; v != nil {
					usageOut = int64(number(v))
				} else if v := u["output_tokens"]; v != nil {
					usageOut = int64(number(v))
				}
				for _, cv := range []any{
					u["cache_read_input_tokens"],
					object(u["prompt_tokens_details"])["cached_tokens"],
					object(u["input_tokens_details"])["cached_tokens"],
				} {
					if cv != nil {
						if n := int64(number(cv)); n > usageCached {
							usageCached = n
						}
					}
				}
			}
			choices := list(m["choices"])
			if len(choices) == 0 {
				// Commit the Anthropic stream even when the upstream sends a
				// non-content ping. This lets the normal stream timeout/error
				// path produce an SSE error instead of a late HTTP 504.
				if !sendMessageStart() {
					return
				}
				continue
			}
			choice := object(choices[0])
			if choice == nil {
				continue
			}
			if fin := str(choice["finish_reason"]); fin != "" {
				pendingFinish = fin
			}
			delta := object(choice["delta"])
			if delta == nil || len(delta) == 0 {
				if !sendMessageStart() {
					return
				}
				continue
			}
			if !sendMessageStart() {
				return
			}

			reasoning := anthStr(delta["reasoning_content"])
			if reasoning == "" {
				reasoning = anthStr(delta["reasoning"])
			}
			if reasoning != "" {
				if !openTextOrThinking("thinking", obj{"type": "thinking", "thinking": ""}) {
					return
				}
				if !appendTail(reasoning) {
					return
				}
				if !sendEvent("content_block_delta", obj{"type": "content_block_delta", "index": openIndex, "delta": obj{"type": "thinking_delta", "thinking": reasoning}}) {
					return
				}
			}
			if content := anthStr(delta["content"]); content != "" && !(openKind == "tool_use" && strings.TrimSpace(content) == "") {
				if !openTextOrThinking("text", obj{"type": "text", "text": ""}) {
					return
				}
				if !appendTail(content) {
					return
				}
				if !sendEvent("content_block_delta", obj{"type": "content_block_delta", "index": openIndex, "delta": obj{"type": "text_delta", "text": content}}) {
					return
				}
			}
			for i, cr := range list(delta["tool_calls"]) {
				callObj := object(cr)
				if callObj == nil {
					continue
				}
				key := i
				if callObj["index"] != nil {
					key = int(number(callObj["index"]))
				}
				fn := object(callObj["function"])
				args := anthStr(fn["arguments"])
				callID := str(callObj["id"])
				slot := toolSlots[key]
				if slot == nil || callID != "" && slot.id != "" && callID != slot.id {
					slot = &anthToolSlot{}
					toolSlots[key] = slot
					allSlots = append(allSlots, slot)
					queued = append(queued, slot)
				}
				// Claude consumes one contiguous block at a time. Stream the
				// first call live and group parallel fragments by upstream index.
				if slot == streaming {
					if openKind != "tool_use" {
						res.p = fail(502, "bad_stream", "tool delta after block end")
						return
					}
					if !sendArgs(args) {
						return
					}
					continue
				}
				if slot.id == "" {
					slot.id = str(callObj["id"])
					buffered += len(slot.id)
				}
				if slot.name == "" {
					slot.name = str(fn["name"])
					buffered += len(slot.name)
				}
				buffered += len(args)
				if buffered > 8<<20 || len(queued) > 1024 {
					res.p = fail(502, "bad_stream", "upstream tool buffer limit exceeded")
					return
				}
				slot.args.WriteString(args)
				if streaming == nil && slot == queued[0] && slot.id != "" && slot.name != "" {
					if !startTool(slot) || !sendArgs(slot.args.String()) {
						return
					}
					streaming, queued = slot, queued[1:]
					buffered -= slot.args.Len() + len(slot.id) + len(slot.name)
					slot.args.Reset()
				}
			}
		}
	}
}
