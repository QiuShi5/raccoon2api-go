package gateway

import (
	"bytes"
	"io"
	"strings"
)

const emptyPlaceholder = "(empty)"

// cleanBlankContent strips whitespace-only text parts and reports whether any
// meaningful content (text or media) remains.
func cleanBlankContent(content any) (any, bool) {
	switch v := content.(type) {
	case string:
		// Upstream accepts whitespace-only strings (" ") but rejects "".
		if v != "" {
			return v, true
		}
		return nil, false
	case []any:
		out := make([]any, 0, len(v))
		for _, raw := range v {
			if s, ok := raw.(string); ok {
				if s != "" {
					out = append(out, s)
				}
				continue
			}
			b := object(raw)
			if b == nil {
				continue
			}
			if typ := str(b["type"]); typ == "" || typ == "text" {
				txt := str(b["text"])
				if txt == "" {
					continue
				}
				b["text"] = txt
				out = append(out, b)
				continue
			}
			if iu := object(b["image_url"]); iu != nil && str(iu["url"]) == "" {
				continue
			}
			out = append(out, b)
		}
		if len(out) == 0 {
			return nil, false
		}
		return out, true
	case nil:
		return nil, false
	default:
		return v, true
	}
}

// sanitizeBlankMessages replaces empty user/assistant/tool/system text payloads
// with a tiny placeholder. Upstream kimi-k3.2-flash rejects empty strings and
// empty text parts with HTTP 400 (invalid_request_error). It never removes a
// message turn or touches tool_call_id pairing.
func sanitizeBlankMessages(data obj) {
	for _, raw := range list(data["messages"]) {
		m := object(raw)
		if m == nil {
			continue
		}
		switch str(m["role"]) {
		case "user", "assistant", "tool", "system":
		default:
			continue
		}
		if str(m["role"]) == "assistant" && list(m["tool_calls"]) != nil && len(list(m["tool_calls"])) > 0 {
			continue // assistant tool_call declarations may carry null content
		}
		cleaned, ok := cleanBlankContent(m["content"])
		if !ok {
			m["content"] = emptyPlaceholder
		} else {
			m["content"] = cleaned
		}
	}
}

// Join adjacent declarations only when no text, result or metadata would be lost.
func normalizeToolHistory(data obj) *problem {
	sanitizeBlankMessages(data)
	messages := list(data["messages"])
	out := make([]any, 0, len(messages))
	pending := map[string]bool{}
	seen := map[string]bool{}
	invalid := func() *problem {
		return fail(400, "tool_history", "each tool call needs a unique id and one matching result before the next turn")
	}
	var batch obj
	for _, raw := range messages {
		m := object(raw)
		if m["role"] == "tool" {
			id, _ := m["tool_call_id"].(string)
			if !pending[id] || m["tool_calls"] != nil {
				return invalid()
			}
			delete(pending, id)
			batch = nil
		} else if m["role"] == "assistant" && m["tool_calls"] != nil {
			calls := list(m["tool_calls"])
			if calls == nil {
				return invalid()
			}
			if len(calls) == 0 {
				if len(pending) != 0 {
					return invalid()
				}
				delete(m, "tool_calls")
				batch = nil
			} else {
				for _, v := range calls {
					id, _ := object(v)["id"].(string)
					if strings.TrimSpace(id) == "" || seen[id] {
						return invalid()
					}
					seen[id], pending[id] = true, true
				}
				if batch != nil && declarationOnly(batch) && declarationOnly(m) {
					batch["tool_calls"] = append(list(batch["tool_calls"]), calls...)
					continue
				}
				if len(pending) != len(calls) {
					return invalid()
				}
				batch = m
			}
		} else {
			if len(pending) != 0 || m["tool_calls"] != nil {
				return invalid()
			}
			batch = nil
		}
		out = append(out, raw)
	}
	if len(pending) != 0 {
		return invalid()
	}
	data["messages"] = out
	return nil
}
func declarationOnly(m obj) bool {
	for k, v := range m {
		if k != "role" && k != "tool_calls" && !(k == "content" && (v == nil || v == "")) {
			return false
		}
	}
	return true
}

// Preserve non-data SSE fields and leave ordinary frames byte-for-byte intact.
func cleanToolDelta(raw []byte, m obj) []byte {
	changed := false
	for _, v := range list(m["choices"]) {
		d := object(object(v)["delta"])
		calls := list(d["tool_calls"])
		if calls != nil && len(calls) == 0 {
			delete(d, "tool_calls")
			changed = true
		}
		for _, c := range calls {
			fn := object(object(c)["function"])
			if name, ok := fn["name"]; ok && (name == nil || str(name) == "") {
				delete(fn, "name")
				changed = true
			}
		}
	}
	if !changed {
		return raw
	}
	var b bytes.Buffer
	emitted := false
	for _, line := range bytes.SplitAfter(raw, []byte("\n")) {
		if !bytes.HasPrefix(line, []byte("data:")) {
			b.Write(line)
			continue
		}
		if !emitted {
			b.WriteString("data: ")
			b.Write(encode(m))
			b.WriteByte('\n')
			emitted = true
		}
	}
	return b.Bytes()
}

// A complete JSON response may form one chunk. Never infer success from a
// missing finish reason, nor issue a second inference to obtain a stream.
func completionStream(m obj, expected int) io.Reader {
	choices := list(m["choices"])
	if len(choices) < max(1, expected) {
		return nil
	}
	seen := map[int]bool{}
	for i, v := range choices {
		c := object(v)
		msg := object(c["message"])
		finish, _ := c["finish_reason"].(string)
		if msg == nil || strings.TrimSpace(finish) == "" || c["delta"] != nil {
			return nil
		}
		if c["index"] == nil {
			c["index"] = i
		} else if decode(encode(c["index"]), &i) != nil || i < 0 {
			return nil
		}
		if seen[i] {
			return nil
		}
		seen[i] = true
		for j, t := range list(msg["tool_calls"]) {
			tool := object(t)
			if tool == nil {
				return nil
			}
			if tool["index"] == nil {
				tool["index"] = j
			}
		}
		c["delta"] = msg
		delete(c, "message")
	}
	m["object"] = "chat.completion.chunk"
	return bytes.NewReader(append(append([]byte("data: "), encode(m)...), []byte("\n\ndata: [DONE]\n\n")...))
}
