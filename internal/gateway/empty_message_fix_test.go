package gateway

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestSanitizeBlankMessagesDirectAndAnthropic(t *testing.T) {
	// 1. Direct [OI] /chat/completions payload with empty user, empty text part, and empty tool output.
	body := obj{
		"model":  "sn-kimi-k3-2-flash",
		"stream": false,
		"messages": []any{
			obj{"role": "system", "content": "sys"},
			obj{"role": "user", "content": ""},
			obj{"role": "assistant", "content": "hi"},
			obj{"role": "user", "content": []any{obj{"type": "text", "text": ""}, obj{"type": "text", "text": "   "}, obj{"type": "text", "text": "real text"}}},
			obj{"role": "user", "content": []any{obj{"type": "text", "text": ""}}},
			obj{"role": "assistant", "content": nil, "tool_calls": []any{obj{"id": "call_1", "type": "function", "function": obj{"name": "run", "arguments": "{}"}}}},
			obj{"role": "tool", "tool_call_id": "call_1", "content": ""},
		},
	}
	prep, issue := prepareChat(httptestRequest("/v1/chat/completions", body), body, false, defaults().Config)
	if issue != nil {
		t.Fatalf("prepareChat failed: %v", issue)
	}
	msgs := list(prep.data["messages"])
	if len(msgs) != 7 {
		t.Fatalf("expected 7 messages preserved, got %d: %v", len(msgs), msgs)
	}
	if msgs[1].(obj)["content"] != emptyPlaceholder {
		t.Errorf("empty user content not sanitized: %#v", msgs[1])
	}
	parts3 := list(msgs[3].(obj)["content"])
	if len(parts3) != 1 || str(object(parts3[0])["text"]) != "real text" {
		t.Errorf("expected only real text block to remain: %v", parts3)
	}
	if msgs[4].(obj)["content"] != emptyPlaceholder {
		t.Errorf("all-blank array user content not sanitized: %v", msgs[4])
	}
	if msgs[5].(obj)["content"] != nil {
		t.Errorf("assistant tool_calls content must remain null, got %v", msgs[5])
	}
	if msgs[6].(obj)["content"] != emptyPlaceholder || msgs[6].(obj)["tool_call_id"] != "call_1" {
		t.Errorf("empty tool content not sanitized or tool_call_id lost: %v", msgs[6])
	}

	// 2. Anthropic /v1/messages with empty text block and empty tool_result (silent shell command).
	anthBody := obj{
		"model": "sn-kimi-k3-2-flash",
		"messages": []any{
			obj{"role": "user", "content": ""},
			obj{"role": "assistant", "content": []any{obj{"type": "tool_use", "id": "toolu_1", "name": "bash", "input": obj{"command": "cd /tmp"}}}},
			obj{"role": "user", "content": []any{obj{"type": "tool_result", "tool_use_id": "toolu_1", "content": ""}}},
		},
	}
	aprep, aissue := prepareChat(httptestRequest("/v1/messages", anthBody), anthBody, true, defaults().Config)
	if aissue != nil {
		t.Fatalf("anth prepareChat failed: %v", aissue)
	}
	for _, raw := range list(aprep.data["messages"]) {
		m := object(raw)
		if s, ok := m["content"].(string); ok && s == "" {
			t.Errorf("empty content survived anthropic translation: %v", m)
		}
	}
}

func TestUpstream400ValidationDetailPassthrough(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/chat/completions") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(400)
			fmt.Fprint(w, `{"error":{"code":"400","message":"Request format error, missing required parameter, or invalid parameter type (request_id: chatcmpl-abc123def)","param":null,"type":"invalid_request_error"},"raccoon_request_id":"req-xyz"}`)
			return
		}
		fmt.Fprint(w, `{"code":0,"data":{}}`)
	})
	body := obj{"model": "sn-ok", "stream": false, "messages": []any{obj{"role": "user", "content": "hi"}}}
	raw := check(t, request(g, "/v1/chat/completions", body), 400)
	if !strings.Contains(raw, "upstream request failed: Request format error, missing required parameter, or invalid parameter type") {
		t.Fatalf("expected upstream validation reason in client error, got: %s", raw)
	}
	if strings.Contains(raw, "chatcmpl-abc123def") || strings.Contains(raw, "request_id") {
		t.Fatalf("tracking request_id leaked into client message: %s", raw)
	}

	// Direct unit checks on classify() edge cases (sensitive codes, 5xx, non-validation).
	if p := classify(400, obj{"error": obj{"type": "invalid_request_error", "code": "400", "message": "Bad parameter (request_id: xxx)"}}); p.Message != "upstream request failed: Bad parameter" {
		t.Errorf("unexpected classify message: %q", p.Message)
	}
	for _, m := range []obj{
		{"error": obj{"type": "server_error", "code": "500", "message": "internal stack trace secret"}},
		{"error": obj{"type": "unknown_error", "code": "400", "message": "sensitive reflected input"}},
		{"error": obj{"type": "invalid_request_error", "code": "400", "message": ""}},
	} {
		if p := classify(400, m); p.Message != "upstream request failed" {
			t.Errorf("sensitive or non-validation message must not leak, got: %q (m=%v)", p.Message, m)
		}
	}
	if p := classify(500, obj{"error": obj{"type": "invalid_request_error", "code": "400", "message": "Bad"}}); p.Message != "upstream request failed" {
		t.Errorf("non-400 status must not attach validation detail: %q", p.Message)
	}
}
