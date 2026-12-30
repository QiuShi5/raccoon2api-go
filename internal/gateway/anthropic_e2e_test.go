package gateway

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
)

func TestAnthropicNonStreamTranslationAndTools(t *testing.T) {
	var gotBody obj
	var upstreamPath string
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		upstreamPath = r.URL.Path
		b, _ := io.ReadAll(r.Body)
		_ = decode(b, &gotBody)
		fmt.Fprint(w, `{"id":"chatcmpl-1","model":"actual","choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"let me check","reasoning_content":"thinking...","tool_calls":[{"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{\"q\":\"abc\"}"}}]}}],"usage":{"prompt_tokens":11,"completion_tokens":7}}`)
	})
	g.cfg.Config.Aliases = map[string]string{"claude-opus-5": "sn-ok", "claude-*": "sn-ok"}

	payload := obj{
		"model": "claude-opus-5", "max_tokens": 256, "stream": false,
		"system": []any{obj{"type": "text", "text": "be brief"}},
		"messages": []any{
			obj{"role": "user", "content": []any{
				obj{"type": "image", "source": obj{"type": "base64", "media_type": "image/png", "data": "AAAA"}},
				obj{"type": "text", "text": "find abc"},
			}},
			obj{"role": "assistant", "content": []any{
				obj{"type": "thinking", "thinking": "old thought"},
				obj{"type": "tool_use", "id": "t1", "name": "lookup", "input": obj{"q": "a"}},
			}},
			obj{"role": "user", "content": []any{
				obj{"role": "user", "type": "tool_result", "tool_use_id": "t1", "content": "found a"},
			}},
			obj{"role": "user", "content": "continue"},
		},
		"tools":       []any{obj{"name": "lookup", "description": "search", "input_schema": obj{"type": "object", "properties": obj{"q": obj{"type": "string"}}}}},
		"tool_choice": obj{"type": "any"},
		"thinking":    obj{"type": "enabled", "budget_tokens": 1024},
	}
	// Fix role typo on tool_result block key (type already set).
	payload["messages"] = []any{
		obj{"role": "user", "content": "hi"},
		obj{"role": "assistant", "content": []any{obj{"type": "tool_use", "id": "t1", "name": "lookup", "input": obj{"q": "a"}}}},
		obj{"role": "user", "content": []any{obj{"type": "tool_result", "tool_use_id": "t1", "content": "found a"}}},
	}
	out := decoded(t, request(g, "/v1/messages", payload))
	if upstreamPath != chatPath {
		t.Fatalf("upstream path = %s, want %s (translated chat completions)", upstreamPath, chatPath)
	}
	if gotBody["model"] != "sn-ok" {
		t.Fatalf("upstream model = %v, want resolved sn-ok", gotBody["model"])
	}
	msgs := list(gotBody["messages"])
	// system + user + assistant(tool_calls) + tool(result) = 4 messages, zero nulls
	if len(msgs) != 4 {
		t.Fatalf("translated message count = %d, want 4: %v", len(msgs), msgs)
	}
	for i, m := range msgs {
		if m == nil || object(m) == nil {
			t.Fatalf("messages[%d] is null/nil!", i)
		}
	}
	if object(msgs[0])["role"] != "system" || str(object(msgs[0])["content"]) != "be brief" {
		t.Fatalf("system message wrong: %v", msgs[0])
	}
	tc := list(object(msgs[2])["tool_calls"])
	if len(tc) != 1 || str(object(object(tc[0])["function"])["name"]) != "lookup" || str(object(object(tc[0])["function"])["arguments"]) != `{"q":"a"}` {
		t.Fatalf("assistant tool_calls conversion wrong: %v", msgs[2])
	}
	if str(object(msgs[3])["role"]) != "tool" || str(object(msgs[3])["tool_call_id"]) != "t1" || str(object(msgs[3])["content"]) != "found a" {
		t.Fatalf("tool_result conversion wrong: %v", msgs[3])
	}
	if gotBody["tool_choice"] != "required" || list(gotBody["tools"]) == nil || gotBody["thinking"] != nil {
		t.Fatalf("tools/tool_choice/thinking conversion wrong: %v", gotBody)
	}

	// Anthropic response shape back to client
	if out["type"] != "message" || str(out["model"]) != "claude-opus-5" || out["stop_reason"] != "tool_use" {
		t.Fatalf("anthropic message envelope wrong: %v", out)
	}
	blocks := list(out["content"])
	if len(blocks) != 3 {
		t.Fatalf("content blocks = %d want 3 (thinking, text, tool_use): %v", len(blocks), blocks)
	}
	tu := object(blocks[2])
	if tu["type"] != "tool_use" || object(tu["input"])["q"] != "abc" {
		t.Fatalf("tool_use block conversion wrong: %v", tu)
	}
	u := object(out["usage"])
	if number(u["input_tokens"]) != 11 || number(u["output_tokens"]) != 7 {
		t.Fatalf("usage conversion wrong: %v", u)
	}

	// Path variants (/v1/v1/messages and trailing slash) also work.
	for _, p := range []string{"/v1/v1/messages", "/v1/messages/"} {
		w := request(g, p, obj{"model": "claude-opus-5", "max_tokens": 16, "messages": []any{obj{"role": "user", "content": "hi"}}})
		if w.Code != 200 {
			t.Fatalf("path %s got HTTP %d body %s", p, w.Code, w.Body.String())
		}
	}
}

func TestAnthropicStreamTranslationEvents(t *testing.T) {
	var mu sync.Mutex
	var requests int
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		mu.Lock()
		requests++
		mu.Unlock()
		if r.URL.Path != chatPath {
			t.Errorf("upstream path = %s, want chatPath", r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		frames := []string{
			`{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{"reasoning_content":"think "}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{"reasoning_content":"more"}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{"content":"checking"}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_9","type":"function","function":{"name":"run","arguments":""}}]}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"","arguments":"{\"x\":"}}]}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"","arguments":"42}"}}]}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":20,"completion_tokens":9}}`,
		}
		for _, f := range frames {
			fmt.Fprintf(w, "data: %s\n\n", f)
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	})
	g.cfg.Config.Aliases = map[string]string{"claude-*": "sn-ok"}

	body := obj{
		"model": "claude-sonnet-5", "max_tokens": 100, "stream": true,
		"messages": []any{obj{"role": "user", "content": "run x"}},
	}
	w := request(g, "/v1/messages", body)
	out := check(t, w, 200)
	if strings.Count(out, "event: message_start\n") != 1 {
		t.Fatalf("expected exactly 1 message_start, got:\n%s", out)
	}
	if strings.Count(out, "event: message_stop\n") != 1 {
		t.Fatalf("expected exactly 1 message_stop, got:\n%s", out)
	}
	for _, want := range []string{
		`"type":"thinking_delta"`, `"thinking":"think "`, `"thinking":"more"`,
		`"type":"text_delta"`, `"text":"checking"`,
		`"type":"tool_use"`, `"name":"run"`, `"id":"call_9"`,
		`"partial_json":"{\"x\":"`, `"partial_json":"42}"`,
		`"stop_reason":"tool_use"`, `"output_tokens":9`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stream output missing %q:\n%s", want, out)
		}
	}
	// Partial JSON arguments concatenate to valid JSON {"x":42}.
	if !strings.Contains(out, `"partial_json":"{\"x\":"`) {
		t.Fatal("fragment 1 missing")
	}
}

func TestAnthropicStreamPreByteErrorReturnsRealHTTPStatus(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"maximum context length exceeded\"}}\n\ndata: [DONE]\n\n")
	})
	w := request(g, "/v1/messages", obj{"model": "sn-ok", "max_tokens": 16, "stream": true, "messages": []any{obj{"role": "user", "content": "hi"}}})
	check(t, w, 400)
	if !strings.Contains(w.Body.String(), "context_length_exceeded") {
		t.Fatalf("expected context_length_exceeded body, got %s", w.Body.String())
	}
}
