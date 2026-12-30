package gateway

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestAnthBridgeNonStreamToolsAndAlias(t *testing.T) {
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
			obj{"role": "user", "content": "hi"},
			obj{"role": "assistant", "content": []any{obj{"type": "tool_use", "id": "t1", "name": "lookup", "input": obj{"q": "a"}}}},
			obj{"role": "user", "content": []any{obj{"type": "tool_result", "tool_use_id": "t1", "content": "found a"}}},
		},
		"tools":       []any{obj{"name": "lookup", "description": "search", "input_schema": obj{"type": "object", "properties": obj{"q": obj{"type": "string"}}}}},
		"tool_choice": obj{"type": "any"},
		"thinking":    obj{"type": "enabled", "budget_tokens": 1024},
	}
	out := decoded(t, request(g, "/v1/messages", payload))
	if upstreamPath != chatPath {
		t.Fatalf("upstream path = %s, want %s", upstreamPath, chatPath)
	}
	if gotBody["model"] != "sn-ok" {
		t.Fatalf("upstream model = %v, want sn-ok", gotBody["model"])
	}
	msgs := list(gotBody["messages"])
	if len(msgs) != 4 {
		t.Fatalf("message count = %d want 4 (system,user,assistant,tool): %v", len(msgs), msgs)
	}
	for i, m := range msgs {
		if m == nil || object(m) == nil {
			t.Fatalf("messages[%d] is null", i)
		}
	}
	if str(object(msgs[0])["role"]) != "system" || str(object(msgs[0])["content"]) != "be brief" {
		t.Fatalf("system wrong: %v", msgs[0])
	}
	tc := list(object(msgs[2])["tool_calls"])
	if len(tc) != 1 || str(object(object(tc[0])["function"])["arguments"]) != `{"q":"a"}` {
		t.Fatalf("assistant tool_calls wrong: %v", msgs[2])
	}
	if str(object(msgs[3])["role"]) != "tool" || str(object(msgs[3])["tool_call_id"]) != "t1" || str(object(msgs[3])["content"]) != "found a" {
		t.Fatalf("tool result wrong: %v", msgs[3])
	}
	if gotBody["tool_choice"] != "required" || list(gotBody["tools"]) == nil || gotBody["thinking"] != nil {
		t.Fatalf("tool_choice/tools/thinking wrong: %v", gotBody)
	}

	if out["type"] != "message" || str(out["model"]) != "claude-opus-5" || out["stop_reason"] != "tool_use" {
		t.Fatalf("anthropic envelope wrong: %v", out)
	}
	blocks := list(out["content"])
	if len(blocks) != 3 {
		t.Fatalf("blocks=%d want 3: %v", len(blocks), blocks)
	}
	if object(blocks[2])["type"] != "tool_use" || str(object(object(blocks[2])["input"])["q"]) != "abc" {
		t.Fatalf("tool_use block wrong: %v", blocks[2])
	}
	if number(object(out["usage"])["input_tokens"]) != 11 || number(object(out["usage"])["output_tokens"]) != 7 {
		t.Fatalf("usage wrong: %v", out["usage"])
	}

	// Path variants
	for _, p := range []string{"/v1/v1/messages", "/v1/messages/"} {
		w := request(g, p, obj{"model": "claude-opus-5", "max_tokens": 16, "messages": []any{obj{"role": "user", "content": "hi"}}})
		if w.Code != 200 {
			t.Fatalf("path %s got %d: %s", p, w.Code, w.Body.String())
		}
	}
}

func TestAnthBridgeStreamAndSpaces(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		if r.URL.Path != chatPath {
			t.Errorf("upstream path %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		frames := []string{
			`{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{"content":"hello"}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{"content":" "}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{"content":"world"}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_9","type":"function","function":{"name":"run","arguments":""}}]}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"","arguments":"{\"x\":"}}]}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"","arguments":"42}"}}]}}]}`,
			`{"id":"c1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":20,"completion_tokens":9}}`,
		}
		for _, f := range frames {
			fmt.Fprintf(w, "data: %s\n\n", f)
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	})
	g.cfg.Config.Aliases = map[string]string{"claude-*": "sn-ok"}

	out := check(t, request(g, "/v1/messages", obj{"model": "claude-sonnet-5", "max_tokens": 100, "stream": true, "messages": []any{obj{"role": "user", "content": "hi"}}}), 200)
	if strings.Count(out, "event: message_start\n") != 1 || strings.Count(out, "event: message_stop\n") != 1 {
		t.Fatalf("message_start/stop count wrong:\n%s", out)
	}
	for _, want := range []string{
		`"text":"hello"`, `"text":" "`, `"text":"world"`,
		`"type":"tool_use"`, `"name":"run"`, `"id":"call_9"`,
		`"partial_json":"{\"x\":"`, `"partial_json":"42}"`,
		`"stop_reason":"tool_use"`, // finish_reason=stop + tool_calls corrected to tool_use
		`"output_tokens":9`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stream missing %q:\n%s", want, out)
		}
	}
}

func TestAnthBridgeModelRetrieveAndPath(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		fmt.Fprint(w, complete)
	})
	g.cfg.Config.Aliases = map[string]string{"claude-opus-5": "sn-ok"}
	for _, tc := range []struct {
		p    string
		code int
	}{
		{"/v1/models/sn-ok", 200},
		{"/v1/models/claude-opus-5", 200},
		{"/v1/models/nope-xyz", 404},
	} {
		w := request(g, tc.p, nil)
		if w.Code != tc.code {
			t.Fatalf("%s got %d want %d: %s", tc.p, w.Code, tc.code, w.Body.String())
		}
	}
}
