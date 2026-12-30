package gateway

import (
	"fmt"
	"io"
	"net/http"
	"strings"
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
				obj{"type": "tool_result", "tool_use_id": "t1", "content": "  found a\n"},
				obj{"type": "text", "text": "continue"},
			}},
		},
		"tools":       []any{obj{"name": "lookup", "description": "search", "input_schema": obj{"type": "object", "properties": obj{"q": obj{"type": "string"}}}}},
		"tool_choice": obj{"type": "any"},
		"thinking":    obj{"type": "enabled", "budget_tokens": 1024},
	}
	out := decoded(t, request(g, "/v1/messages", payload))
	if upstreamPath != chatPath {
		t.Fatalf("upstream path = %s, want %s (translated chat completions)", upstreamPath, chatPath)
	}
	if gotBody["model"] != "sn-ok" {
		t.Fatalf("upstream model = %v, want resolved sn-ok", gotBody["model"])
	}
	msgs := list(gotBody["messages"])
	if len(msgs) != 5 || object(msgs[4])["role"] != "user" || object(msgs[4])["content"] != "continue" {
		t.Fatalf("expected follow-up text after the matching tool result: %v", msgs)
	}
	parts := list(object(msgs[1])["content"])
	if len(parts) != 2 || object(object(parts[0])["image_url"])["url"] != "data:image/png;base64,AAAA" || object(parts[1])["text"] != "find abc" {
		t.Fatalf("missing image or text: %v", parts)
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
	if len(tc) != 1 || str(object(object(tc[0])["function"])["name"]) != "lookup" || str(object(object(tc[0])["function"])["arguments"]) != `{"q":"a"}` || object(msgs[2])["reasoning_content"] != "old thought" {
		t.Fatalf("assistant tool_calls/reasoning conversion wrong: %v", msgs[2])
	}
	if str(object(msgs[3])["role"]) != "tool" || str(object(msgs[3])["tool_call_id"]) != "t1" || object(msgs[3])["content"] != "  found a\n" {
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

func TestAnthropicToolResultImagePreserved(t *testing.T) {
	payload := obj{
		"messages": []any{obj{
			"role": "user",
			"content": []any{obj{
				"type":        "tool_result",
				"tool_use_id": "tool-1",
				"content": []any{
					obj{"type": "text", "text": "screenshot follows"},
					obj{"type": "image", "source": obj{"type": "base64", "media_type": "image/png", "data": "AAAA"}},
				},
			}},
		}},
	}
	converted, p := anthToOpenAI(payload)
	if p != nil {
		t.Fatalf("conversion failed: %v", p)
	}
	msgs := list(converted["messages"])
	if len(msgs) != 1 {
		t.Fatalf("converted messages = %d, want 1", len(msgs))
	}
	tool := object(msgs[0])
	parts := list(tool["content"])
	if len(parts) != 2 {
		t.Fatalf("tool result content = %#v, want text and image parts", tool["content"])
	}
	if str(object(parts[0])["text"]) != "screenshot follows" {
		t.Fatalf("tool result text = %#v", parts[0])
	}
	if str(object(object(parts[1])["image_url"])["url"]) != "data:image/png;base64,AAAA" {
		t.Fatalf("tool result image = %#v", parts[1])
	}
}

func TestAnthropicStopSequencesPreserveWhitespace(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		var data obj
		b, _ := io.ReadAll(r.Body)
		if decode(b, &data) != nil || string(encode(data["stop"])) != "[\"\\n\\nHuman:\",\"\\n\"]" {
			t.Errorf("stop sequences changed in chat payload: %s", b)
		}
		fmt.Fprint(w, complete)
	})
	check(t, request(g, "/v1/messages", obj{
		"model": "sn-ok", "max_tokens": 32, "stop_sequences": []any{"\n\nHuman:", "\n"},
		"messages": []any{obj{"role": "user", "content": "hello"}},
	}), 200)
}

func TestAnthropicStreamTranslationEvents(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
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
		`"stop_reason":"tool_use"`, `"input_tokens":20`, `"output_tokens":9`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stream output missing %q:\n%s", want, out)
		}
	}
}

func TestAnthropicInterleavedToolCalls(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, calls := range []string{
			`[{"index":0,"id":"a","function":{"name":"left","arguments":"{\"x\":"}},{"index":1,"id":"b","function":{"arguments":""}}]`,
			`[{"index":1,"function":{"name":"right","arguments":"{\"y\":"}}]`,
			`[{"index":0,"function":{"arguments":"1}"}},{"index":1,"function":{"arguments":"2}"}}]`,
		} {
			fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"tool_calls\":%s}}]}\n\n", calls)
		}
		fmt.Fprint(w, "data: {\"choices\":[{\"finish_reason\":\"stop\",\"delta\":{}}]}\n\ndata: [DONE]\n\n")
	})
	out := check(t, request(g, "/v1/messages", obj{"model": "sn-ok", "max_tokens": 128, "stream": true,
		"messages": []any{obj{"role": "user", "content": "call both"}}}), 200)
	var blocks []string
	var current string
	for _, line := range strings.Split(out, "\n") {
		data, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		var event obj
		if decode([]byte(data), &event) != nil {
			t.Fatal(line)
		}
		if strings.HasPrefix(str(event["type"]), "content_block_") && str(event["index"]) != fmt.Sprint(len(blocks)) {
			t.Fatalf("unexpected block index: %s", line)
		}
		switch event["type"] {
		case "content_block_start":
			b := object(event["content_block"])
			current = str(b["id"]) + "/" + str(b["name"]) + "/"
		case "content_block_delta":
			current += anthStr(object(event["delta"])["partial_json"])
		case "content_block_stop":
			blocks = append(blocks, current)
			current = ""
		}
	}
	if strings.Join(blocks, ",") != `a/left/{"x":1},b/right/{"y":2}` || !strings.Contains(out, `"stop_reason":"tool_use"`) {
		t.Fatalf("expected one complete block per tool, got %v", blocks)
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

func TestAnthropicStreamWhitespaceDuringToolAndReusedIndex(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		frames := []string{
			`{"choices":[{"delta":{"content":"running:"}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"first","arguments":"{\"a\":"}}]}}]}`,
			`{"choices":[{"delta":{"content":"\n"}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c2","function":{"name":"second","arguments":"{\"b\":2}"}}]}}]}`,
			`{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}`,
		}
		for _, f := range frames {
			fmt.Fprintf(w, "data: %s\n\n", f)
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	})
	out := check(t, request(g, "/v1/messages", obj{"model": "sn-ok", "max_tokens": 128, "stream": true,
		"messages": []any{obj{"role": "user", "content": "run"}}}), 200)
	if strings.Contains(out, "event: error") || !strings.Contains(out, `"name":"first"`) || !strings.Contains(out, `"name":"second"`) || !strings.Contains(out, `"stop_reason":"tool_use"`) {
		t.Fatalf("unexpected stream output:\n%s", out)
	}
}
