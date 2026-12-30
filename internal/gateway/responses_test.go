package gateway

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestResponsesRoutesAndUsage(t *testing.T) {
	seen := make(chan obj, 10)
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		if r.URL.Path != chatPath || r.Method != "POST" {
			t.Errorf("wrong route %s %s", r.Method, r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		var m obj
		if e := decode(body, &m); e != nil {
			t.Error(e)
		}
		seen <- m
		fmt.Fprint(w, `{"id":"c","model":"provider","choices":[{"message":{"role":"assistant","content":" OK "},"finish_reason":"stop"}],"usage":{"prompt_tokens":8,"completion_tokens":3,"total_tokens":11,"prompt_tokens_details":{"cached_tokens":4},"completion_tokens_details":{"reasoning_tokens":2}}}`)
	})
	g.cfg.Config.Aliases = map[string]string{"claude-opus-5": "other", "claude-*": "sn-ok", "claude-sonnet-*": "other"}
	for _, tc := range []struct{ path, id, kind, rule, aliasTarget, up string }{
		{"/v1/responses", "claude-opus-5", "exact", "claude-opus-5", "other", "other-p"},
		{"/v1/v1/responses/", "claude-sonnet-4-5", "wildcard", "claude-sonnet-*", "other", "other-p"},
		{"/responses", "claude-haiku-4-5", "wildcard", "claude-*", "sn-ok", "sn-ok"},
		{"/v1/messages", "claude-opus-5", "exact", "claude-opus-5", "other", "other-p"},
		{"/v1/chat/completions", "sn-ok", "direct", "", "sn-ok", "sn-ok"},
		{"/v1/chat/completions", defaultAlias, "builtin", defaultAlias, defaultModel, defaultModel},
		{"/v1/chat/completions", "", "default", "", defaultModel, defaultModel},
	} {
		input := obj{"model": tc.id, "messages": []any{obj{"role": "user", "content": "private message"}}}
		responses := strings.Contains(tc.path, "responses")
		if responses {
			input = obj{"model": tc.id, "input": "private message", "instructions": "private system", "max_output_tokens": 64, "text": obj{"format": obj{"type": "json_schema", "name": "answer", "schema": obj{"type": "object"}, "strict": true}}, "store": false, "metadata": obj{"session_id": "private-id"}}
		}
		out := decoded(t, request(g, tc.path, input))
		var got obj
		select {
		case got = <-seen:
		default:
			t.Fatal("upstream not called")
		}
		if got["model"] != tc.up {
			t.Fatalf("model %v want %s", got["model"], tc.up)
		}
		if responses {
			msgs := list(got["messages"])
			if len(msgs) != 2 || object(msgs[0])["content"] != "private system" || object(msgs[1])["content"] != "private message" || str(got["max_tokens"]) != "64" || got["input"] != nil || got["metadata"] != nil || object(object(got["response_format"])["json_schema"])["name"] != "answer" {
				t.Fatalf("bad chat translation: %v", got)
			}
			if out["object"] != "response" || !strings.HasPrefix(str(out["id"]), "resp_") || out["status"] != "completed" || out["model"] != tc.id || len(list(out["output"])) != 1 {
				t.Fatalf("bad envelope %v", out)
			}
			item := object(list(out["output"])[0])
			if item["type"] != "message" || object(list(item["content"])[0])["text"] != " OK " {
				t.Fatal(item)
			}
			u := object(out["usage"])
			if str(u["total_tokens"]) != "11" || str(object(u["input_tokens_details"])["cached_tokens"]) != "4" || str(object(u["output_tokens_details"])["reasoning_tokens"]) != "2" {
				t.Fatal(u)
			}
		}
		rows := list(decoded(t, request(g, "/admin/usage?limit=1", nil))["rows"])
		if len(rows) != 1 {
			t.Fatal(rows)
		}
		row := object(rows[0])
		if row["requested_model"] != tc.id || row["alias_rule"] != tc.rule || row["alias_type"] != tc.kind || row["resolved_model"] != tc.aliasTarget || row["upstream_model"] != tc.up || row["model"] != tc.up || strings.Contains(string(encode(row)), "private") {
			t.Errorf("route %s: %v", tc.id, row)
		}
	}
}
func TestResponsesToolsAndHistory(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		b, _ := io.ReadAll(r.Body)
		var data obj
		_ = decode(b, &data)
		msgs := list(data["messages"])
		if len(msgs) != 4 || len(list(object(msgs[1])["tool_calls"])) != 2 || object(msgs[3])["tool_call_id"] != "b" || object(msgs[2])["content"] != " result " || data["parallel_tool_calls"] != false || object(object(data["tool_choice"])["function"])["name"] != "next" || len(list(data["tools"])) != 1 {
			t.Errorf("wrong chat request: %s", b)
		}
		fmt.Fprint(w, `{"choices":[{"message":{"content":null,"tool_calls":[{"id":"c","type":"function","function":{"name":"next","arguments":"{\"x\":1}"}}]},"finish_reason":"tool_calls"}]}`)
	})
	body := `{"model":"sn-ok","tools":[{"type":"function","name":"next","parameters":{"type":"object"}}],"tool_choice":{"type":"function","name":"next"},"parallel_tool_calls":false,"input":[{"role":"user","content":[{"type":"input_text","text":"read"},{"type":"input_image","image_url":"data:image/png;base64,AAAA"}]},{"type":"function_call","call_id":"a","name":"read","arguments":"{}"},{"type":"function_call","call_id":"b","name":"read","arguments":"{}"},{"type":"function_call_output","call_id":"a","output":" result "},{"type":"function_call_output","call_id":"b","output":"2"}]}`
	out := decoded(t, request(g, "/v1/responses", body))
	if len(list(out["output"])) != 1 {
		t.Fatal(out)
	}
	item := object(list(out["output"])[0])
	if item["type"] != "function_call" || item["name"] != "next" || item["call_id"] != "c" || item["arguments"] != `{"x":1}` {
		t.Fatal(item)
	}
}

func TestResponsesMergesAssistantTurnWithReasoningAndToolCalls(t *testing.T) {
	var gotMessages []any
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		b, _ := io.ReadAll(r.Body)
		var data obj
		_ = decode(b, &data)
		gotMessages = list(data["messages"])
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}]}`)
	})
	body := obj{
		"model": "sn-ok",
		"input": []any{
			obj{"role": "user", "content": "commit changes"},
			obj{"type": "reasoning", "summary": []any{obj{"type": "summary_text", "text": "check status first"}}},
			obj{"type": "message", "role": "assistant", "content": []any{obj{"type": "output_text", "text": "执行提交并推送："}}},
			obj{"type": "function_call", "call_id": "c1", "name": "bash", "arguments": `{"cmd":"git status"}`},
			obj{"type": "function_call", "call_id": "c2", "name": "bash", "arguments": `{"cmd":"git push"}`},
			obj{"type": "function_call_output", "call_id": "c1", "output": "clean"},
			obj{"type": "function_call_output", "call_id": "c2", "output": "pushed"},
		},
	}
	check(t, request(g, "/v1/responses", body), 200)
	if len(gotMessages) != 4 {
		t.Fatalf("expected 4 merged messages (user, single assistant, tool c1, tool c2), got %d: %v", len(gotMessages), gotMessages)
	}
	asst := object(gotMessages[1])
	if asst["role"] != "assistant" || asst["content"] != "执行提交并推送：" || asst["reasoning_content"] != "check status first" || len(list(asst["tool_calls"])) != 2 {
		t.Fatalf("expected merged assistant turn with reasoning_content, text, and 2 tool_calls, got: %v", asst)
	}
}

func TestResponsesStream(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		b, _ := io.ReadAll(r.Body)
		var m obj
		_ = decode(b, &m)
		if r.URL.Path != chatPath || m["stream"] != true || object(m["stream_options"])["include_usage"] != true {
			t.Errorf("wrong stream request: %s", b)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, data := range []string{
			`{"choices":[{"delta":{"reasoning_content":"plan "}}]}`,
			`{"choices":[{"delta":{"content":"Hello "}}]}`,
			`{"choices":[{"delta":{"content":"world"}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"left","arguments":"{\"x\":"}},{"index":1,"id":"b","function":{"name":"right","arguments":"{}"}}]}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]},"finish_reason":"tool_calls"}]}`,
			`{"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":4}}`,
			"[DONE]"} {
			fmt.Fprintf(w, "data: %s\n\n", data)
		}
	})
	w := request(g, "/v1/responses", `{"model":"sn-ok","input":"hi","stream":true}`)
	raw := check(t, w, 200)
	if !strings.HasPrefix(w.Header().Get("Content-Type"), "text/event-stream") || strings.Contains(raw, "[DONE]") {
		t.Fatal(raw)
	}
	seq := 0
	var events []string
	var last obj
	for _, frame := range strings.Split(strings.TrimSpace(raw), "\n\n") {
		name, data, ok := strings.Cut(frame, "\ndata: ")
		var m obj
		if !ok || decode([]byte(data), &m) != nil || "event: "+str(m["type"]) != name || str(m["sequence_number"]) != fmt.Sprint(seq) {
			t.Fatalf("event %d: %s", seq, frame)
		}
		seq++
		events = append(events, str(m["type"]))
		last = m
	}
	if len(events) < 10 || events[0] != "response.created" || events[1] != "response.in_progress" || last["type"] != "response.completed" {
		t.Fatal(raw)
	}
	for _, event := range []string{"response.output_text.delta", "response.output_text.done", "response.content_part.done", "response.function_call_arguments.delta", "response.function_call_arguments.done", "response.output_item.done", "response.reasoning_summary_text.delta"} {
		if !strings.Contains(raw, "event: "+event+"\n") {
			t.Fatal(event, raw)
		}
	}
	final := object(last["response"])
	items := list(final["output"])
	if len(items) != 4 || object(list(object(items[1])["content"])[0])["text"] != "Hello world" || object(items[2])["arguments"] != `{"x":1}` || object(items[3])["call_id"] != "b" || str(object(final["usage"])["total_tokens"]) != "14" {
		t.Fatal(final)
	}
}
func TestResponsesRejectBeforeUpstream(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream request") })
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("POST", "/v1/responses", nil))
	check(t, w, 401)
	for _, body := range []string{
		`{}`, `{"input":[{"type":"function_call_output","call_id":"missing","output":"foo"}]}`,
		`{"input":"a","tools":[{"type":"web_search"}]}`, `{"input":true}`, `{"input":"abc","stream":"yes"}`,
		`{"input":"x","background":true}`, `{"input":"x","metadata":"oops"}`, `{"input":"x","max_output_tokens":-1}`,
		`{"input":"x","max_output_tokens":"4"}`, `{"input":"x","tool_choice":{"type":"function","name":"missing"}}`,
		`{"input":[{"role":"user","content":[{"type":"input_file","file_id":"foo"}]}]}`,
	} {
		check(t, request(g, "/v1/responses", body), 400)
	}
	g.cfg.Config.Stop = true
	check(t, request(g, "/v1/responses", `{"input":"hi"}`), 503)
}

func TestResponseContinuationAndDeletion(t *testing.T) {
	var sessions = make(chan string, 3)
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		sessions <- r.Header.Get("X-Raccoon-Session-ID")
		raw, _ := io.ReadAll(r.Body)
		var m obj
		_ = decode(raw, &m)
		if strings.Contains(string(raw), "second") {
			msgs := list(m["messages"])
			if len(msgs) != 4 || object(msgs[1])["content"] != "first" || object(msgs[2])["role"] != "assistant" || strings.Contains(string(raw), "old instruction") {
				t.Errorf("history %s", raw)
			}
		}
		fmt.Fprint(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)
	})
	first := decoded(t, request(g, "/v1/responses", obj{"input": "first", "instructions": "old instruction", "store": true, "model": "sn-ok"}))
	id := str(first["id"])
	path := "/v1/responses/" + id
	check(t, request(g, path, nil), 200)
	second := decoded(t, request(g, "/v1/responses", obj{"input": "second", "instructions": "new", "previous_response_id": id, "model": "sn-ok"}))
	if len(sessions) != 2 || <-sessions != <-sessions {
		t.Fatal("session not reused")
	}
	check(t, request(g, "/v1/responses/"+str(second["id"]), nil), 404)
	r := httptest.NewRequest("DELETE", path, nil)
	r.Header.Set("Authorization", "Bearer gateway")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	check(t, w, 200)
	check(t, request(g, path, nil), 404)
	check(t, request(g, "/v1/responses", obj{"input": "third", "previous_response_id": id}), 404)
}

func TestResponsesFailuresAndFallback(t *testing.T) {
	for _, tc := range []struct {
		name, raw string
		status    int
		want      string
	}{
		{"early", "data: {\"error\":{\"message\":\"maximum context length exceeded\"}}\n\n", 400, "context_length_exceeded"},
		{"partial", "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n", 200, "response.failed"},
		{"filtered", "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"content_filter\"}]}\n\ndata: [DONE]\n\n", 200, "response.incomplete"},
		{"length", "data: {\"choices\":[{\"delta\":{\"content\":\"abc\"},\"finish_reason\":\"length\"}]}\n\n", 200, "max_output_tokens"},
		{"fallback", `{"choices":[{"message":{"content":"test"},"finish_reason":"stop"}]}`, 200, "response.completed"},
		{"empty", "data: [DONE]\n\n", 502, "incomplete_stream"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == catalogPath {
					models(w)
					return
				}
				if tc.name != "fallback" {
					w.Header().Set("Content-Type", "text/event-stream")
				}
				fmt.Fprint(w, tc.raw)
			})
			g.cfg.Config.JSONStream = true
			s := check(t, request(g, "/v1/responses", obj{"model": "sn-ok", "input": "hi", "stream": true}), tc.status)
			if !strings.Contains(s, tc.want) || strings.Contains(s, "[DONE]") || tc.name != "fallback" && strings.Contains(s, "response.completed") {
				t.Fatalf("unexpected response %s", s)
			}
		})
	}
}

func TestResponsesToolIntegrity(t *testing.T) {
	for _, tc := range []struct {
		name, reason, args string
		duplicate          bool
	}{
		{"malformed", "tool_calls", "{", false}, {"duplicate", "tool_calls", "{}", true},
		{"filtered", "content_filter", "{}", false}, {"truncated", "length", "{", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			call := obj{"id": "abc", "type": "function", "function": obj{"name": "read", "arguments": tc.args}}
			calls := []any{call}
			if tc.duplicate {
				calls = append(calls, call)
			}
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == catalogPath {
					models(w)
					return
				}
				writeJSON(w, 200, obj{"choices": []any{obj{"message": obj{"tool_calls": calls}, "finish_reason": tc.reason}}})
			})
			g.cfg.Config.JSONStream = true
			body := obj{"input": "test", "model": "sn-ok", "store": true}
			status, event := 502, "response.failed"
			if tc.reason != "tool_calls" {
				status, event = 200, "response.incomplete"
			}
			raw := check(t, request(g, "/v1/responses", body), status)
			if status == 200 && (!strings.Contains(raw, `"status":"incomplete"`) || strings.Contains(raw, `"arguments":"{}"`)) {
				t.Fatal(raw)
			}
			body["stream"] = true
			raw = check(t, request(g, "/v1/responses", body), 200)
			if !strings.Contains(raw, "event: "+event+"\n") || strings.Contains(raw, "response.function_call_arguments.done") || strings.Contains(raw, "response.completed") {
				t.Fatal(raw)
			}
			if len(g.responses.entries) > 0 {
				t.Fatal("stored failed or incomplete response")
			}
		})
	}
}

func TestResponsesRouteJournal(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		fmt.Fprint(w, `{"choices":[{"message":{"content":"private answer"},"finish_reason":"stop"}]}`)
	})
	g.cfg.Config.Aliases = map[string]string{"claude-*": "sn-ok", "claude-bad": "missing"}
	check(t, request(g, "/v1/responses", obj{"model": "claude-bad", "input": "private prompt"}), 400)
	stored := decoded(t, request(g, "/v1/responses", obj{"model": "claude-x", "input": "private prompt", "store": true, "metadata": obj{"user_id": "private user"}}))
	b, err := os.ReadFile(filepath.Join(g.dir, "usage.jsonl"))
	if err != nil || strings.Contains(string(b), "private") || strings.Contains(string(b), str(stored["id"])) {
		t.Fatal("invalid journal", err)
	}
	reloaded := &gateway{dir: g.dir}
	reloaded.loadUsage()
	rows := reloaded.usageRows
	if len(rows) != 2 || rows[0]["requested_model"] != "claude-bad" || rows[0]["resolved_model"] != "missing" || rows[0]["upstream_model"] != "" || rows[0]["alias_rule"] != "claude-bad" || rows[1]["alias_rule"] != "claude-*" || rows[1]["upstream_model"] != "sn-ok" {
		t.Fatal(rows)
	}
	if _, p := reloaded.responses.get(str(stored["id"]), false); p == nil || p.Status != 404 {
		t.Fatal("response survived restart")
	}
}

func TestResponseCacheEviction(t *testing.T) {
	var c responseCache
	for i := 0; i <= maxResponses; i++ {
		if p := c.put(fmt.Sprint(i), savedResponse{body: []byte("a"), history: []byte("b")}); p != nil {
			t.Fatal(p)
		}
	}
	if _, p := c.get("0", false); p == nil || p.Status != 404 || c.size != 2*maxResponses {
		t.Fatal("oldest not evicted")
	}
	c.mu.Lock()
	c.entries[0].expires = time.Now().Add(-time.Second)
	c.mu.Unlock()
	if _, p := c.get("1", false); p == nil || p.Status != 404 || c.size != 2*(maxResponses-1) {
		t.Fatal("expired entry retained")
	}
}
