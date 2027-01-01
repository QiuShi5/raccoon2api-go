package gateway

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestProactiveContextCompactionGuard(t *testing.T) {
	var chatPosts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			fmt.Fprint(w, `{"code":0,"data":{"categories":[{"models":[{"model_name":"sn-kimi-k3-2-flash","context_window":512000,"max_tokens":100000}]}]}}`)
			return
		}
		n := chatPosts.Add(1)
		switch n {
		case 1:
			// Simulate upstream reporting 410,000 prompt tokens (over 80% of 512,000 = 409,600).
			fmt.Fprint(w, `{"id":"c1","model":"sn-kimi-k3-2-flash","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":410000,"completion_tokens":80,"total_tokens":410080}}`)
		default:
			fmt.Fprint(w, `{"id":"c2","model":"sn-kimi-k3-2-flash","choices":[{"message":{"role":"assistant","content":"summary"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1200,"completion_tokens":50,"total_tokens":1250}}`)
		}
	})

	reqWithSession := func(path string, body obj) *http.Request {
		r := httptestRequest(path, body)
		r.Header.Set("X-Claude-Code-Session-ID", "sess-compact-test")
		return r
	}
	do := func(path string, body obj) *http.Response {
		rec := recordRequest(g, reqWithSession(path, body))
		return rec.Result()
	}

	tool := obj{"type": "function", "name": "bash", "parameters": obj{"type": "object"}}
	longText := strings.Repeat("hello world coding session context ", 40)

	// Turn 1: succeeds and records ground-truth upstream usage (410,080 tokens) for this session.
	w1 := recordRequest(g, reqWithSession("/v1/responses", obj{
		"model": "sn-kimi-k3-2-flash",
		"input": []any{obj{"role": "user", "content": longText}},
		"tools": []any{tool},
	}))
	check(t, w1, 200)
	if chatPosts.Load() != 1 {
		t.Fatalf("expected 1 upstream post, got %d", chatPosts.Load())
	}

	// Turn 2 (same session, continuing with tools): exceeds 80% of 512,000 (409,600) -> local 400 context_length_exceeded!
	w2 := recordRequest(g, reqWithSession("/v1/responses", obj{
		"model": "sn-kimi-k3-2-flash",
		"input": []any{
			obj{"role": "user", "content": longText},
			obj{"role": "assistant", "content": "ok"},
			obj{"role": "user", "content": "continue task"},
		},
		"tools": []any{tool},
	}))
	body2 := check(t, w2, 400)
	if !strings.Contains(body2, "context_length_exceeded") || !strings.Contains(body2, "prompt is too long") || !strings.Contains(body2, "maximum context length") {
		t.Fatalf("unexpected soft limit error body: %s", body2)
	}
	if chatPosts.Load() != 1 {
		t.Fatalf("proactive guard must reject locally without calling upstream, posts=%d", chatPosts.Load())
	}
	if a := g.accounts["one"]; a.Hold != "" || a.Failures != 0 || a.Until != 0 {
		t.Fatalf("proactive guard must not penalize account: %+v", a.Account)
	}

	// Turn 3a (explicit compaction request without tools): allowed through.
	w3a := recordRequest(g, reqWithSession("/v1/responses", obj{
		"model": "sn-kimi-k3-2-flash",
		"input": []any{
			obj{"role": "user", "content": longText},
			obj{"role": "assistant", "content": "ok"},
			obj{"role": "user", "content": "Please summarize our conversation."},
		},
	}))
	check(t, w3a, 200)
	if chatPosts.Load() != 2 {
		t.Fatalf("expected tool-less compaction request to pass through, posts=%d", chatPosts.Load())
	}

	withTools := obj{
		"model": "sn-kimi-k3-2-flash",
		"input": []any{
			obj{"role": "user", "content": longText},
			obj{"role": "user", "content": "Your task is to create a detailed summary of the conversation so far."},
		},
		"tools": []any{tool},
	}
	check(t, recordRequest(g, reqWithSession("/v1/responses", withTools)), 400)
	withTools["compact_context"] = true
	check(t, recordRequest(g, reqWithSession("/v1/responses", withTools)), 200)
	if chatPosts.Load() != 3 {
		t.Fatalf("expected only explicitly flagged compaction with tools to pass, posts=%d", chatPosts.Load())
	}

	// Turn 4 (after compaction, history is much shorter): bypasses stale 410K total and succeeds!
	w4 := recordRequest(g, reqWithSession("/v1/responses", obj{
		"model": "sn-kimi-k3-2-flash",
		"input": []any{obj{"role": "user", "content": "compacted summary: proceed"}},
		"tools": []any{tool},
	}))
	check(t, w4, 200)
	if chatPosts.Load() != 4 {
		t.Fatalf("expected compacted conversation to succeed, posts=%d", chatPosts.Load())
	}
	_ = do
}

func TestCompactionGuardRequiresExplicitCompactionSignal(t *testing.T) {
	ordinary := obj{
		"messages": []any{obj{"role": "user", "content": "Please answer this question."}},
	}
	if isCompactionRequest(ordinary) {
		t.Fatal("ordinary tool-less request must remain subject to the context guard")
	}
	ordinary["tools"] = []any{obj{"type": "function", "name": "lookup"}}
	ordinary["tool_choice"] = "none"
	if isCompactionRequest(ordinary) {
		t.Fatal("tool_choice=none must not by itself bypass the context guard")
	}
	compaction := obj{
		"messages": []any{obj{"role": "user", "content": "Please summarize the conversation so far."}},
	}
	if !isCompactionRequest(compaction) {
		t.Fatal("explicit compaction prompt should bypass the guard")
	}
}

func TestContextUsageEvictsOldestActiveEntry(t *testing.T) {
	g := &gateway{sessionUsage: map[string]sessionContextUsage{}}
	now := time.Now()
	for i := 0; i < contextUsageMaxEntries; i++ {
		g.sessionUsage[fmt.Sprintf("session-%d", i)] = sessionContextUsage{
			promptTokens: i + 1,
			estTokens:    i + 1,
			textBytes:    100,
			at:           now.Add(-time.Duration(i%100+1) * time.Second),
		}
	}
	g.recordSessionTokens("new-session", "model", obj{"prompt_tokens": 100, "completion_tokens": 1}, 100, 100)
	if _, ok := g.sessionUsage["new-session\x00model"]; !ok {
		t.Fatal("new context usage entry was dropped at capacity")
	}
	if len(g.sessionUsage) != contextUsageMaxEntries {
		t.Fatalf("context usage size = %d, want %d", len(g.sessionUsage), contextUsageMaxEntries)
	}
}

func TestContextUsageSeparatesConversationLineage(t *testing.T) {
	g := &gateway{sessionUsage: map[string]sessionContextUsage{
		contextUsageKey("session", "model", "first-conversation"): {
			promptTokens: 10000,
			estTokens:    9000,
			textBytes:    1000,
			at:           time.Now(),
		},
	}}
	got := g.observedSessionTokens("session", "model", 1000, 1000, "second-conversation")
	if got != 1000 {
		t.Fatalf("different conversation lineage reused %d tokens", got)
	}
}

func TestContextUsageSeparatesClientScopes(t *testing.T) {
	var posts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			fmt.Fprint(w, `{"code":0,"data":{"categories":[{"models":[{"model_name":"sn-kimi-k3-2-flash","context_window":512000,"max_tokens":100000}]}]}}`)
			return
		}
		if posts.Add(1) == 1 {
			fmt.Fprint(w, `{"id":"c1","model":"sn-kimi-k3-2-flash","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":410000,"completion_tokens":80}}`)
			return
		}
		fmt.Fprint(w, `{"id":"c2","model":"sn-kimi-k3-2-flash","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1200,"completion_tokens":50}}`)
	})
	tool := obj{"type": "function", "name": "lookup"}
	makeReq := func(ua string) *http.Request {
		r := httptestRequest("/v1/responses", obj{
			"model": "sn-kimi-k3-2-flash",
			"input": []any{obj{"role": "user", "content": strings.Repeat("hello world ", 80)}},
			"tools": []any{tool},
		})
		r.Header.Set("X-Session-ID", "shared-session")
		r.Header.Set("User-Agent", ua)
		return r
	}
	check(t, recordRequest(g, makeReq("client-a")), 200)
	check(t, recordRequest(g, makeReq("client-b")), 200)
	if posts.Load() != 2 {
		t.Fatalf("different client scopes should not reuse context usage, posts=%d", posts.Load())
	}
}

func TestContextSoftLimitTokensAndImageEstimation(t *testing.T) {
	var chatPosts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		chatPosts.Add(1)
		fmt.Fprint(w, complete)
	})

	// Configure explicit token soft limit of 2000 tokens.
	check(t, request(g, "/admin/settings", obj{"context_soft_limit_pct": 0, "context_soft_limit_tokens": 2000}), 200)

	// Invalid settings rejected.
	check(t, request(g, "/admin/settings", obj{"context_soft_limit_pct": 101}), 400)
	check(t, request(g, "/admin/settings", obj{"context_soft_limit_pct": -1}), 400)
	check(t, request(g, "/admin/settings", obj{"context_soft_limit_tokens": -5}), 400)

	anthTool := obj{"name": "bash", "input_schema": obj{"type": "object", "properties": obj{}}}

	// A huge base64 image (~100 KB) must count as ~1024 tokens, NOT 25,000 tokens, so it passes!
	bigImg := strings.Repeat("A", 100000)
	wImg := request(g, "/v1/messages", obj{
		"model": "sn-ok", "max_tokens": 64,
		"tools": []any{anthTool},
		"messages": []any{obj{"role": "user", "content": []any{
			obj{"type": "image", "source": obj{"type": "base64", "media_type": "image/png", "data": bigImg}},
			obj{"type": "text", "text": "describe image"},
		}}},
	})
	check(t, wImg, 200)
	if chatPosts.Load() != 1 {
		t.Fatalf("base64 image falsely triggered soft limit")
	}

	// Genuine long text (> 2000 tokens) with tools triggers Anthropic 400 context_length_exceeded locally.
	bigText := strings.Repeat("这是一段用于测试上下文主动压缩保护的中文文本。", 300)
	wBig := request(g, "/v1/messages", obj{
		"model": "sn-ok", "max_tokens": 64,
		"tools":    []any{anthTool},
		"messages": []any{obj{"role": "user", "content": bigText}},
	})
	body := check(t, wBig, 400)
	if !strings.Contains(body, `"type":"invalid_request_error"`) || !strings.Contains(body, "context_length_exceeded") || !strings.Contains(body, "prompt is too long") {
		t.Fatalf("unexpected Anthropic 400 error: %s", body)
	}
	if chatPosts.Load() != 1 {
		t.Fatalf("expected local rejection without upstream call, posts=%d", chatPosts.Load())
	}

	// Disabling both settings allows the same large prompt through.
	check(t, request(g, "/admin/settings", obj{"context_soft_limit_pct": 0, "context_soft_limit_tokens": 0}), 200)
	check(t, request(g, "/v1/messages", obj{
		"model": "sn-ok", "max_tokens": 64,
		"tools":    []any{anthTool},
		"messages": []any{obj{"role": "user", "content": bigText}},
	}), 200)
	if chatPosts.Load() != 2 {
		t.Fatalf("expected upstream call when guard disabled, posts=%d", chatPosts.Load())
	}
}

func httptestRequest(path string, body obj) *http.Request {
	r, _ := http.NewRequest("POST", "http://example.com"+path, strings.NewReader(string(encode(body))))
	r.Header.Set("Content-Type", "application/json")
	if strings.Contains(path, "messages") {
		r.Header.Set("x-api-key", "gateway")
	} else {
		r.Header.Set("Authorization", "Bearer gateway")
	}
	return r
}

func recordRequest(g *gateway, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	return w
}
