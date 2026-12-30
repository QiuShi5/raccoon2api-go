package gateway

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func testMsgs(turns ...string) []any {
	out := make([]any, len(turns))
	for i, s := range turns {
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		out[i] = obj{"role": role, "content": s}
	}
	return out
}

func TestConvTrackerBranchIsolation(t *testing.T) {
	tr := newConvTracker()

	// Conversation A starts and continues linearly.
	a1 := tr.token(testMsgs("你好"))
	a2 := tr.token(testMsgs("你好", "A的回答", "A的追问"))
	if a1 != a2 {
		t.Fatalf("same chain changed token: %q -> %q", a1, a2)
	}

	// Conversation B shares the opening turn, then diverges.
	b1 := tr.token(testMsgs("你好"))
	if b1 != a1 {
		t.Fatal("identical shared prefix before divergence should reuse the prefix token")
	}
	b2 := tr.token(testMsgs("你好", "B的不同回答", "B的追问"))
	if b2 == a1 {
		t.Fatal("diverging branch reused original branch token")
	}

	// Descendants of branch B must stay on branch B's token.
	b3 := tr.token(testMsgs("你好", "B的不同回答", "B的追问", "B的回答2", "B的追问2"))
	if b3 != b2 {
		t.Fatalf("branch B continuation did not keep its branch token: %q != %q", b3, b2)
	}

	// Returning to branch A still restores A's original token.
	a3 := tr.token(testMsgs("你好", "A的回答", "A的追问", "A的回答2", "A的追问2"))
	if a3 != a1 {
		t.Fatalf("original branch A lost its token after fork: %q != %q", a3, a1)
	}

	// Retrying an already recorded prefix returns that branch's token again.
	if got := tr.token(testMsgs("你好", "B的不同回答", "B的追问")); got != b2 {
		t.Fatalf("replayed branch B prefix got %q, want %q", got, b2)
	}
}

func TestConvTrackerDeeperForkAndSystemRoles(t *testing.T) {
	tr := newConvTracker()
	base := []any{obj{"role": "system", "content": "sys"}, obj{"role": "user", "content": "hi"}}
	t1 := append([]any{}, base...)
	s1 := tr.token(t1)
	s1b := tr.token(append(append([]any{}, base...), obj{"role": "assistant", "content": "r1"}))
	if s1 != s1b {
		t.Fatal("first continuation after system+user should inherit token")
	}
	// Fork at depth 2 (different second user turn after different assistant answer).
	f1 := tr.token([]any{base[0], base[1], obj{"role": "assistant", "content": "r2"}, obj{"role": "user", "content": "other"}})
	if f1 == s1 {
		t.Fatal("deep fork did not allocate a new token")
	}
}

func TestConvTrackerTTLAndCapacity(t *testing.T) {
	tr := newConvTracker()
	u1 := testMsgs("expire-me")
	tok := tr.token(u1)

	// Backdate root's children to simulate idle TTL expiry.
	tr.mu.Lock()
	for _, ch := range tr.root.children {
		ch.lastSeen = time.Now().Add(-convTTL - time.Minute)
	}
	tr.mu.Unlock()
	next := tr.token(u1)
	if next == tok {
		t.Fatal("expired conversation token was reused after TTL")
	}
	tr.mu.Lock()
	if tr.nodes != 1 {
		t.Fatalf("expired subtree not cleaned up: nodes=%d want 1", tr.nodes)
	}
	tr.mu.Unlock()

	// Fill the tree with live branches beyond convMaxNodes and verify the cap holds.
	full := newConvTracker()
	for i := 0; i < convMaxNodes+500; i++ {
		full.token(testMsgs(fmt.Sprintf("unique opening %d", i)))
	}
	full.mu.Lock()
	nodes := full.nodes
	full.mu.Unlock()
	if nodes > convMaxNodes {
		t.Fatalf("tracker exceeded node cap: nodes=%d cap=%d", nodes, convMaxNodes)
	}
	// Degraded fallback is stateless, deterministic for identical input and does not grow the tree.
	chain := testMsgs("overflow conversation", "overflow reply", "overflow follow-up")
	fa := full.token(chain)
	fb := full.token(chain)
	if fa == "" || fa != fb {
		t.Fatalf("overflow fallback should be non-empty and deterministic: %q vs %q", fa, fb)
	}
	full.mu.Lock()
	after := full.nodes
	full.mu.Unlock()
	if after > convMaxNodes {
		t.Fatalf("fallback grew tree past cap: %d", after)
	}

	// Once live entries expire, pruning frees capacity for new branches.
	full.mu.Lock()
	for _, ch := range full.root.children {
		ch.lastSeen = time.Now().Add(-convTTL - time.Hour)
	}
	full.lastPrune = time.Now().Add(-2 * time.Minute)
	full.mu.Unlock()
	_ = full.token(testMsgs("brand new after expiry", "a", "b"))
	full.mu.Lock()
	freed := full.nodes
	full.mu.Unlock()
	if freed >= convMaxNodes/2 {
		t.Fatalf("pruneExpired did not reclaim expired nodes: %d", freed)
	}
}

func TestConvTrackerConcurrent(t *testing.T) {
	g := &gateway{}
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				_ = g.sessionToken(testMsgs("shared opening", fmt.Sprintf("branch %d-%d", n, i)))
			}
		}(w)
	}
	wg.Wait()
}

func TestSessionUpstreamHeadersEndToEnd(t *testing.T) {
	for _, tc := range []struct {
		name, path, up, reply string
	}{
		{"openai", "/v1/chat/completions", chatPath, complete},
		{"anthropic", "/v1/messages", msgPath, `{"type":"message","model":"real","content":[{"type":"text","text":"hi"}],"usage":{"input_tokens":7,"output_tokens":1}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var headers []string
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == catalogPath {
					models(w)
					return
				}
				if r.URL.Path != tc.up {
					t.Errorf("unexpected upstream path %s", r.URL.Path)
				}
				mu.Lock()
				headers = append(headers, r.Header.Get("X-Raccoon-Session-ID"))
				mu.Unlock()
				fmt.Fprint(w, tc.reply)
			})

			send := func(msgs []any, explicit string) string {
				body := encode(obj{"model": "sn-ok", "messages": msgs})
				req := httptest.NewRequest("POST", tc.path, bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer gateway")
				if explicit != "" {
					req.Header.Set("X-Session-ID", explicit)
				}
				w := httptest.NewRecorder()
				g.ServeHTTP(w, req)
				if w.Code != 200 {
					t.Fatalf("status %d: %s", w.Code, w.Body.String())
				}
				mu.Lock()
				defer mu.Unlock()
				got := headers[len(headers)-1]
				if len(got) != len("sess-0-")+8 {
					t.Fatalf("session header format changed: %q", got)
				}
				return got
			}

			// Chain A: linear turns share one upstream session header.
			ha1 := send(testMsgs("你好"), "")
			ha2 := send(testMsgs("你好", "A的回答", "A的问题2"), "")
			if ha1 != ha2 {
				t.Fatalf("chain A turn 2 got different upstream session header: %q vs %q", ha2, ha1)
			}
			// Chain B: same opening, diverging turn 2 must get its own header.
			hb2 := send(testMsgs("你好", "B的回答", "B的问题2"), "")
			if hb2 == ha1 {
				t.Fatal("forked conversation collided with chain A upstream session header")
			}
			hb3 := send(testMsgs("你好", "B的回答", "B的问题2", "B的回答2", "B的问题3"), "")
			if hb3 != hb2 {
				t.Fatal("chain B turn 3 did not stay on its forked session header")
			}
			// Chain A resumes on its original header.
			ha3 := send(testMsgs("你好", "A的回答", "A的问题2", "A的回答2", "A的问题3"), "")
			if ha3 != ha1 {
				t.Fatal("chain A did not resume its original upstream session header")
			}

			// Branch isolation also separates sticky session keys.
			g.mu.Lock()
			var keys int
			for k := range g.sticky {
				if k != digest("explicit-same") {
					keys++
				}
			}
			g.mu.Unlock()
			if keys < 2 {
				t.Fatalf("expected distinct sticky sessions for branches, got %d", keys)
			}

			// Explicit X-Session-ID keeps the legacy stable digest mapping and overrides prefix forks.
			explicitHash := digest("client-explicit-id")
			expectedHeader := "sess-0-" + digest(g.accounts["one"].UID + "|" + explicitHash)[:8]
			he1 := send(testMsgs("你好", "A的回答", "完全不同分支1"), "client-explicit-id")
			he2 := send(testMsgs("另一段", "毫不相关"), "client-explicit-id")
			he3 := send(testMsgs("第三段内容", "还是不同"), "other-explicit-id")
			if he1 != expectedHeader || he2 != expectedHeader {
				t.Fatalf("explicit X-Session-ID mapping changed: %q %q want %q", he1, he2, expectedHeader)
			}
			if he3 == he1 {
				t.Fatal("distinct explicit X-Session-ID values collided")
			}
		})
	}
}
