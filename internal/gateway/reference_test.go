package gateway

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestGatewayRefreshAfterRestart(t *testing.T) {
	var posts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/refresh") || r.Method != "POST" {
			t.Errorf("unexpected path %v", r.URL.Path)
			return
		}
		var req obj
		b, _ := io.ReadAll(r.Body)
		if decode(b, &req) != nil || req["refresh_token"] != "rotating" {
			t.Error("expected fixture credential only")
			return
		}
		posts.Add(1)
		http.Error(w, "test service unavailable", 503)
	})
	a := g.accounts["one"]
	d := a.Account
	d.Exp = time.Now().Unix() - 60
	if err := g.saveLocked(a, d); err != nil {
		t.Fatal(err)
	}
	p := g.token(context.Background(), a, "")
	if p == nil || p.Status != 503 {
		t.Fatal("expected fixture 503")
	}
	next, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	p = next.token(context.Background(), next.accounts["one"], "")
	t.Logf("same refresh credential, first request + restart + second request: upstream POST count=%d", posts.Load())
	if p == nil || p.Code != "refresh_uncertain" || posts.Load() != 1 {
		t.Fail()
	}
}
func TestGatewayRefreshIdentity(t *testing.T) {
	// An unverified payload is used solely as a consistency signal, never as proof of identity.
	payload := base64.RawURLEncoding.EncodeToString(encode(obj{"user_id": "two", "exp": time.Now().Unix() + 3600}))
	fixture := "fixture." + payload + ".fixture"
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/refresh") {
			t.Error("unexpected request")
			return
		}
		w.Write(encode(obj{"data": obj{"access_token": fixture}}))
	})
	a := g.accounts["one"]
	p := g.token(context.Background(), a, a.Access)
	next, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	saved := next.accounts["one"].Access == fixture
	t.Logf("account=one, response missing top-level uid, access payload user_id=two: accepted=%v persisted=%v", p == nil, saved)
	if saved || p == nil {
		t.Fail()
	}
}
func TestGatewayOpenAIToolDelta(t *testing.T) {
	w := httptest.NewRecorder()
	out := newStreamOutput(context.Background(), w, false, 1, 0, func() {})
	var body strings.Builder
	for _, fn := range []obj{{"name": "lookup", "arguments": "{"}, {"name": "", "arguments": "}"}} {
		delta := obj{"tool_calls": []obj{{"index": 0, "function": fn}}}
		fmt.Fprintf(&body, "data: %s\n\n", encode(obj{"choices": []obj{{"index": 0, "delta": delta}}}))
	}
	body.WriteString("data: [DONE]\n\n")
	res := relay(context.Background(), out, strings.NewReader(body.String()), defaults().Config, func(*problem) {})
	out.finish(&res)
	empty := strings.Contains(w.Body.String(), "\"name\":\"\"")
	t.Logf("second tool arguments fragment: empty function.name forwarded=%v", empty)
	if res.p != nil || empty || !strings.Contains(w.Body.String(), `"arguments":"}"`) {
		t.Fail()
	}
}
func TestGatewayConfigTypo(t *testing.T) {
	g := localAccounts(t)
	before := g.config().GlobalDaily
	w := request(g, "/admin/settings", obj{"raccoon": obj{"global_daliy_limit": 50}})
	after := g.config().GlobalDaily
	t.Logf("typo global_daliy_limit=50: HTTP %d; effective daily limit %d -> %d", w.Code, before, after)
	if w.Code != 400 || after != before {
		t.Fail()
	}
}
func TestGatewayStartupMetadata(t *testing.T) {
	g := localAccounts(t)
	path := g.path("one")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var d obj
	if err = decode(b, &d); err != nil {
		t.Fatal(err)
	}
	d["custom_field"] = obj{"custom": "example"}
	if err = atomicSave(path, d); err != nil {
		t.Fatal(err)
	}
	if g, err = newGateway(g.dir); err != nil {
		t.Fatal(err)
	}
	if err = g.change("note", g.accounts["one"], obj{"note": "edited"}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encode(g.state())), "custom_field") {
		t.Fatal("opaque field leaked")
	}
	b, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	kept := strings.Contains(string(b), "custom_field")
	t.Logf("after startup and note edit: custom account field retained=%v", kept)
	if !kept {
		t.Fail()
	}
}
func TestGatewayEarlyErrors(t *testing.T) {
	g := localAccounts(t)
	invalid := request(g, "/v1/chat/completions", "{")
	g.inflight = g.config().GlobalConcurrent
	busy := request(g, "/v1/chat/completions", sample)
	g.inflight = 0
	n := object(g.usage("10")["summary"])["requests"]
	t.Logf("invalid JSON=%d; admission full=%d; usage.rows=%v", invalid.Code, busy.Code, n)
	if invalid.Code != 400 || busy.Code != 429 || n != 2 {
		t.Fail()
	}
}
func TestGatewayDirectoryOfflineRestart(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { calls.Add(1); models(w) })
	check(t, request(g, "/admin/models", nil), 200)
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": true}), 200)
	before := request(g, "/admin/models", nil)
	next, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	next.password = "admin"
	after := request(next, "/admin/models", nil)
	t.Logf("stopped admin catalog before restart=%d after restart=%d, upstream total=%d", before.Code, after.Code, calls.Load())
	if before.Code != 200 || after.Code != 200 || !strings.Contains(after.Body.String(), `"source":"disk"`) || calls.Load() != 1 {
		t.Fail()
	}
}
func TestGatewayJSONInsteadOfStream(t *testing.T) {
	var posts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		posts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, complete)
	})
	w := request(g, "/v1/chat/completions", strings.Replace(sample, "{", "{\"stream\":true,", 1))
	t.Logf("stream requested, complete valid chat JSON received: HTTP=%d POSTs=%d", w.Code, posts.Load())
	if w.Code != 502 || !strings.Contains(w.Body.String(), "unexpected_response") || posts.Load() != 1 {
		t.Fail()
	}
}
func TestGatewayBatchProgress(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			w.Write(encode(obj{"data": obj{"available_points": 21}}))
		default:
			http.Error(w, "limited", 429)
		}
	})
	for _, id := range []string{"two", "three"} {
		if _, err := g.importOne(obj{"uid": id, "access_token": "test-" + id}); err != nil {
			t.Fatal(err)
		}
	}
	w := request(g, "/admin/credits/refresh", obj{"uids": []string{"one", "two", "three"}})
	recorded := number(g.accounts["one"].Balance["available_points"]) == 21
	hasRows := strings.Contains(w.Body.String(), "\"results\"")
	t.Logf("3-account job, upstream 200 then 429: HTTP=%d, calls=%d, first balance updated=%v, progress included=%v", w.Code, calls.Load(), recorded, hasRows)
	if w.Code != 429 || calls.Load() != 2 || !recorded || !hasRows || !strings.Contains(w.Body.String(), `"skipped":true`) {
		t.Fail()
	}
}
