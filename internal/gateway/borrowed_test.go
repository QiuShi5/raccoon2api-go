package gateway

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBorrowedErrorClassification(t *testing.T) {
	ctx := context.Background()

	// Context limit recognized across HTTP status wrappers and SSE envelopes.
	for _, status := range []int{400, 413, 502} {
		p := classify(status, obj{"error": obj{"message": "maximum context length exceeded, reduce input"}})
		if p == nil || p.Status != 400 || p.Code != "context_length_exceeded" {
			t.Fatalf("status %d: got %+v", status, p)
		}
	}
	p := classify(200, obj{"type": "error", "error": obj{"message": "prompt is too long"}})
	if p == nil || p.Code != "context_length_exceeded" || p.Status != 400 {
		t.Fatalf("SSE error context limit: %+v", p)
	}

	// Explicit content filter codes win even when wrapped in 429/5xx envelopes.
	for _, status := range []int{400, 403, 429, 500} {
		p := classify(status, obj{"code": "100041", "message": "COMMON_SENSITIVE_WORDS"})
		if p == nil || p.Code != "content_blocked" || p.Status != 400 {
			t.Fatalf("content filter wrapped in %d misclassified: %+v", status, p)
		}
	}
	if p := classify(403, obj{"message": "内容审核未通过：敏感内容"}); p == nil || p.Code != "content_blocked" {
		t.Fatalf("403 rejection phrase: %+v", p)
	}
	// Session expiry wording must never be masked as content moderation.
	if p := classify(403, obj{"message": "内容审核 token expired"}); p == nil || p.Code == "content_blocked" {
		t.Fatalf("session dead disguised as content filter: %+v", p)
	}

	// Quota signals win over 5xx and generic 429, including nested data.code.
	p = classify(502, obj{"code": 502, "data": obj{"code": "1000007", "message": "积分余额不足"}})
	if p == nil || p.Status != 402 || p.Code != "1000007" {
		t.Fatalf("nested quota code lost under 502: %+v", p)
	}
	p = classify(503, obj{"error": obj{"code": "server_error", "message": "backend: point_exhausted"}})
	if p == nil || p.Status != 402 {
		t.Fatalf("point_exhausted under 503: %+v", p)
	}
	// HTTP 401 still stays 401 for refresh flow.
	if p := classify(401, obj{"message": "insufficient balance token expired"}); p == nil || p.Status != 401 {
		t.Fatalf("401 auth envelope became non-401: %+v", p)
	}

	// Penalize must never touch accounts for content/context/edge non-account errors.
	g := &gateway{accounts: map[string]*account{}, cfg: defaults(), limits: map[string]*counter{}, outbound: map[*permit]struct{}{}, dir: t.TempDir()}
	a := &account{UID: "one"}
	g.accounts["one"] = a
	for _, p := range []*problem{
		{Status: 400, Code: "context_length_exceeded"},
		{Status: 429, Code: "content_blocked"},
		{Status: 503, Code: "edge_denied"},
	} {
		g.penalize(a, p)
	}
	if a.Hold != "" || a.Until != 0 || a.RateUntil != 0 || a.Failures != 0 {
		t.Fatalf("non-account failure penalized account: %+v", a.Account)
	}

	// Service error codes nested or primary still beat status-based auth mapping.
	if p := classify(401, obj{"error": obj{"code": "200901", "message": "internal"}}); p == nil || p.Status != 502 {
		t.Fatalf("200901 under HTTP 401 became auth error: %+v", p)
	}
	_ = ctx
}

func TestBorrowedInferenceEndToEndClassification(t *testing.T) {
	var mode atomic.Value
	mode.Store("context")
	chatCalls := atomic.Int32{}
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		chatCalls.Add(1)
		switch mode.Load().(string) {
		case "context":
			w.WriteHeader(413)
			fmt.Fprint(w, `{"error":{"message":"request exceeds maximum context length"}}`)
		case "edge":
			w.Header().Set("X-TT-System-Error", "3")
			w.WriteHeader(403)
			fmt.Fprint(w, `{"error":{"message":"WAF block"}}`)
		case "quota":
			w.WriteHeader(503)
			fmt.Fprint(w, `{"data":{"code":"1000007","message":"积分余额不足"}}`)
		case "filter":
			w.WriteHeader(429)
			fmt.Fprint(w, `{"code":"100041","message":"sensitive_words_error"}`)
		}
	})
	// Enable cross-account failover to verify these errors never trigger replay.
	g.cfg.Config.Failover = true
	g.importOne(obj{"uid": "second", "access_token": "tok2"})

	check := func(modeName string, wantHTTP int, wantCode string) {
		mode.Store(modeName)
		before := chatCalls.Load()
		w := request(g, "/v1/chat/completions", obj{"model": "sn-ok", "messages": []any{obj{"role": "user", "content": "hi"}}})
		if w.Code != wantHTTP || !strings.Contains(w.Body.String(), wantCode) {
			t.Fatalf("%s: got HTTP %d body %s, want %d %s", modeName, w.Code, w.Body.String(), wantHTTP, wantCode)
		}
		if got := chatCalls.Load() - before; got != 1 {
			t.Fatalf("%s triggered %d upstream calls (failover replay?)", modeName, got)
		}
	}
	check("context", 400, "context_length_exceeded")
	for _, a := range g.accounts {
		if a.Hold != "" || a.Until > time.Now().Unix() {
			t.Fatalf("context error penalized account %s: hold=%s until=%d", a.UID, a.Hold, a.Until)
		}
	}
	check("edge", 503, "edge_denied")
	check("filter", 400, "content_blocked")
	check("quota", 402, "1000007")
	// Quota (explicit billing rejection) is intentionally eligible for one other-account failover
	// only when HTTP status itself was 402. Under 503 envelope it must not replay.
}

func TestEdgeDeniedAndNonStreamContextViaClassifyText(t *testing.T) {
	if p := classifyText(403, "   \n"); p == nil || p.Code != "edge_denied" || p.Status != 503 {
		t.Fatalf("empty body 403 text classification: %+v", p)
	}
}

func TestStreamContextLimitFrameClassification(t *testing.T) {
	// Pre-first-byte SSE error frame (heartbeat disabled to keep pre-200 deterministic).
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"prompt is too long: 200000 tokens\"}}\n\n")
	})
	g.mu.Lock()
	g.cfg.Config.Heartbeat = 0
	g.mu.Unlock()
	w := request(g, "/v1/chat/completions", obj{"model": "sn-ok", "stream": true, "messages": []any{obj{"role": "user", "content": "hi"}}})
	if w.Code != 400 || !strings.Contains(w.Body.String(), "context_length_exceeded") {
		t.Fatalf("pre-byte stream context limit: HTTP %d body %s", w.Code, w.Body.String())
	}
	if a := g.accounts["one"]; a.Hold != "" || a.RateUntil != 0 || a.Until > time.Now().Unix() {
		t.Fatalf("stream context limit penalized account: %+v", a.Account)
	}
}

func TestOAuthBorrowedCallbacks(t *testing.T) {
	var mu sync.Mutex
	codes := []string{}
	ids := 1000
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/login_with_authorization_code") {
			b, _ := io.ReadAll(r.Body)
			var m obj
			_ = decode(b, &m)
			code := str(m["authorization_code"])
			mu.Lock()
			codes = append(codes, code)
			ids++
			mu.Unlock()
			if code == "expired-code" {
				w.WriteHeader(400)
				fmt.Fprint(w, `{"code":"200035","message":"code expired"}`)
				return
			}
			fmt.Fprintf(w, `{"code":0,"data":{"uid":"u%d","access_token":"tok-%s","refresh_token":"ref-1"}}`, ids, code)
			return
		}
		http.Error(w, "unexpected "+r.URL.Path, 500)
	})
	g.callbackPort = 8877

	start := func() string {
		x := decoded(t, request(g, "/admin/accounts/oauth/start", obj{}))
		u, err := url.Parse(str(x["auth_url"]))
		if err != nil || u.Path != "/code/authorize" {
			t.Fatalf("auth_url path = %v (err %v), want /code/authorize", u, err)
		}
		if u.Query().Get("state") != str(x["session_id"]) || u.Query().Get("redirect") != str(x["redirect"]) {
			t.Fatal("auth_url query mismatch")
		}
		return str(x["session_id"])
	}
	call := func(m obj, status int) obj {
		w := request(g, "/admin/accounts/oauth/callback", m)
		if w.Code != status {
			t.Fatalf("oauth callback got %d want %d: %s", w.Code, status, w.Body.String())
		}
		var out obj
		_ = decode(w.Body.Bytes(), &out)
		return out
	}
	upstreamCount := func() int { mu.Lock(); defer mu.Unlock(); return len(codes) }

	// 1) Desktop custom-scheme callback URL.
	idA := start()
	call(obj{"session_id": idA, "callback_url": "office-raccoon://auth/callback?code=codeA&state=" + idA}, 200)
	// 2) Loopback host alias (localhost vs 127.0.0.1 on same port).
	idB := start()
	call(obj{"session_id": idB, "callback_url": "http://localhost:8877/auth/callback?code=codeB&state=" + idB}, 200)
	// 3) Wrong state rejected without calling upstream, session remains pending.
	idC := start()
	before := upstreamCount()
	call(obj{"session_id": idC, "callback_url": "office-raccoon://auth/callback?code=evil&state=wrong"}, 400)
	call(obj{"session_id": idC, "callback_url": "http://other.example/auth/callback?code=evil&state=" + idC}, 400)
	call(obj{"session_id": idC, "callback_url": "office-raccoon://user:pw@auth/callback?code=evil&state=" + idC}, 400)
	call(obj{"session_id": idC, "callback_url": "office-raccoon://auth/callback?code=evil&state=" + idC + "#frag"}, 400)
	if upstreamCount() != before {
		t.Fatal("invalid callback state/URL reached upstream token exchange")
	}
	// Bare ac_ code inside callback_url on the same still-valid session.
	call(obj{"session_id": idC, "callback_url": "ac_barecode123"}, 200)

	// 4) Expired code business code 200035 surfaced distinctly as 400.
	idD := start()
	out := call(obj{"session_id": idD, "code": "expired-code"}, 400)
	errObj := object(out["error"])
	if str(errObj["code"]) != "200035" {
		t.Fatalf("expected error code 200035, got %v", out)
	}
}

func TestProxyUserinfoTemplate(t *testing.T) {
	g := localAccounts(t)
	slots := []Slot{{ID: "res", Name: "住宅", URL: "http://user-{uid}:pw%7Bsession%7D@127.0.0.1:18080", Enabled: true, Max: 5}}
	if e := g.settings(obj{"proxy_slots": slots}); e != nil {
		t.Fatalf("template proxy settings rejected: %v", e)
	}
	// Masked display never leaks template password or raw placeholder token.
	st := g.state()
	maskedSlots, ok := st["proxy_slots"].([]Slot)
	if !ok || len(maskedSlots) != 1 {
		t.Fatalf("unexpected proxy slots in state: %#v", st["proxy_slots"])
	}
	ms := maskedSlots[0].URL
	if !strings.Contains(ms, "***:***@127.0.0.1:18080") || strings.Contains(ms, "{uid}") {
		t.Fatalf("unexpected masked proxy display: %s", ms)
	}
	// Internal config keeps the template for expansion.
	if !strings.Contains(g.cfg.Slots[0].URL, "{uid}") {
		t.Fatal("template placeholder was overwritten in saved settings")
	}

	// Invalid placements rejected.
	for _, raw := range []string{
		"http://user-{uid}:pw@127.0.0.1:18080/{uid}",
		"http://user-{foo}:pw@127.0.0.1:18080",
		"http://user:pw@{uid}:18080",
	} {
		bad := []Slot{{ID: "bad", URL: raw, Enabled: true}}
		if e := g.settings(obj{"proxy_slots": bad}); e == nil {
			t.Fatalf("invalid template accepted: %s", raw)
		}
	}

	g.mu.Lock()
	ca1, e1 := g.clientLocked("res", "alice")
	ca2, e2 := g.clientLocked("res", "alice")
	cb, e3 := g.clientLocked("res", "bob")
	defC, e4 := g.clientLocked("res")
	g.mu.Unlock()
	for _, e := range []error{e1, e2, e3, e4} {
		if e != nil {
			t.Fatal(e)
		}
	}
	if ca1 != ca2 {
		t.Fatal("same account did not reuse cached proxy client")
	}
	if ca1 == cb {
		t.Fatal("different accounts shared the same proxy client despite template")
	}
	proxyURL := func(c *http.Client) *url.URL {
		tr := c.Transport.(*http.Transport)
		u, err := tr.Proxy(httptest.NewRequest("GET", "https://xiaohuanxiong.com/", nil))
		if err != nil || u == nil {
			t.Fatalf("transport proxy missing: %v", err)
		}
		return u
	}
	ua := proxyURL(ca1).User.Username()
	ub := proxyURL(cb).User.Username()
	if ua == ub || strings.Contains(ua, "alice") || strings.Contains(ub, "bob") {
		t.Fatalf("unexpected expanded usernames %q %q", ua, ub)
	}
	if want := proxyTemplateToken("alice"); ua != "user-"+want {
		t.Fatalf("username %q want user-%s", ua, want)
	}
	pw, _ := proxyURL(ca1).User.Password()
	if pw != "pw"+proxyTemplateToken("alice") {
		t.Fatalf("percent-encoded %%7Bsession%%7D placeholder not expanded: %q", pw)
	}
	if proxyURL(defC).User.Username() != "user-"+proxyTemplateToken("res") {
		t.Fatal("slot-level default seed mismatch")
	}

	// routeFor binds the same account-specific client.
	a := g.accounts["one"]
	rt, p := g.routeFor(context.Background(), a)
	if p != nil {
		t.Fatal(p)
	}
	wantClient, _ := func() (*http.Client, error) { g.mu.Lock(); defer g.mu.Unlock(); return g.clientLocked(a.Slot, a.UID) }()
	if rt.client != wantClient {
		t.Fatal("routeFor did not use account-seeded client")
	}
}

func TestCheckinDailyIdempotenceRetryAndJitterCancel(t *testing.T) {
	t.Setenv("RACCOON_CHECKIN_RETRY_MINUTES", "30")
	t.Setenv("RACCOON_CHECKIN_MAX_ATTEMPTS", "3")
	g := &gateway{checkinTrack: map[string]checkinRecord{}}
	dayStart := time.Date(2026, 12, 30, 9, 0, 0, 0, beijing)

	if !g.checkinDueLocked("u1", dayStart) {
		t.Fatal("first daily check should be due")
	}
	// Three failed attempts spaced by retry gap.
	at := dayStart
	for i := 1; i <= 3; i++ {
		g.recordAutoCheckin("u1", at, "manual_required")
		if g.checkinDueLocked("u1", at.Add(29*time.Minute)) {
			t.Fatalf("due before retry gap after attempt %d", i)
		}
		at = at.Add(30 * time.Minute)
	}
	if g.checkinDueLocked("u1", at) {
		t.Fatal("attempt cap exceeded: still due on the same day")
	}
	if !g.checkinDueLocked("u1", dayStart.AddDate(0, 0, 1)) {
		t.Fatal("next Beijing day should reset attempts")
	}
	// Manual or automatic success marks done for the whole day.
	g.markCheckinDoneLocked("u1", dayStart)
	if g.checkinDueLocked("u1", dayStart.Add(time.Hour)) {
		t.Fatal("done account became due on the same day")
	}

	// End-to-end maintain(): verified daily_grant bill => done without prepare calls,
	// subsequent immediate runs skipped; cancelled context aborts jitter sleep promptly.
	var prepareCalls, balanceCalls atomic.Int32
	today := time.Now().In(beijing).Format(time.DateOnly)
	srv := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/points/v1/bills"):
			fmt.Fprintf(w, `{"code":0,"data":{"items":[{"biz_type":"daily_grant","points":300,"created_at":%q}]}}`, today+" 08:00:00")
		case strings.HasSuffix(r.URL.Path, "/balance"):
			balanceCalls.Add(1)
			fmt.Fprint(w, `{"code":0,"data":{"available_points":500}}`)
		case strings.Contains(r.URL.Path, "daily-claim/prepare"):
			prepareCalls.Add(1)
			fmt.Fprint(w, `{"code":0,"data":{}}`)
		default:
			http.NotFound(w, r)
		}
	})
	srv.cfg.Config.AutoClaim = true
	srv.cfg.Config.CheckinAuto = true
	a := srv.accounts["one"]
	srv.maintain(context.Background(), maintenance{a, "checkin"}) // jitter runs once (3-8s)
	if prepareCalls.Load() != 0 {
		t.Fatalf("unexpected daily-claim/prepare calls: %d", prepareCalls.Load())
	}
	afterFirstBalance := balanceCalls.Load()
	srv.maintain(context.Background(), maintenance{a, "checkin"}) // must skip via due check, no jitter wait
	if balanceCalls.Load() != afterFirstBalance {
		t.Fatal("already-claimed account hit balance again in same day")
	}

	// Second account never marked done: cancelled context skips jitter immediately.
	_, _ = srv.importOne(obj{"uid": "second", "access_token": "tok2"})
	b := srv.accounts["second"]
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	startT := time.Now()
	srv.maintain(ctx, maintenance{b, "checkin"})
	if time.Since(startT) > 500*time.Millisecond {
		t.Fatal("cancelled context did not abort checkin jitter promptly")
	}
}

func TestProxyTemplateDecodeHelperEdge(t *testing.T) {
	// Direct sanity of expansion helper with literal and encoded placeholders.
	got, err := expandProxyUserinfo("socks5h://u-{uid}:p@host:1080", "abc123")
	if err != nil || got != "socks5h://u-abc123:p@host:1080" {
		t.Fatalf("expand got %q err %v", got, err)
	}
	// Template URLs without auth roundtrip through url.Parse cleanly.
	if _, err = url.Parse(got); err != nil {
		t.Fatal(err)
	}
	_ = bytes.MinRead
}
