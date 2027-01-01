package gateway

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type reviewTransport func(*http.Request) (*http.Response, error)

func (f reviewTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func reviewResponse(b string) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(b))}, nil
}
func reviewClient(g *gateway, f reviewTransport) *feihuClient {
	fc := g.feihuState().fc
	fc.bases = []string{"https://mock.invalid"}
	fc.httpClient = &http.Client{Transport: f}
	return fc
}

func TestRegressionDiskRestart(t *testing.T) {
	g := localAccounts(t)
	for _, enabled := range []bool{true, false} {
		check(t, request(g, "/admin/feihu/settings", obj{"auto_replenish": enabled, "min_accounts": 9}), 200)
		next, e := newGateway(g.dir)
		if e != nil {
			t.Fatal(e)
		}
		got := next.feihuState().cfg
		if got.AutoReplenish != enabled || got.MinAccounts != 9 {
			t.Errorf("saved auto=%t min=9, after restart auto=%t min=%d", enabled, got.AutoReplenish, got.MinAccounts)
		}
	}
}

func TestRegressionModelForm(t *testing.T) {
	g := localAccounts(t)
	check(t, request(g, "/admin/accounts/disabled-models", obj{"uid": "one", "disabled_models": []string{"old"}}), 200)
	for _, bad := range []obj{{"uid": "one", "disabled-models": []string{"new"}}, {"uid": "one", "disabled_models": nil}} {
		check(t, request(g, "/admin/accounts/disabled-models", bad), 400)
		if got := g.accounts["one"].Block; len(got) != 1 || got[0] != "old" {
			t.Fatal("block list cleared", got)
		}
	}
	check(t, request(g, "/admin/accounts/disabled-models", obj{"uid": "one", "disabled_models": []string{}}), 200)
	if len(g.accounts["one"].Block) != 0 {
		t.Fatal("explicit empty list ignored")
	}
}

func TestRegressionStop(t *testing.T) {
	g := localAccounts(t)
	var n int
	reviewClient(g, func(r *http.Request) (*http.Response, error) {
		n++
		if r.URL.Path == "/login" {
			return reviewResponse(`{"code":200,"data":{"token":"example"}}`)
		}
		return reviewResponse(`{"code":200,"data":{"money":10}}`)
	})
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": true}), 200)
	check(t, request(g, "/admin/feihu/start", obj{}), 503)
	w := request(g, "/admin/feihu/test", obj{"user": "test-only", "pass": "dummy"})
	if n != 0 || w.Code != 503 {
		t.Errorf("stopped, mock calls=%d, HTTP=%d, global count=%d", n, w.Code, g.countLocked("", time.Now()).Today)
	}
}

func TestRegressionPause(t *testing.T) {
	g := localAccounts(t)
	g.cfg.Config.Enabled = false
	rs := g.feihuState()
	rs.cfg.User = "demo"
	rs.cfg.Pass = "dummy"
	rs.cfg.AutoReplenish = true
	rs.cfg.MaxAttempts = 1
	var runs atomic.Int32
	rs.browserRunner = func(context.Context, string, func(browserDriver) error) error {
		runs.Add(1)
		return errors.New("mock stopped before any I/O")
	}
	g.checkAutoReplenish()
	for i := 0; i < 100; i++ {
		rs.mu.Lock()
		running := rs.status.Running
		rs.mu.Unlock()
		if !running {
			break
		}
		time.Sleep(time.Millisecond * 5)
	}
	if runs.Load() != 0 {
		t.Errorf("inference paused, background job started %d time(s)", runs.Load())
	}
}

func TestRegressionTestCredentials(t *testing.T) {
	g := localAccounts(t)
	var logins int
	fc := reviewClient(g, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/login" {
			logins++
			if r.URL.Query().Get("user") == "B" {
				return reviewResponse(`{"code":400,"msg":"bad credentials"}`)
			}
			return reviewResponse(`{"code":200,"data":{"token":"test-session"}}`)
		}
		return reviewResponse(`{"code":200,"data":{"money":7}}`)
	})
	if _, err := fc.test(context.Background(), "A", "fixture"); err != nil {
		t.Fatal(err)
	}
	_, err := fc.test(context.Background(), "B", "fixture")
	if err == nil {
		t.Errorf("two independent test identities, only %d login, both reported success", logins)
	}
}

func TestRegressionTestErrorRedaction(t *testing.T) {
	g := localAccounts(t)
	reviewClient(g, func(*http.Request) (*http.Response, error) { return nil, errors.New("mock offline") })
	w := request(g, "/admin/feihu/test", obj{"user": "test", "pass": "MARKER_SHOULD_STAY_PRIVATE"})
	if strings.Contains(w.Body.String(), "MARKER_SHOULD_STAY_PRIVATE") {
		t.Error("synthetic password marker appeared in error returned to admin")
	}
}

func TestRegressionAmbiguousResponse(t *testing.T) {
	g := localAccounts(t)
	var calls int
	fc := reviewClient(g, func(*http.Request) (*http.Response, error) {
		calls++
		return reviewResponse("response incomplete")
	})
	fc.bases = []string{"https://first.invalid", "https://second.invalid"}
	_, _ = fc.requestFallback(context.Background(), "/mock-operation", nil)
	if calls != 1 {
		t.Errorf("received a malformed HTTP 200 response, expected 1 mock call, got %d", calls)
	}
}

func TestRegressionBaseEnv(t *testing.T) {
	t.Setenv("FEIHU_SMS_BASE", "https://one.invalid,https://two.invalid")
	g := localAccounts(t)
	fc := g.feihuState().fc
	if len(fc.bases) != 2 || fc.bases[0] != "https://one.invalid" {
		t.Errorf("expected 2 env bases, got %d defaults", len(fc.bases))
	}
}

func TestReservedAccountNames(t *testing.T) {
	for _, id := range []string{"nul", "CON", "COM1.test", "lpT9"} {
		if !reservedAccountName(id) {
			t.Error("reserved name not recognized", id)
		}
	}
	if runtime.GOOS == "windows" {
		g := localAccounts(t)
		check(t, request(g, "/admin/accounts/import", obj{"uid": "lpt9", "access_token": "dummy"}), 400)
	}
}

func TestRegressionUsageTotal(t *testing.T) {
	g := localAccounts(t)
	g.record(obj{"status": 200, "usage": obj{"total_tokens": 10, "input_tokens": 7, "output_tokens": 3}})
	g.record(obj{"status": 200, "usage": obj{"total_tokens": "invalid", "input_tokens": 1, "output_tokens": 2}})
	g.record(obj{"status": 200, "usage": obj{"prompt_tokens": 4, "completion_tokens": 5}})
	if got := object(g.usage("10")["summary"])["total_tokens"]; got != 22 {
		t.Errorf("expected 22 total tokens, got %v", got)
	}
}

func TestRegressionMultiChoiceEOF(t *testing.T) {
	w := httptest.NewRecorder()
	body := "data: " + `{"choices":[{"index":0,"finish_reason":"stop"},{"index":1,"delta":{"content":"partial"},"finish_reason":null}]}` + "\n\n"
	out := newStreamOutput(context.Background(), w, false, 2, 0, func() {})
	res := relay(context.Background(), out, strings.NewReader(body), defaults().Config, func(*problem) {})
	out.finish(&res)
	if res.p == nil {
		t.Errorf("second choice unfinished, EOF reported as success, synthesized DONE=%t", strings.Contains(w.Body.String(), "[DONE]"))
	}
}

func TestRegressionOccupiedCatalog(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case catalogPath:
			models(w)
		case chatPath:
			fmt.Fprint(w, complete)
		default:
			http.NotFound(w, r)
		}
	})
	if _, e := g.importOne(obj{"uid": "two", "access_token": "second"}); e != nil {
		t.Fatal(e)
	}
	g.cfg.Config.Concurrent = 1
	g.cfg.Config.ControlReserve = 0
	g.cfg.Config.Busy = 0
	if _, p := g.catalog(context.Background(), g.accounts["two"], false); p != nil {
		t.Fatal(p)
	}
	rt, p := g.route(g.accounts["one"])
	if p != nil {
		t.Fatal(p)
	}
	_, ticket, p := g.begin(context.Background(), rt, "points")
	if p != nil {
		t.Fatal(p)
	}
	defer ticket.finish(200)
	w := request(g, "/v1/chat/completions", sample)
	if w.Code != 200 {
		t.Errorf("second account is idle with warm catalog, got HTTP %d %s", w.Code, w.Body.String())
	}
}

func TestRegressionExpiryUpdate(t *testing.T) {
	g := localAccounts(t)
	exp := time.Now().Unix() + 3600
	for _, row := range []obj{{"uid": "one", "access_token": "up-token", "expires_at": exp}, {"uid": "one", "access_token": "up-token", "nickname": "alias"}} {
		check(t, request(g, "/admin/accounts/import?mode=update", row), 200)
	}
	if got := g.accounts["one"].Exp; got != exp {
		t.Errorf("same opaque token, omitted expiry reset to %d", got)
	}
}

func TestRegressionImageBudget(t *testing.T) {
	var posts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/web/llm/v2/images/gen" {
			t.Error("unplanned request")
			return
		}
		posts.Add(1)
		fmt.Fprint(w, `{"data":[{"url":"example"}]}`)
	})
	g.cfg.Config.ImageCost = 4
	g.accounts["one"].Balance = obj{"available_points": 10}
	g.accounts["one"].Reserve = 5
	w1 := request(g, "/v1/images/generations", obj{"prompt": "test"})
	w2 := request(g, "/v1/images/generations", obj{"prompt": "test"})
	if w1.Code != 200 || w2.Code != 402 {
		t.Errorf("cached balance 10, reserve 5, unit cost 4, statuses %d / %d, accepted by mock=%d, local balance=%v", w1.Code, w2.Code, posts.Load(), g.accounts["one"].Balance["available_points"])
	}
}

func TestRegressionProxyTLS(t *testing.T) {
	var hello, connected atomic.Bool
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || r.Method != "CONNECT" || r.Host != "mock.invalid:443" || r.Header.Get("Proxy-Authorization") != "Basic dTpw" {
			t.Error("CONNECT or authentication did not use TLS")
		}
		connected.Store(true)
		c, _, e := w.(http.Hijacker).Hijack()
		if e != nil {
			t.Error(e)
			return
		}
		defer c.Close()
		fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
		_, _ = io.Copy(c, c)
	}))
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { hello.Store(true); return nil, nil }}
	server.StartTLS()
	defer server.Close()
	u, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword("u", "p")
	conn, err := dialProxyTunnel(context.Background(), u, "mock.invalid", 443, time.Second*2, x509.NewCertPool())
	if conn != nil {
		conn.Close()
	}
	if err == nil {
		t.Fatal("untrusted HTTPS proxy certificate accepted")
	}
	if !hello.Load() || connected.Load() {
		t.Fatal("CONNECT must wait for a verified certificate")
	}
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	conn, err = dialProxyTunnel(context.Background(), u, "mock.invalid", 443, time.Second*2, roots)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = conn.Write([]byte("ping"))
	var echo [4]byte
	if _, err := io.ReadFull(conn, echo[:]); err != nil || string(echo[:]) != "ping" || !connected.Load() {
		t.Fatal("TLS tunnel failed", err)
	}
}

type reviewCanceledBody struct{ cancel context.CancelFunc }

func (b reviewCanceledBody) Read([]byte) (int, error) { b.cancel(); return 0, context.Canceled }
func (b reviewCanceledBody) Close() error             { return nil }

func TestRegressionClientCanceled(t *testing.T) {
	parent, stop := context.WithCancel(context.Background())
	defer stop()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	r := &http.Response{StatusCode: 200, Body: reviewCanceledBody{stop}}
	_, _, p := readJSONBounded(ctx, r, 512, 30, cancel)
	if p == nil {
		t.Fatal("unexpected success")
	}
	if p.Status != 499 {
		t.Errorf("caller canceled during JSON read, expected code 499, got %+v, status=%d", p, p.Status)
	}
}

func TestRegressionStoppedMixedCache(t *testing.T) {
	var n atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { n.Add(1); models(w) })
	if _, e := g.importOne(obj{"uid": "two", "access_token": "second"}); e != nil {
		t.Fatal(e)
	}
	if _, p := g.catalog(context.Background(), g.accounts["one"], false); p != nil {
		t.Fatal(p)
	}
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": true}), 200)
	w := request(g, "/admin/models", nil)
	if n.Load() != 1 {
		t.Fatal("unexpected network call")
	}
	if w.Code != 200 || !strings.Contains(w.Body.String(), "sn-ok") {
		t.Errorf("one warm and one cold account, existing cached models unavailable, HTTP %d", w.Code)
	}
}

func TestRegressionImageShape(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "{}")
	})
	w := request(g, "/v1/images/generations", obj{"prompt": "test"})
	if w.Code != 502 || len(g.accounts["one"].calls) != 0 {
		t.Errorf("empty response object treated as success; successful hour counter=%d", len(g.accounts["one"].calls))
	}
}

func TestRegressionOrdinaryStop(t *testing.T) {
	var n atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { n.Add(1); models(w) })
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": true}), 200)
	check(t, request(g, "/v1/chat/completions", sample), 503)
	check(t, request(g, "/v1/messages/count_tokens", sample), 200)
	check(t, request(g, "/admin/models/refresh", obj{}), 503)
	if n.Load() != 0 {
		t.Fatal("unexpected upstream call")
	}
}

func TestRegressionBusyChanges(t *testing.T) {
	g := localAccounts(t)
	a := g.accounts["one"]
	rt, p := g.route(a)
	if p != nil {
		t.Fatal(p)
	}
	_, ticket, p := g.begin(context.Background(), rt, "points")
	if p != nil {
		t.Fatal(p)
	}
	defer ticket.finish(200)
	a.busy = 1
	check(t, request(g, "/admin/accounts/disable", obj{"uid": "one"}), 200)
	if _, issue := g.route(a); issue == nil || issue.Code != "disabled" {
		t.Fatal("disabled account admitted")
	}
	if _, err := g.saveLogin(context.Background(), route{}, obj{"uid": "one", "access_token": "newlocal"}); err != nil {
		t.Fatal(err)
	}
	if !a.Disabled || a.Access != "newlocal" {
		t.Fatal("unexpected reauthorization state")
	}
	check(t, request(g, "/admin/accounts/user-agent", obj{"uid": "one", "user_agent": "new-route"}), 400)
	check(t, request(g, "/admin/accounts/enable", obj{"uid": "one"}), 200)
	if _, _, p := g.begin(context.Background(), rt, "points"); p == nil || p.Code != "changed" {
		t.Fatal("stale route admitted")
	}
	a.busy = 0
}

func TestRegressionSSE401(t *testing.T) {
	var refresh, rejected, replay atomic.Int32
	seen, finish := make(chan struct{}), make(chan struct{})
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case catalogPath:
			models(w)
		case "/api/web/auth/v1/refresh":
			refresh.Add(1)
			fmt.Fprint(w, `{"data":{"access_token":"newlocal"}}`)
		case chatPath:
			body, _ := io.ReadAll(r.Body)
			if strings.Contains(string(body), `"stream":true`) {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n")
				w.(http.Flusher).Flush()
				close(seen)
				select {
				case <-finish:
				case <-r.Context().Done():
				case <-time.After(8 * time.Second):
				}
				fmt.Fprint(w, "data: [DONE]\n\n")
				return
			}
			if r.Header.Get("Authorization") == "Bearer up-token" {
				rejected.Add(1)
				w.WriteHeader(401)
				fmt.Fprint(w, `{"code":200003}`)
				return
			}
			replay.Add(1)
			fmt.Fprint(w, complete)
		default:
			http.NotFound(w, r)
		}
	})
	g.cfg.Config.Concurrent = 2
	g.cfg.Config.GlobalConcurrent = 2
	done := make(chan int, 1)
	go func() {
		done <- request(g, "/v1/chat/completions", strings.Replace(sample, "{", `{"stream":true,`, 1)).Code
	}()
	defer func() {
		close(finish)
		if <-done != 200 {
			t.Error("stream failed")
		}
	}()
	select {
	case <-seen:
	case <-time.After(3 * time.Second):
		t.Fatal("no SSE")
	}
	w := request(g, "/v1/chat/completions", sample)
	t.Logf("1 open SSE, account & global cap 2; second request: 401 count=%d, refresh=%d, replay=%d, HTTP=%d", rejected.Load(), refresh.Load(), replay.Load(), w.Code)
	if w.Code != 200 || refresh.Load() != 1 || rejected.Load() != 1 || replay.Load() != 1 {
		t.Error("unexpected refresh sequence")
	}
}

func TestRegressionOpenAIParameters(t *testing.T) {
	fields := []string{"response_format", "n", "seed", "presence_penalty", "frequency_penalty", "logit_bias", "user", "parallel_tool_calls"}
	for _, opt := range []bool{false, true} {
		var data obj
		if err := decode([]byte(sample), &data); err != nil {
			t.Fatal(err)
		}
		c := defaults().Config
		if opt {
			c.Extra = fields
		}
		for _, k := range fields {
			data[k] = 1
		}
		data["response_format"] = obj{"type": "json_object"}
		x, p := prepareChat(httptest.NewRequest("POST", "/", nil), data, false, c)
		if p != nil {
			t.Fatal(p)
		}
		n := 0
		for _, k := range fields {
			if _, ok := x.data[k]; ok {
				n++
			}
		}
		if n != len(fields) {
			t.Fatal("field handling changed")
		}
		t.Logf("configured extra fields=%t; retained %d of %d", opt, n, len(fields))
	}
}

func TestRegressionPartialSettings(t *testing.T) {
	g := localAccounts(t)
	dir := filepath.Join(g.dir, "raccoon")
	tmp := filepath.Join(g.dir, "raccoon-temporarily-unavailable")
	if err := os.Rename(dir, tmp); err != nil {
		t.Fatal(err)
	}
	err := g.settings(obj{"proxy_slots": []Slot{{ID: "demo", URL: "http://127.0.0.1:9888", Enabled: true}}})
	if e := os.Rename(tmp, dir); e != nil {
		t.Fatal(e)
	}
	if err == nil {
		t.Fatal("expected simulated storage error")
	}
	t.Logf("settings error=%v, in-memory slots=%d, account slot=%q, storageError=%v", err, len(g.cfg.Slots), g.accounts["one"].Slot, g.accounts["one"].storageError)
	next, e := newGateway(g.dir)
	if e != nil {
		t.Fatal(e)
	}
	t.Logf("restart: account slot=%q storageError=%v", next.accounts["one"].Slot, next.accounts["one"].storageError)
	if len(g.cfg.Slots) != 0 || g.accounts["one"].Slot != "" || next.accounts["one"].Slot != "" || len(next.cfg.Slots) != 0 {
		t.Error("unexpected state")
	}
}

func TestEarlyHeartbeatAndError(t *testing.T) {
	gate := make(chan struct{})
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		case <-time.After(5 * time.Second):
			t.Error("no early heartbeat")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: error\ndata: {\"code\":200114}\n\n")
	})
	g.cfg.Config.Heartbeat = 1
	srv := httptest.NewServer(g)
	defer srv.Close()
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(strings.Replace(sample, "{", `{"stream":true,`, 1)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer gateway")
	resp, err := srv.Client().Do(req)
	close(gate)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	body := string(b)
	if err != nil || resp.StatusCode != 200 || !strings.HasPrefix(body, ": keep-alive\n\n") || !strings.Contains(body, "200114") || !strings.HasSuffix(body, "data: [DONE]\n\n") {
		t.Fatalf("bad SSE %d: %s %v", resp.StatusCode, b, err)
	}
}

func TestRegressionNoteCache(t *testing.T) {
	var catalogs atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != catalogPath {
			t.Error("unexpected external request")
			return
		}
		catalogs.Add(1)
		models(w)
	})
	check(t, request(g, "/v1/models", nil), 200)
	check(t, request(g, "/v1/models", nil), 200)
	n := catalogs.Load()
	check(t, request(g, "/admin/accounts/note", obj{"uid": "one", "note": "test"}), 200)
	check(t, request(g, "/v1/models", nil), 200)
	t.Logf("two model listings: %d catalog call; after note update and relist: %d total", n, catalogs.Load())
	if n != 1 || catalogs.Load() != 1 {
		t.Fatal("unexpected cache state")
	}
}

func TestAdminAuthLimitAndTrustBoundary(t *testing.T) {
	t.Setenv("RACCOON_TRUSTED_PROXIES", "127.0.0.1/32,10.0.0.0/8")
	g := localAccounts(t)
	send := func(remote, xff, path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer invalid")
		if path == "/admin/login" {
			r = httptest.NewRequest("POST", path, strings.NewReader("{\"password\":\"invalid\"}"))
			r.Header.Set("Content-Type", "application/json")
		}
		r.RemoteAddr = remote
		r.Header.Set("X-Forwarded-For", xff)
		w := httptest.NewRecorder()
		g.ServeHTTP(w, r)
		return w
	}
	for i := 0; i < 8; i++ {
		check(t, send("127.0.0.1:5000", "192.0.2.1, 198.51.100.8, 10.0.0.1", []string{"/admin/login", "/admin/state"}[i%2]), 401)
	}
	w := send("198.51.100.8:4444", "192.0.2.2", "/admin/state")
	check(t, w, 429)
	if w.Header().Get("Retry-After") == "" {
		t.Fatal("missing retry-after")
	}
	check(t, send("127.0.0.1:5000", "198.51.100.8", "/admin/login"), 429)
	check(t, send("127.0.0.1:5000", "198.51.100.9", "/admin/state"), 401)
}

func TestConcurrentImageReservation(t *testing.T) {
	started, finish := make(chan struct{}), make(chan struct{})
	var posts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if posts.Add(1) == 1 {
			close(started)
			select {
			case <-finish:
			case <-r.Context().Done():
				return
			case <-time.After(4 * time.Second):
				t.Error("timed out")
			}
		}
		fmt.Fprint(w, "{\"data\":[{\"url\":\"example\"}]}")
	})
	g.cfg.Config.ImageCost = 4
	a := g.accounts["one"]
	a.Reserve = 5
	a.Balance = obj{"available_points": 10}
	done := make(chan int, 1)
	go func() { done <- request(g, "/v1/images/generations", obj{"prompt": "first"}).Code }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("first image not submitted")
	}
	w := request(g, "/v1/images/generations", obj{"prompt": "second"})
	close(finish)
	if <-done != 200 || w.Code != 402 || posts.Load() != 1 || number(a.Balance["available_points"]) != 6 || a.imagePending != 0 {
		t.Fatal("reservation not enforced")
	}
	for _, bad := range []any{nil, -1, "not a number", true} {
		check(t, request(g, "/admin/accounts/reserve-credits", obj{"uid": "one", "reserve_credits": bad}), 400)
	}
}

func TestFeihuStopInFlightAndBudget(t *testing.T) {
	g := localAccounts(t)
	started := make(chan struct{})
	var calls atomic.Int32
	reviewClient(g, func(r *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-r.Context().Done():
			return nil, r.Context().Err()
		case <-time.After(3 * time.Second):
			t.Error("HTTP operation was not cancelled")
			return nil, io.EOF
		}
	})
	args := obj{"user": "demo", "pass": "test"}
	done := make(chan int, 1)
	go func() { done <- request(g, "/admin/feihu/test", args).Code }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("request did not start")
	}
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": true}), 200)
	if <-done != 503 || g.active != 0 || g.limits[""].Today != 1 {
		t.Fatal("in-flight request not stopped or counted")
	}
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": false, "global_daily_limit": 1}), 200)
	check(t, request(g, "/admin/feihu/test", args), 429)
	if calls.Load() != 1 {
		t.Fatal("budget bypass")
	}
}

func TestReplenishRoundSafety(t *testing.T) {
	for _, scenario := range []string{"eof", "malformed", "rejected", "cancel"} {
		t.Run(scenario, func(t *testing.T) {
			g := localAccounts(t)
			rs := g.feihuState()
			rs.cfg.User, rs.cfg.Pass, rs.cfg.AutoReplenish, rs.cfg.MaxAttempts = "demo", "private", true, 10
			started := make(chan struct{})
			rs.browserRunner = func(ctx context.Context, _ string, run func(browserDriver) error) error {
				if until, ok := ctx.Deadline(); !ok || time.Until(until) < 59*time.Minute || time.Until(until) > time.Hour {
					t.Error("missing deadline")
				}
				if scenario == "cancel" {
					close(started)
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(3 * time.Second):
						t.Error("browser still active")
						return errors.New("timeout")
					}
				}
				return run(fakeBrowserDriver{})
			}
			var orders atomic.Int32
			fc := reviewClient(g, func(r *http.Request) (*http.Response, error) {
				switch r.URL.Path {
				case "/login":
					return reviewResponse("{\"code\":200,\"data\":{\"token\":\"t\"}}")
				case "/getPhone":
					orders.Add(1)
					switch scenario {
					case "eof":
						return nil, io.ErrUnexpectedEOF
					case "malformed":
						return reviewResponse("{\"code\":200,\"data\":{}}")
					default:
						return reviewResponse("{\"code\":400,\"msg\":\"private\"}")
					}
				}
				t.Errorf("unexpected request %q", r.URL.Path)
				return nil, io.EOF
			})
			fc.bases = []string{"https://first.invalid", "https://second.invalid"}
			if e := g.startReplenish("test", false); e != nil {
				t.Fatal(e)
			}
			if scenario == "cancel" {
				select {
				case <-started:
				case <-time.After(3 * time.Second):
					t.Fatal("not started")
				}
				check(t, request(g, "/admin/settings", obj{"outbound_stopped": true}), 200)
			} else if scenario == "eof" || scenario == "malformed" {
				deadline := time.Now().Add(2 * time.Second)
				for orders.Load() == 0 && time.Now().Before(deadline) {
					time.Sleep(5 * time.Millisecond)
				}
				g.stopReplenish()
			}
			end := time.Now().Add(4 * time.Second)
			for {
				rs.mu.Lock()
				st, auto := rs.status, rs.cfg.AutoReplenish
				rs.mu.Unlock()
				if !st.Running {
					if st.Phase != "failed" || strings.Contains(st.LastError, "private") {
						t.Fatal("incorrect or sensitive failure details")
					}
					switch scenario {
					case "cancel":
						if orders.Load() != 0 {
							t.Fatal("purchase after cancellation")
						}
					case "rejected":
						if orders.Load() != 10 {
							t.Fatal("round order cap", orders.Load())
						}
					default:
						if orders.Load() != 1 || !auto {
							t.Fatal("order retry must preserve auto replenish", orders.Load())
						}
					}
					break
				}
				if time.Now().After(end) {
					t.Fatal("round did not stop")
				}
				time.Sleep(5 * time.Millisecond)
			}
		})
	}
}

func TestLateRefreshCannotInvalidateNewLogin(t *testing.T) {
	for _, status := range []int{200, 401} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			started, finish := make(chan struct{}), make(chan struct{})
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/web/desktop/v1/login/points/grant" {
					fmt.Fprint(w, `{"code":0,"data":{"granted":false}}`)
					return
				}
				if r.URL.Path != "/api/web/auth/v1/refresh" {
					t.Error("unexpected request")
					return
				}
				close(started)
				select {
				case <-finish:
				case <-r.Context().Done():
					return
				case <-time.After(3 * time.Second):
					t.Error("refresh stuck")
					return
				}
				w.WriteHeader(status)
				if status == 401 {
					fmt.Fprint(w, "{\"code\":200003}")
				} else {
					fmt.Fprint(w, "{\"data\":{\"access_token\":\"stale\"}}")
				}
			})
			a := g.accounts["one"]
			done := make(chan *problem, 1)
			go func() { done <- g.token(context.Background(), a, "up-token") }()
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				t.Fatal("no refresh")
			}
			_, e := g.saveLogin(context.Background(), route{}, obj{"uid": "one", "access_token": "replacement", "refresh_token": "new"})
			close(finish)
			p := <-done
			if e != nil || p == nil || a.Hold != "" || a.Access != "replacement" || a.Refresh != "new" {
				t.Fatalf("stale refresh changed account, login=%v issue=%v hold=%s", e, p, a.Hold)
			}
		})
	}
}

func TestControlReserveMigration(t *testing.T) {
	g := localAccounts(t)
	if g.config().ControlReserve != 4 {
		t.Fatal("unexpected default control slots")
	}
	if err := atomicSave(filepath.Join(g.dir, "settings.json"), obj{"raccoon": obj{"global_max_concurrent": 7}}); err != nil {
		t.Fatal(err)
	}
	legacy, err := newGateway(g.dir)
	if err != nil || legacy.config().ControlReserve != 0 || legacy.config().GlobalConcurrent != 7 {
		t.Fatal("legacy concurrency settings changed", err)
	}
	for _, bad := range []any{-1, 1001, nil, 1.5, true, "7"} {
		if legacy.settings(obj{"control_reserve": bad}) == nil {
			t.Error("invalid control slot setting", bad)
		}
	}
}

func TestImageUncertainCostNeedsReconciliation(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/balance") {
			fmt.Fprint(w, "{\"data\":{\"available_points\":12}}")
			return
		}
		fmt.Fprint(w, "{\"data\":[{\"url\":\"  \"}]}")
	})
	g.cfg.Config.ImageCost = 4
	a := g.accounts["one"]
	a.Balance = obj{"available_points": 10}
	check(t, request(g, "/v1/images/generations", obj{"prompt": "test"}), 502)
	if a.Hold != "credits" || a.imagePending != 0 {
		t.Fatal("uncertain image charge ignored")
	}
	check(t, request(g, "/v1/images/generations", obj{"prompt": "test"}), 402)
	check(t, request(g, "/admin/credits/refresh", obj{"uid": "one"}), 200)
	if a.Hold != "" || number(a.Balance["available_points"]) != 12 {
		t.Fatal("balance not reconciled")
	}
}

func TestFeihuConfigFailurePreservesSession(t *testing.T) {
	t.Setenv("FEIHU_SMS_BASE", "https://env.invalid")
	g := localAccounts(t)
	rs := g.feihuState()
	check(t, request(g, "/admin/feihu/settings", obj{"user": "demo", "pass": "dummy", "min_accounts": 4, "bases": []string{"https://env.invalid"}}), 200)
	var saved feihuConfig
	data, err := os.ReadFile(rs.path(g))
	if err != nil || decode(data, &saved) != nil || saved.Bases[0] == "https://env.invalid" || rs.fc.bases[0] != "https://env.invalid" {
		t.Fatal("environment override was persisted or lost")
	}
	original := rs.fc
	if err := os.Rename(rs.path(g), rs.path(g)+".bak"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(rs.path(g), 0700); err != nil {
		t.Fatal(err)
	}
	check(t, request(g, "/admin/feihu/settings", obj{"min_accounts": 8}), 400)
	if rs.cfg.MinAccounts != 4 || rs.fc != original {
		t.Fatal("in-memory configuration changed after write failure")
	}
	if err := os.Remove(rs.path(g)); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FEIHU_SMS_BASE", "bad")
	next, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	public := object(next.feihuPublicState()["feihu"])
	if public["enabled"] != false || public["config_error"] != true || next.startReplenish("test", false) == nil {
		t.Fatal("invalid environment override must disable the integration")
	}
}

func TestDisabledModelsSurviveRestartAndBlockRouting(t *testing.T) {
	var posts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		posts.Add(1)
		fmt.Fprint(w, complete)
	})
	check(t, request(g, "/admin/accounts/disabled-models", obj{"uid": "one", "disabled_models": []string{"sn-ok"}}), 200)
	next, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	next.key = "gateway"
	check(t, request(next, "/v1/chat/completions", sample), 403)
	if posts.Load() != 0 {
		t.Fatal("disabled model submitted upstream")
	}
}
