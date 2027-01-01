package gateway

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"
)

func sessionRequest(g *gateway, path, body string, cookie *http.Cookie) *httptest.ResponseRecorder {
	method := http.MethodGet
	if body != "" {
		method = http.MethodPost
	}
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if cookie != nil {
		req.AddCookie(cookie)
	}
	rec := httptest.NewRecorder()
	g.ServeHTTP(rec, req)
	return rec
}

func TestAuditSessionReloadUsesEffectivePassword(t *testing.T) {
	g := localAccounts(t)
	login := sessionRequest(g, "/admin/login", `{"password":"admin"}`, nil)
	check(t, login, 200)
	cookie := login.Result().Cookies()[0]
	for _, password := range []string{"rotated", "admin", "", "admin"} {
		g.password = password
		g.loadAdminSessions()
		want := 401
		if password == "admin" {
			want = 200
		}
		check(t, sessionRequest(g, "/admin/state", "", cookie), want)
	}
	if err := os.Remove(g.adminSessionsPath()); err != nil {
		t.Fatal(err)
	}
	g.loadAdminSessions()
	check(t, sessionRequest(g, "/admin/state", "", cookie), 401)
}

func TestAuditAdminSessionRestartModes(t *testing.T) {
	t.Run("environment password", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv("RACCOON_API_KEY", "env-api")
		t.Setenv("RACCOON_ADMIN_PASSWORD", "env-password")
		first, err := newGateway(dir)
		if err != nil {
			t.Fatal(err)
		}
		login := sessionRequest(first, "/admin/login", `{"password":"env-password"}`, nil)
		check(t, login, 200)
		cookie := login.Result().Cookies()[0]

		second, err := newGateway(dir)
		if err != nil {
			t.Fatal(err)
		}
		applyGatewayCredentials(second, "env-api", "env-password")
		check(t, sessionRequest(second, "/admin/state", "", cookie), 200)
	})

	t.Run("command line password overrides environment", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv("RACCOON_API_KEY", "env-api")
		t.Setenv("RACCOON_ADMIN_PASSWORD", "env-password")
		first, err := newGateway(dir)
		if err != nil {
			t.Fatal(err)
		}
		login := sessionRequest(first, "/admin/login", `{"password":"env-password"}`, nil)
		check(t, login, 200)
		cookie := login.Result().Cookies()[0]

		second, err := newGateway(dir)
		if err != nil {
			t.Fatal(err)
		}
		applyGatewayCredentials(second, "env-api", "cli-password")
		check(t, sessionRequest(second, "/admin/state", "", cookie), 401)
		check(t, sessionRequest(second, "/admin/login", `{"password":"cli-password"}`, nil), 200)
	})

	t.Run("pure --local keyfile", func(t *testing.T) {
		dir := t.TempDir()
		keys, err := openLocal(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv("RACCOON_API_KEY", "")
		t.Setenv("RACCOON_ADMIN_PASSWORD", "")
		first, err := newGateway(dir)
		if err != nil {
			t.Fatal(err)
		}
		applyGatewayCredentials(first, keys.API, keys.Admin)
		login := sessionRequest(first, "/admin/login", fmt.Sprintf(`{"password":%q}`, keys.Admin), nil)
		check(t, login, 200)
		cookie := login.Result().Cookies()[0]

		second, err := newGateway(dir)
		if err != nil {
			t.Fatal(err)
		}
		applyGatewayCredentials(second, keys.API, keys.Admin)
		check(t, sessionRequest(second, "/admin/state", "", cookie), 200)
	})
}

func TestAuditLoginRotationAndLogoutWrites(t *testing.T) {
	g := localAccounts(t)
	for _, cookie := range []*http.Cookie{nil, {Name: "raccoon_admin", Value: "unknown"}} {
		check(t, sessionRequest(g, "/admin/logout", `{}`, cookie), 200)
		if _, err := os.Stat(g.adminSessionsPath()); !os.IsNotExist(err) {
			t.Fatal("unknown session caused a disk write", err)
		}
	}
	login := sessionRequest(g, "/admin/login", `{"password":"admin"}`, nil)
	check(t, login, 200)
	old := login.Result().Cookies()[0]
	check(t, sessionRequest(g, "/admin/login", `{"password":"wrong"}`, old), 401)
	check(t, sessionRequest(g, "/admin/state", "", old), 200)
	check(t, sessionRequest(g, "/admin/login", `{"password":"admin"}`, old), 200)
	check(t, sessionRequest(g, "/admin/state", "", old), 401)
}

func TestAuditSessionRenewalAndLimit(t *testing.T) {
	g := localAccounts(t)
	cookie := &http.Cookie{Name: "raccoon_admin", Value: "sliding"}
	g.sessions[digest(cookie.Value)] = time.Now().Add(time.Hour)
	rec := sessionRequest(g, "https://example.org/admin/state", "", cookie)
	check(t, rec, 200)
	cookies := rec.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Value != cookie.Value || cookies[0].MaxAge != 30*86400 || !cookies[0].Secure || !cookies[0].HttpOnly || cookies[0].Path != "/admin" || cookies[0].SameSite != http.SameSiteStrictMode {
		t.Fatalf("invalid renewed cookie: %v", cookies)
	}
	g.loadAdminSessions()
	if time.Until(g.sessions[digest(cookie.Value)]) < 29*24*time.Hour {
		t.Fatal("renewal not persisted")
	}
	if len(sessionRequest(g, "/admin/state", "", cookie).Result().Cookies()) != 0 {
		t.Fatal("fresh cookie renewed again")
	}
	for index := 1; index <= 63; index++ {
		g.sessions[fmt.Sprint(index)] = time.Now().Add(time.Duration(index) * time.Hour)
	}
	check(t, sessionRequest(g, "/admin/login", `{"password":"admin"}`, nil), 200)
	if len(g.sessions) != 64 || !g.sessions["1"].IsZero() || g.sessions["2"].IsZero() {
		t.Fatal("oldest session not evicted")
	}
	g.loadAdminSessions()
	if len(g.sessions) != 64 || !g.sessions["1"].IsZero() {
		t.Fatal("session limit not persisted")
	}
}

func TestAuditConcurrentSessionPersistence(t *testing.T) {
	g := localAccounts(t)
	var workers sync.WaitGroup
	for index := 0; index < 12; index++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if rec := sessionRequest(g, "/admin/login", `{"password":"admin"}`, nil); rec.Code != 200 {
				t.Errorf("login: %d", rec.Code)
			}
		}()
	}
	workers.Wait()
	clear(g.sessions)
	g.loadAdminSessions()
	if len(g.sessions) != 12 {
		t.Fatalf("lost concurrent session writes: %d", len(g.sessions))
	}
}

func TestAuditProxyAndClaimContentType(t *testing.T) {
	g := localAccounts(t)
	t.Setenv("RACCOON_TRUSTED_PROXIES", "10.0.0.0/8, ::1/128")
	req := httptest.NewRequest("GET", "/admin/state", nil)
	req.Header.Set("X-Forwarded-Proto", "https")
	req.Header.Set("X-Forwarded-For", "198.51.100.4, 10.0.0.2")
	if requestIsHTTPS(req) || adminIP(req) != "192.0.2.1" {
		t.Fatal("untrusted forwarding headers honored")
	}
	for _, remote := range []string{"[::1]:4000", "[::ffff:10.0.0.1]:1234"} {
		req.RemoteAddr = remote
		if !requestIsHTTPS(req) || adminIP(req) != "198.51.100.4" {
			t.Errorf("trusted proxy %s ignored", remote)
		}
	}
	for _, path := range []string{"/daily-claim/start", "/daily-claim/submit"} {
		for _, content := range []string{"", "text/plain", "application/jsonp", "application/json; charset=utf-8"} {
			req := httptest.NewRequest("POST", path, strings.NewReader(`{}`))
			req.Header.Set("Content-Type", content)
			rec := httptest.NewRecorder()
			g.ServeHTTP(rec, req)
			if strings.Contains(content, "charset") {
				check(t, rec, 400)
			} else if !strings.Contains(check(t, rec, 403), `"csrf"`) {
				t.Error("missing CSRF error", path, content)
			}
		}
	}
}

func TestAuditInferenceGateIsolation(t *testing.T) {
	g := localAccounts(t)
	for len(g.handlers) < cap(g.handlers) {
		g.handlers <- struct{}{}
	}
	check(t, request(g, "/health", nil), 200)
	check(t, request(g, "/admin/settings", nil), 200)
	body := check(t, request(g, "/v1/messages", sample), 503)
	if !strings.Contains(body, `"type":"error"`) || !strings.Contains(body, `"type":"api_error"`) {
		t.Fatalf("not an Anthropic busy error: %s", body)
	}
}

func TestAuditUsageRedactionPreservesJournal(t *testing.T) {
	g := localAccounts(t)
	secret := obj{"refreshToken": "nested-secret", "safe": "preserved"}
	row := obj{"access_token": "top-secret", "details": []any{[]obj{secret}}}
	g.usageRows = []obj{row}
	body := check(t, request(g, "/admin/usage", nil), 200)
	if strings.Contains(body, "secret") || !strings.Contains(body, "preserved") {
		t.Fatalf("incorrect redaction: %s", body)
	}
	if row["access_token"] != "top-secret" || secret["refreshToken"] != "nested-secret" {
		t.Fatal("redaction mutated live usage data")
	}
}

func TestAuditPartialAdminResultsRedacted(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/balance") {
			fmt.Fprint(w, `{"data":{"available_points":5,"password":"secret","nested":[{"accessToken":"secret"}]}}`)
			return
		}
		w.WriteHeader(429)
		fmt.Fprint(w, `{"error":{"message":"rate limited"}}`)
	})
	body := check(t, request(g, "/admin/accounts/credits", obj{"uid": "one"}), 429)
	if strings.Contains(body, "secret") || !strings.Contains(body, "available_points") {
		t.Fatalf("incorrect partial result: %s", body)
	}
	if g.accounts["one"].Balance["password"] != "secret" {
		t.Fatal("redaction mutated live balance")
	}
}

func TestAuditRedactionDetachesCheckinAndCatalog(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case strings.HasSuffix(req.URL.Path, "/bills"):
			fmt.Fprintf(w, `{"data":{"items":[{"biz_type":"daily_grant","created_at":"%s","points":3}]}}`, time.Now().In(beijing).Format(time.DateOnly))
		case strings.HasSuffix(req.URL.Path, "/balance"):
			fmt.Fprint(w, `{"data":{"available_points":3,"earliest_expiry":{"accessToken":"secret"}}}`)
		case req.URL.Path == catalogPath:
			fmt.Fprint(w, `{"data":{"models":[{"model_name":"demo","params":{"password":"secret"}}]}}`)
		default:
			t.Errorf("unexpected request: %s", req.URL.Path)
		}
	})
	for _, rec := range []*httptest.ResponseRecorder{
		request(g, "/admin/accounts/checkin", obj{"uid": "one"}),
		request(g, "/admin/state", nil),
		request(g, "/admin/models", nil),
		request(g, "/admin/models/refresh", obj{}),
	} {
		if strings.Contains(check(t, rec, 200), `"secret"`) {
			t.Error("secret in admin response")
		}
	}
	account := g.accounts["one"]
	if object(account.Balance["earliest_expiry"])["accessToken"] != "secret" || object(account.models["demo"]["params"])["password"] != "secret" {
		t.Error("redaction modified a cached value")
	}
}

func TestAuditOpaqueLoginCannotReplaceReviewHold(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, req *http.Request) {
		if !strings.HasSuffix(req.URL.Path, "/user_info") {
			t.Errorf("unexpected request: %s", req.URL.Path)
		}
		fmt.Fprint(w, `{"data":{"id":"one"}}`)
	})
	account := g.accounts["one"]
	account.Hold = "review"
	route, err := g.loginRoute(&login{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = g.saveLogin(context.Background(), route, obj{"access_token": "opaque"})
	issue, ok := err.(*problem)
	if !ok || issue.Status != 403 || issue.Code != "review_required" || !issue.Local || account.Access != "up-token" || account.Hold != "review" {
		t.Fatalf("review hold bypassed: %v", err)
	}
}

func TestAuditModelTargetDisable(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, req *http.Request) { models(w) })
	check(t, request(g, "/admin/settings", obj{"model_aliases": obj{"shortcut": "sn-ok"}}), 200)
	check(t, request(g, "/admin/models/toggle", obj{"id": "sn-ok", "enabled": false}), 200)
	result := decoded(t, request(g, "/admin/models/toggle", obj{"id": "shortcut", "enabled": true}))
	if result["disabled_by_target"] != true || result["disabled_via"] != "sn-ok" || result["enabled"] != false {
		t.Errorf("alias toggle misreports effective status: %v", result)
	}
	for _, enabled := range []bool{false, true} {
		if enabled {
			check(t, request(g, "/admin/models/toggle", obj{"id": "sn-ok", "enabled": true}), 200)
		}
		found := false
		for _, item := range list(decoded(t, request(g, "/admin/models", nil))["data"]) {
			model := object(item)
			if model["id"] == "shortcut" {
				found = true
				if model["disabled"] != !enabled || (model["disabled_by_target"] == true) != !enabled || !enabled && model["disabled_via"] != "sn-ok" {
					t.Errorf("wrong alias status: %v", model)
				}
			} else if model["disabled_by_target"] == true {
				t.Errorf("non-alias marked as disabled by target: %v", model)
			}
		}
		if !found {
			t.Fatal("alias missing")
		}
	}
}

func TestAuditModelToggleDuringCatalogLoad(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	g := setup(t, func(w http.ResponseWriter, req *http.Request) {
		close(started)
		<-release
		models(w)
	})
	check(t, request(g, "/admin/settings", obj{"model_aliases": obj{"shortcut": "sn-ok"}, "disabled_models": []string{"sn-ok"}}), 200)
	response := make(chan *httptest.ResponseRecorder, 1)
	go func() { response <- request(g, "/admin/models", nil) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("catalog request did not start")
	}
	toggle := request(g, "/admin/models/toggle", obj{"id": "sn-ok", "enabled": true})
	close(release)
	check(t, toggle, 200)
	for _, item := range list(decoded(t, <-response)["data"]) {
		model := object(item)
		if model["id"] == "shortcut" && model["disabled"] != (model["disabled_by_target"] == true) {
			t.Fatalf("alias status from inconsistent snapshots: %v", model)
		}
	}
}

func TestAuditDelayedStopDoesNotCancelResumedJob(t *testing.T) {
	g := localAccounts(t)
	changed := make(chan struct{})
	g.capacityChanged = changed
	replenish := g.feihuState()
	replenish.mu.Lock()
	finished := make(chan error, 1)
	go func() { finished <- g.settings(obj{"outbound_stopped": true}) }()
	select {
	case <-changed:
	case <-time.After(3 * time.Second):
		replenish.mu.Unlock()
		t.Fatal("stop did not commit")
	}
	err := g.settings(obj{"outbound_stopped": false})
	job, cancel := context.WithCancel(context.Background())
	defer cancel()
	replenish.cancel = cancel
	replenish.mu.Unlock()
	if stopErr := <-finished; stopErr != nil || err != nil || job.Err() != nil {
		t.Fatalf("stop=%v, resume=%v, new job=%v", stopErr, err, job.Err())
	}
}

func TestAuditOutboundEventDoesNotBlockSettingsLock(t *testing.T) {
	g := localAccounts(t)
	changed := make(chan struct{})
	g.capacityChanged = changed
	g.auditMu.Lock()
	finished := make(chan error, 1)
	go func() { finished <- g.settings(obj{"outbound_stopped": true}) }()
	select {
	case <-changed:
	case <-time.After(2 * time.Second):
		t.Error("settings commit blocked by audit lock")
	}
	g.auditMu.Unlock()
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if len(g.risks) != 1 || g.risks[0]["event"] != "outbound" || g.risks[0]["stopped"] != true {
		t.Fatalf("outbound event not recorded: %v", g.risks)
	}
}

func TestAuditAccountCapacityAndSlotChange(t *testing.T) {
	for _, action := range []string{"enable", "set-all", "clear-cooldown"} {
		t.Run(action, func(t *testing.T) {
			g := localAccounts(t)
			account := g.accounts["one"]
			account.Disabled = action != "clear-cooldown"
			if account.Disabled {
				g.cfg.Slots = []Slot{{ID: "new", Enabled: true}}
			} else {
				account.Until = time.Now().Add(time.Hour).Unix()
			}
			account.models = map[string]obj{"stale": {}}
			version := account.version
			changed := make(chan struct{})
			g.capacityChanged = changed
			if err := g.change(action, account, obj{"enabled": true}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-changed:
			default:
				t.Error("capacity waiters not notified")
			}
			if action != "clear-cooldown" && (account.Slot != "new" || account.version != version+1 || account.models != nil) {
				t.Error("new proxy route retained stale catalog or version")
			}
		})
	}
}

func TestAuditRunDrainsSchedulers(t *testing.T) {
	for _, bindFailure := range []bool{false, true} {
		g := localAccounts(t)
		g.cfg.Config.Enabled = false
		stopped, stop := context.WithCancel(context.Background())
		defer stop()
		g.feihuState().cancel = stop
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		addr := "127.0.0.1:0"
		if bindFailure {
			addr = "invalid:listen:address"
		} else {
			cancel()
		}
		err := Run(ctx, addr, g)
		if (err != nil) != bindFailure || stopped.Err() == nil {
			t.Errorf("Run returned without draining: bind failure=%v, err=%v, stopped=%v", bindFailure, err, stopped.Err())
		}
	}
}

func TestAuditHealthcheckCLI(t *testing.T) {
	if port := os.Getenv("RACCOON_TEST_HEALTH_PORT"); port != "" {
		os.Args = []string{"gateway", "-healthcheck", "-port", port}
		flag.CommandLine = flag.NewFlagSet("gateway", flag.ExitOnError)
		Main()
		return
	}
	for _, status := range []int{200, 503, 302} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.Method != "GET" || req.URL.Path != "/health" {
				t.Errorf("unexpected probe: %s %s", req.Method, req.URL.Path)
			}
			w.Header().Set("Location", "/redirect")
			w.WriteHeader(status)
		}))
		_, port, err := net.SplitHostPort(server.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestAuditHealthcheckCLI$")
		cmd.Env = append(os.Environ(), "RACCOON_TEST_HEALTH_PORT="+port, "RACCOON_API_KEY=", "RACCOON_ADMIN_PASSWORD=")
		output, err := cmd.CombinedOutput()
		server.Close()
		want := 1
		if status == 200 {
			want = 0
		}
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != want {
			t.Errorf("probe %d: want exit %d, got %v: %s", status, want, err, output)
		}
	}
}
