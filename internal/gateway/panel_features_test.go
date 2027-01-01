package gateway

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestAdminSessionPersistsAcrossRestartAndHTTPSFlag(t *testing.T) {
	t.Setenv("RACCOON_PUBLIC_ORIGIN", "https://public.example.com")
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream call") })

	// Plain HTTP login must not set Secure even when RACCOON_PUBLIC_ORIGIN is https.
	reqHTTP := httptest.NewRequest("POST", "/admin/login", strings.NewReader(`{"password":"admin"}`))
	reqHTTP.Header.Set("Content-Type", "application/json")
	wHTTP := httptest.NewRecorder()
	g.ServeHTTP(wHTTP, reqHTTP)
	check(t, wHTTP, 200)
	cookies := wHTTP.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("expected 1 cookie, got %d", len(cookies))
	}
	cookie := cookies[0]
	if cookie.Secure {
		t.Fatal("plain HTTP login should not set Secure cookie")
	}
	if !cookie.HttpOnly || cookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("unexpected cookie attributes: %+v", cookie)
	}
	if cookie.MaxAge < 29*86400 {
		t.Fatalf("expected 30d persistent cookie, got MaxAge=%d", cookie.MaxAge)
	}

	// Reverse-proxied HTTPS login sets Secure.
	t.Setenv("RACCOON_TRUSTED_PROXIES", "192.0.2.0/24")
	reqHTTPS := httptest.NewRequest("POST", "/admin/login", strings.NewReader(`{"password":"admin"}`))
	reqHTTPS.Header.Set("Content-Type", "application/json")
	reqHTTPS.Header.Set("X-Forwarded-Proto", "https")
	wHTTPS := httptest.NewRecorder()
	g.ServeHTTP(wHTTPS, reqHTTPS)
	check(t, wHTTPS, 200)
	if !wHTTPS.Result().Cookies()[0].Secure {
		t.Fatal("HTTPS login should set Secure cookie")
	}

	// Restart gateway with same password: saved session cookie remains valid.
	t.Setenv("RACCOON_ADMIN_PASSWORD", "admin")
	next, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	reqState := httptest.NewRequest("GET", "/admin/state", nil)
	reqState.AddCookie(cookie)
	wState := httptest.NewRecorder()
	next.ServeHTTP(wState, reqState)
	check(t, wState, 200)

	// Restart gateway with a changed password: old sessions are invalidated.
	t.Setenv("RACCOON_ADMIN_PASSWORD", "new-admin-pass")
	rotated, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	wDenied := httptest.NewRecorder()
	rotated.ServeHTTP(wDenied, reqState)
	check(t, wDenied, 401)

	// Logout removes the persisted session.
	reqLogout := httptest.NewRequest("POST", "/admin/logout", strings.NewReader(`{}`))
	reqLogout.Header.Set("Content-Type", "application/json")
	reqLogout.AddCookie(cookie)
	wLogout := httptest.NewRecorder()
	next.ServeHTTP(wLogout, reqLogout)
	check(t, wLogout, 200)

	t.Setenv("RACCOON_ADMIN_PASSWORD", "admin")
	afterLogout, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	wAfter := httptest.NewRecorder()
	afterLogout.ServeHTTP(wAfter, reqState)
	check(t, wAfter, 401)
}

func TestLogMaxEntriesAndClearLogs(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream call") })
	if g.config().LogMaxEntries != 5000 {
		t.Fatalf("expected default log_max_entries=5000, got %d", g.config().LogMaxEntries)
	}
	check(t, request(g, "/admin/settings", obj{"raccoon": obj{"log_max_entries": 50}}), 400)
	check(t, request(g, "/admin/settings", obj{"raccoon": obj{"log_max_entries": 120}}), 200)

	for i := 0; i < 260; i++ {
		g.record(obj{
			"ts":              time.Now().Unix(),
			"request_id":      fmt.Sprintf("req-%d", i),
			"kind":            "chat",
			"account":         "one",
			"requested_model": "sn-ok",
			"upstream_model":  "sn-ok",
			"alias_type":      "direct",
			"status":          200,
			"http_status":     200,
			"upstream_posts":  1,
			"usage": obj{
				"prompt_tokens":     100,
				"completion_tokens": 20,
				"total_tokens":      120,
				"prompt_tokens_details": obj{
					"cached_tokens": 50,
				},
			},
		})
		g.audit(obj{"event": "error", "account": "one", "status": 502, "code": fmt.Sprintf("err-%d", i)})
	}

	u := decoded(t, request(g, "/admin/usage?limit=500", nil))
	if len(list(u["rows"])) != 120 {
		t.Fatalf("expected 120 usage rows, got %d", len(list(u["rows"])))
	}
	sum := object(u["summary"])
	if int(number(sum["cached_tokens"])) != 120*50 || int(number(sum["input_tokens"])) != 120*100 || int(number(sum["output_tokens"])) != 120*20 {
		t.Fatalf("unexpected usage summary: %+v", sum)
	}

	r := decoded(t, request(g, "/admin/risks?limit=500", nil))
	if len(list(r["rows"])) != 120 {
		t.Fatalf("expected 120 risk rows, got %d", len(list(r["rows"])))
	}

	// Reload from disk verifies compaction kept bounded rows.
	next, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(next.usageRows) != 120 {
		t.Fatalf("reloaded usage rows = %d, want 120", len(next.usageRows))
	}
	if len(next.risks) != 120 {
		t.Fatalf("reloaded risk rows = %d, want 120", len(next.risks))
	}

	// Verify /admin/state exposes api_key and usage_summary.
	st := decoded(t, request(g, "/admin/state", nil))
	if str(st["api_key"]) != "gateway" {
		t.Fatalf("expected api_key in /admin/state, got %q", str(st["api_key"]))
	}
	if int(number(object(st["usage_summary"])["cached_tokens"])) != 120*50 {
		t.Fatalf("unexpected state usage_summary: %+v", st["usage_summary"])
	}

	// Clear usage, audit, and feihu logs.
	rs := g.feihuState()
	rs.mu.Lock()
	rs.appendLogLocked(replenishLogEntry{OK: true, Reason: "test log"})
	rs.mu.Unlock()

	check(t, request(g, "/admin/usage/clear", obj{}), 200)
	check(t, request(g, "/admin/audit/clear", obj{}), 200)
	check(t, request(g, "/admin/feihu/logs/clear", obj{}), 200)

	if len(list(decoded(t, request(g, "/admin/usage", nil))["rows"])) != 0 {
		t.Fatal("usage logs not cleared")
	}
	if len(list(decoded(t, request(g, "/admin/risks", nil))["rows"])) != 0 {
		t.Fatal("audit logs not cleared")
	}
	if len(list(object(decoded(t, request(g, "/admin/feihu", nil))["status"])["logs"])) != 0 {
		t.Fatal("feihu logs not cleared")
	}
	if _, err := os.Stat(filepath.Join(g.dir, "usage.jsonl")); !os.IsNotExist(err) {
		t.Fatalf("usage.jsonl should be removed, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(g.dir, "audit.jsonl")); !os.IsNotExist(err) {
		t.Fatalf("audit.jsonl should be removed, err=%v", err)
	}
}

func TestGlobalModelToggle(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		fmt.Fprint(w, complete)
	})

	// Disable sn-ok globally.
	res := decoded(t, request(g, "/admin/models/toggle", obj{"id": "sn-ok", "enabled": false}))
	if res["enabled"] != false {
		t.Fatalf("unexpected toggle response: %+v", res)
	}

	// Client /v1/models hides sn-ok; /v1/models/sn-ok returns 404; chat returns 403.
	clientModels := decoded(t, request(g, "/v1/models", nil))
	for _, raw := range list(clientModels["data"]) {
		if str(object(raw)["id"]) == "sn-ok" {
			t.Fatal("disabled model still exposed on /v1/models")
		}
	}
	check(t, request(g, "/v1/models/sn-ok", nil), 404)
	chatBlocked := check(t, request(g, "/v1/chat/completions", sample), 403)
	if !strings.Contains(chatBlocked, "model_disabled") {
		t.Fatalf("expected model_disabled, got %s", chatBlocked)
	}

	// Admin /admin/models still returns sn-ok with disabled=true.
	adminModels := decoded(t, request(g, "/admin/models", nil))
	foundDisabled := false
	for _, raw := range list(adminModels["data"]) {
		m := object(raw)
		if str(m["id"]) == "sn-ok" && m["disabled"] == true {
			foundDisabled = true
		}
	}
	if !foundDisabled {
		t.Fatalf("expected sn-ok with disabled=true in /admin/models, got %+v", adminModels["data"])
	}

	// Persists across restart.
	restarted, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	if !isModelDisabled(restarted.config().DisabledModels, "sn-ok") {
		t.Fatal("disabled model did not persist")
	}

	// Re-enable sn-ok.
	check(t, request(g, "/admin/models/toggle", obj{"id": "sn-ok", "enabled": true}), 200)
	check(t, request(g, "/v1/models/sn-ok", nil), 200)
	check(t, request(g, "/v1/chat/completions", sample), 200)
}

func TestFeihuReplenishIntervalThrottlesAutoRun(t *testing.T) {
	for _, k := range []string{"FEIHU_SMS_BASE", "FEIHU_API_USER", "FEIHU_API_PASS", "FEIHU_SMS_PROJECT_ID"} {
		t.Setenv(k, "")
	}
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	})
	check(t, request(g, "/admin/feihu/settings", obj{
		"enabled":                    true,
		"auto_replenish":             true,
		"user":                       "u",
		"pass":                       "p",
		"min_accounts":               5,
		"replenish_interval_minutes": 15,
		"proxy_slot":                 "-",
	}), 200)
	fh := decoded(t, request(g, "/admin/feihu", nil))
	if int(number(object(fh["feihu"])["replenish_interval_minutes"])) != 15 {
		t.Fatalf("expected replenish_interval_minutes=15, got %+v", fh["feihu"])
	}

	rs := g.feihuState()
	started := make(chan struct{}, 1)
	rs.browserRunner = func(ctx context.Context, proxyURL string, run func(browserDriver) error) error {
		select {
		case started <- struct{}{}:
		default:
		}
		return context.Canceled
	}

	// Recently succeeded within 15 minutes -> checkAutoReplenish must NOT trigger.
	rs.mu.Lock()
	rs.status.LastResult = "ok"
	rs.status.LastRunAt = time.Now().Unix()
	rs.status.NextAutoAt = time.Now().Add(15 * time.Minute).Unix()
	rs.mu.Unlock()
	g.checkAutoReplenish()
	rs.mu.Lock()
	running := rs.status.Running
	rs.mu.Unlock()
	if running {
		t.Fatal("auto replenish triggered before replenish_interval_minutes elapsed")
	}

	// Verify feihuPublicState reports next_auto_at while cooling down.
	pub := decoded(t, request(g, "/admin/feihu", nil))
	if int64(number(object(pub["status"])["next_auto_at"])) <= time.Now().Unix() {
		t.Fatalf("expected future next_auto_at, got %+v", pub["status"])
	}
}

func TestMaintenanceScheduleConfigAndAPI(t *testing.T) {
	for _, k := range []string{"RACCOON_CREDITS_INTERVAL", "RACCOON_KEEPALIVE_INTERVAL", "RACCOON_CHECKIN_INTERVAL", "RACCOON_CHECKIN_RETRY_MINUTES", "RACCOON_CHECKIN_MAX_ATTEMPTS"} {
		t.Setenv(k, "")
	}
	var catalogCalls int
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			catalogCalls++
			models(w)
			return
		}
		http.NotFound(w, r)
	})

	initial := decoded(t, request(g, "/admin/jobs", nil))
	sch := object(initial["schedule"])
	if int(number(sch["credits_interval_seconds"])) != 3600 ||
		int(number(sch["models_ttl_seconds"])) != 600 ||
		int(number(sch["models_refresh_interval_seconds"])) != 0 ||
		int(number(sch["keepalive_interval_seconds"])) != 300 ||
		int(number(sch["checkin_interval_seconds"])) != 60 ||
		int(number(sch["checkin_retry_minutes"])) != 30 ||
		int(number(sch["checkin_max_attempts"])) != 5 {
		t.Fatalf("unexpected default schedule: %+v", sch)
	}

	// Out-of-range schedule settings must be rejected.
	for _, bad := range []obj{
		{"credits_interval_seconds": 10},
		{"models_refresh_interval_seconds": 30},
		{"keepalive_interval_seconds": 5},
		{"checkin_interval_seconds": 5},
		{"checkin_retry_minutes": 2000},
		{"checkin_max_attempts": 25},
	} {
		check(t, request(g, "/admin/settings", obj{"raccoon": bad}), 400)
	}

	// Save custom maintenance schedule settings.
	check(t, request(g, "/admin/settings", obj{"raccoon": obj{
		"credits_auto_claim":              true,
		"credits_interval_seconds":        1800,
		"models_ttl_seconds":              1800,
		"models_refresh_interval_seconds": 900,
		"keepalive_interval_seconds":      600,
		"refresh_skew_seconds":            240,
		"checkin_interval_seconds":        120,
		"checkin_retry_minutes":           15,
		"checkin_max_attempts":            8,
	}}), 200)

	updated := decoded(t, request(g, "/admin/jobs", nil))
	sch = object(updated["schedule"])
	if sch["credits_auto_claim"] != true ||
		int(number(sch["credits_interval_seconds"])) != 1800 ||
		int(number(sch["models_ttl_seconds"])) != 1800 ||
		int(number(sch["models_refresh_interval_seconds"])) != 900 ||
		int(number(sch["keepalive_interval_seconds"])) != 600 ||
		int(number(sch["refresh_skew_seconds"])) != 240 ||
		int(number(sch["checkin_interval_seconds"])) != 120 ||
		int(number(sch["checkin_retry_minutes"])) != 15 ||
		int(number(sch["checkin_max_attempts"])) != 8 {
		t.Fatalf("unexpected updated schedule: %+v", sch)
	}

	// Checkin policy honors persisted config values.
	g.mu.Lock()
	gap, maxTries := g.checkinPolicyLocked()
	g.mu.Unlock()
	if gap != 15*time.Minute || maxTries != 8 {
		t.Fatalf("unexpected checkin policy: gap=%v maxTries=%d", gap, maxTries)
	}

	// Background models refresh runs when models_refresh_interval_seconds > 0.
	g.maintain(context.Background(), maintenance{account: g.accounts["one"], name: "models"})
	if catalogCalls != 1 {
		t.Fatalf("expected 1 background catalog refresh, got %d", catalogCalls)
	}

	// Schedule persists across gateway restart.
	restarted, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	if restarted.config().CreditsInterval != 1800 ||
		restarted.config().ModelsRefreshInterval != 900 ||
		restarted.config().KeepaliveInterval != 600 ||
		restarted.config().CheckinInterval != 120 ||
		restarted.config().CheckinRetryMinutes != 15 ||
		restarted.config().CheckinMaxAttempts != 8 {
		t.Fatalf("maintenance schedule did not persist: %+v", restarted.config())
	}
}

func TestBillBeijingDateAndGranted(t *testing.T) {
	cases := []struct {
		raw  string
		want string
	}{
		{"2026-12-31T00:00:21+08:00", "2026-12-31"},
		{"2026-12-30T16:00:21Z", "2026-12-31"}, // UTC 16:00:21 == Beijing next day 00:00:21
		{"2026-12-30T20:41:08+08:00", "2026-12-30"},
		{"2026-12-31", "2026-12-31"},
		{"1798646421", "2026-12-31"},    // 2026-12-31 00:00:21 +08:00
		{"1798646421000", "2026-12-31"}, // milliseconds
	}
	for _, tc := range cases {
		if got := billBeijingDate(tc.raw); got != tc.want {
			t.Fatalf("billBeijingDate(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}
	items := []any{
		obj{"biz_type": "daily_grant", "points": 300, "created_at": "2026-12-30T16:00:21Z"},
	}
	if !granted(items, "2026-12-31") {
		t.Fatal("UTC daily_grant crossing midnight into Beijing today should count as granted")
	}
}
