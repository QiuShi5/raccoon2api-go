package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDailyClaimStateMachineAndHeaders(t *testing.T) {
	var prepareCalls, claimCalls atomic.Int32
	var nextCode atomic.Int32
	nextCode.Store(0)
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/auth/v1/refresh") || strings.HasSuffix(r.URL.Path, "/auth/v1/iam/refresh"):
			fmt.Fprint(w, `{"code":0,"data":{"access_token":"up-token","refresh_token":"rotating"}}`)
		case strings.HasSuffix(r.URL.Path, "/daily-claim/prepare"):
			prepareCalls.Add(1)
			if r.Header.Get("X-Client-Platform") != "web" || r.Header.Get("X-Client-Version") != "" || r.Header.Get("X-Client-Name") != "" || r.Header.Get("X-Raccoon-Language") != "zh" || !strings.Contains(r.UserAgent(), "Electron/41.0.1") || r.Header.Get("Origin") != desktopShellOrigin {
				t.Errorf("bad prepare headers: %v", r.Header)
			}
			fmt.Fprint(w, `{"code":0,"data":{"claim_token":"fresh-token-2","points":88,"business_date_timestamp":`+fmt.Sprint(time.Now().UnixMilli())+`}}`)
		case strings.HasSuffix(r.URL.Path, "/daily-claim"):
			claimCalls.Add(1)
			if r.Header.Get("X-Client-Platform") != "web" || r.Header.Get("X-Client-Version") != "" || r.Header.Get("X-Client-Name") != "" || r.Header.Get("X-Client-Device-ID") != "" || r.Header.Get("X-Raccoon-Language") != "zh" || !strings.Contains(r.UserAgent(), "Electron/41.0.1") || r.Header.Get("Origin") != desktopShellOrigin || r.Header.Get("Referer") != desktopShellRefer {
				t.Errorf("bad claim headers: %v", r.Header)
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["claim_token"] == "" || body["captcha_param"] == "" {
				t.Errorf("missing claim params: %v", body)
			}
			switch code := int(nextCode.Load()); code {
			case 0:
				fmt.Fprint(w, `{"code":0,"data":{"status":"claimed","granted_points":100,"available_points":500}}`)
			case -1:
				// Unconfirmed status with code 0 must not be treated as success.
				fmt.Fprint(w, `{"code":0,"data":{"status":"processing"}}`)
			default:
				fmt.Fprintf(w, `{"code":%d,"message":"claim business failure"}`, code)
			}
		case strings.HasSuffix(r.URL.Path, "/balance"):
			fmt.Fprint(w, `{"code":0,"data":{"available_points":500,"daily_points":100}}`)
		case strings.HasSuffix(r.URL.Path, "/setting_info"):
			fmt.Fprint(w, `{"code":0,"data":{"daily_point_claim":{"enabled":true,"status":"claimed"}}}`)
		default:
			http.NotFound(w, r)
		}
	})
	a := g.accounts["one"]
	ctx := context.Background()

	// 1. Success
	nextCode.Store(0)
	res := g.executeClaimAttempt(ctx, a, "tok-1", "captcha-1")
	if res["ok"] != true || str(res["status"]) != "claimed" || number(res["granted_points"]) != 100 {
		t.Fatalf("claim success = %v", res)
	}
	if !strings.Contains(a.UA, "Electron/41.0.1") {
		t.Fatalf("account UA not official Electron UA: %q", a.UA)
	}

	cases := []struct {
		code       int
		wantAction string
		clearToken bool
	}{
		{1000201, "retry_captcha", false},
		{1000202, "captcha_unavailable", false},
		{1000203, "reprepare", true},
		{1000207, "reprepare", true},
		{1000205, "confirming", false},
		{1000206, "biz_failed", false},
	}
	for _, tc := range cases {
		nextCode.Store(int32(tc.code))
		beforePrep := prepareCalls.Load()
		res = g.executeClaimAttempt(ctx, a, "tok-1", "captcha-x")
		if res["ok"] == true || str(res["action"]) != tc.wantAction || str(res["kind"]) != tc.wantAction || (res["clear_token"] == true) != tc.clearToken || (res["keep_token"] == true) != !tc.clearToken {
			t.Fatalf("code %d -> %v, want action %s clearToken=%v", tc.code, res, tc.wantAction, tc.clearToken)
		}
		if tc.code == 1000203 || tc.code == 1000207 {
			if str(res["claim_token"]) != "fresh-token-2" || res["reprepared"] != true || prepareCalls.Load() != beforePrep+1 {
				t.Fatalf("expired token %d must auto-reprepare and return new claim_token: %v", tc.code, res)
			}
		} else if prepareCalls.Load() != beforePrep {
			t.Fatalf("code %d must not clear token / call prepare", tc.code)
		}
	}

	// 1000204 -> treated as already claimed and refreshes state.
	nextCode.Store(1000204)
	res = g.executeClaimAttempt(ctx, a, "tok-1", "captcha-x")
	if res["ok"] != true || str(res["status"]) != "claimed" || res["clear_token"] != true {
		t.Fatalf("1000204 = %v", res)
	}

	// code 0 but status != "claimed" must map to confirming (1000205), never success.
	nextCode.Store(-1)
	res = g.executeClaimAttempt(ctx, a, "tok-1", "captcha-x")
	if res["ok"] == true || int(number(res["code"])) != 1000205 {
		t.Fatalf("unconfirmed 200 = %v", res)
	}
}

func TestClaimPageTicketOriginAndDailyStatus(t *testing.T) {
	today := time.Now().In(beijing).Format(time.DateOnly)
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/bills"):
			fmt.Fprint(w, `{"code":0,"data":{"items":[]}}`)
		case strings.HasSuffix(r.URL.Path, "/setting_info"):
			fmt.Fprintf(w, `{"code":0,"data":{"daily_point_claim":{"enabled":true,"status":"claimable","business_date":%q}}}`, today)
		case strings.HasSuffix(r.URL.Path, "/daily-claim/prepare"):
			fmt.Fprint(w, `{"code":0,"data":{"claim_token":"tok-from-prepare","points":50,"business_date":"`+today+`"}}`)
		case strings.HasSuffix(r.URL.Path, "/daily-claim"):
			fmt.Fprint(w, `{"code":0,"data":{"status":"claimed","granted_points":50,"available_points":150}}`)
		case strings.HasSuffix(r.URL.Path, "/balance"):
			fmt.Fprint(w, `{"code":0,"data":{"available_points":150,"daily_points":50}}`)
		default:
			http.NotFound(w, r)
		}
	})

	// claim-ticket requires admin header.
	r := httptest.NewRequest("POST", "/admin/accounts/claim-ticket", strings.NewReader(`{"uid":"one"}`))
	r.Header.Set("Authorization", "Bearer admin")
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("missing X-Raccoon-Admin must be 403, got %d", w.Code)
	}

	issued := adminClaimRequest(g, http.MethodPost, "/admin/accounts/claim-ticket", obj{"uid": "one"}, "")
	if issued.Code != 200 {
		t.Fatalf("issue failed: %d %s", issued.Code, issued.Body)
	}
	var tkt obj
	if err := decode(issued.Body.Bytes(), &tkt); err != nil {
		t.Fatal(err)
	}
	pageTicket := str(tkt["page_ticket"])
	pageURL := str(tkt["page_url"])
	if pageTicket == "" || pageURL != "/daily-claim?t="+pageTicket || strings.HasPrefix(pageURL, "http") || str(tkt["claim_url"]) != g.origin+"/work/home#rc_ticket="+str(tkt["ticket"]) {
		t.Fatalf("unexpected ticket links: %v", tkt)
	}

	// Serve the HTML page with Aliyun SceneId and strict CSP.
	htmlReq := httptest.NewRequest("GET", "/daily-claim?t="+pageTicket, nil)
	htmlW := httptest.NewRecorder()
	g.ServeHTTP(htmlW, htmlReq)
	if htmlW.Code != 200 || !strings.Contains(htmlW.Body.String(), "'1pkmy0x3'") || !strings.Contains(htmlW.Header().Get("Content-Security-Policy"), "connect-src 'self'") {
		t.Fatalf("bad claim page response: %d", htmlW.Code)
	}

	postJSON := func(path, origin string, body obj) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", path, strings.NewReader(string(encode(body))))
		req.Header.Set("Content-Type", "application/json")
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		rw := httptest.NewRecorder()
		g.ServeHTTP(rw, req)
		return rw
	}
	hostOrigin := "http://" + htmlReq.Host
	for _, path := range []string{"/daily-claim/start", "/daily-claim/submit"} {
		if w := postJSON(path, g.origin, obj{"ticket": pageTicket}); w.Code != 403 {
			t.Fatalf("upstream origin accepted for %s: %d", path, w.Code)
		}
	}

	// CSRF: bad or missing Origin rejected before touching upstream.
	if w := postJSON("/daily-claim/start", "https://evil.example", obj{"ticket": pageTicket}); w.Code != 403 {
		t.Fatalf("evil origin status = %d", w.Code)
	}
	if w := postJSON("/daily-claim/start", "", obj{"ticket": pageTicket}); w.Code != 403 {
		t.Fatalf("empty origin status = %d", w.Code)
	}

	// Start -> manual_required with claim_token.
	start := postJSON("/daily-claim/start", hostOrigin, obj{"ticket": pageTicket})
	if start.Code != 200 || !strings.Contains(start.Body.String(), `"status":"manual_required"`) || !strings.Contains(start.Body.String(), "tok-from-prepare") {
		t.Fatalf("start = %d %s", start.Code, start.Body)
	}

	// Submit -> claimed and account Claim updated.
	sub := postJSON("/daily-claim/submit", hostOrigin, obj{"ticket": pageTicket, "claim_token": "tok-from-prepare", "captcha_param": "param-xyz"})
	if sub.Code != 200 || !strings.Contains(sub.Body.String(), `"status":"claimed"`) {
		t.Fatalf("submit = %d %s", sub.Code, sub.Body)
	}
	if g.accounts["one"].Claim != "claimed" {
		t.Fatalf("account claim status not updated: %q", g.accounts["one"].Claim)
	}
	if w := postJSON("/daily-claim/start", hostOrigin, obj{"ticket": pageTicket}); w.Code != 404 {
		t.Fatalf("completed page ticket replay status = %d", w.Code)
	}

	// Invalid ticket -> 404.
	if w := postJSON("/daily-claim/submit", hostOrigin, obj{"ticket": "bad", "claim_token": "x", "captcha_param": "y"}); w.Code != 404 {
		t.Fatalf("bad ticket submit status = %d", w.Code)
	}
}

func TestDailyStatusReturnsManualRequiredWithClaimToken(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/bills"):
			fmt.Fprint(w, `{"data":{"items":[]}}`)
		case strings.HasSuffix(r.URL.Path, "/setting_info"):
			fmt.Fprintf(w, `{"code":0,"data":{"daily_point_claim":{"enabled":true,"status":"claimable","business_date":%q}}}`, time.Now().In(beijing).Format(time.DateOnly))
		case strings.HasSuffix(r.URL.Path, "/daily-claim/prepare"):
			fmt.Fprint(w, `{"code":0,"data":{"claim_token":"real-tok","points":120}}`)
		default:
			http.NotFound(w, r)
		}
	})
	st, m, p := g.dailyStatus(context.Background(), g.accounts["one"])
	if p != nil || st != "manual_required" || str(m["claim_token"]) != "real-tok" || number(m["points"]) != 120 {
		t.Fatalf("dailyStatus = %s %v %v", st, m, p)
	}
}

func TestBindDeviceOfficialV14Headers(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/devices_current_bind") {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("X-Client-Version") != "1.4.0" || r.Header.Get("X-Client-Version") == "v1.4.0" {
			t.Errorf("client version must be 1.4.0 without v prefix, got %q", r.Header.Get("X-Client-Version"))
		}
		if r.Header.Get("X-Client-Name") != "" {
			t.Errorf("official devices_current_bind does not send X-Client-Name, got %q", r.Header.Get("X-Client-Name"))
		}
		if r.Header.Get("X-Client-Platform") != desktopPlatform() || r.Header.Get("X-Client-Device-ID") == "" || r.Header.Get("X-Request-Id") == "" {
			t.Errorf("missing official bind headers: %v", r.Header)
		}
		var body obj
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["client_version"] != "1.4.0" || body["client_platform"] != desktopPlatform() || body["application"] != "desktop" {
			t.Errorf("bad bind payload: %v", body)
		}
		fmt.Fprint(w, `{"code":0,"data":{"device_id":"srv-dev-1"}}`)
	})
	res, err := g.bindDevice(context.Background(), "one")
	if err != nil {
		t.Fatal(err)
	}
	a := g.accounts["one"]
	if !res["ok"].(bool) || a.DeviceID == "" || a.DeviceState != "bound" {
		t.Fatalf("bind result = %v deviceID=%q state=%q", res, a.DeviceID, a.DeviceState)
	}
}

type claimPageMockDriver struct {
	t     *testing.T
	g     *gateway
	a     *account
	codes []int
	idx   int
	calls atomic.Int32
}

func (m *claimPageMockDriver) sendWithCaptcha(ctx context.Context, sendFn func(string) error, onPhase func(string)) error {
	return sendFn("mock")
}

func (m *claimPageMockDriver) runClaimPage(ctx context.Context, pageURL string, timeout time.Duration, onPhase func(string)) (obj, error) {
	m.t.Helper()
	if !strings.Contains(pageURL, "/daily-claim?t=") {
		m.t.Errorf("unexpected claim page URL %q", pageURL)
	}
	for _, code := range m.codes {
		res := m.g.executeClaimAttempt(ctx, m.a, "tok", fmt.Sprintf("cap-%d", code))
		if res["ok"] == true && str(res["status"]) == "claimed" {
			return obj{"status": "claimed", "message": "领取成功"}, nil
		}
		if action := str(res["action"]); action == "reprepare" {
			m.codes = append([]int{0}, m.codes[m.idx+1:]...)
		}
	}
	return obj{"status": "manual_required"}, nil
}

func TestBrowserClaimPageRunsStateMachine(t *testing.T) {
	var submitted atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/daily-claim"):
			n := submitted.Add(1)
			if n == 1 {
				fmt.Fprint(w, `{"code":1000201,"message":"captcha invalid"}`)
			} else {
				fmt.Fprint(w, `{"code":0,"data":{"status":"claimed","granted_points":60,"available_points":160}}`)
			}
		case strings.HasSuffix(r.URL.Path, "/balance"):
			fmt.Fprint(w, `{"code":0,"data":{"available_points":160}}`)
		case strings.HasSuffix(r.URL.Path, "/setting_info"):
			fmt.Fprint(w, `{"code":0,"data":{"daily_point_claim":{"enabled":true,"status":"claimed"}}}`)
		default:
			http.NotFound(w, r)
		}
	})
	rs := g.feihuState()
	driver := &claimPageMockDriver{t: t, g: g, a: g.accounts["one"], codes: []int{1000201, 0}}
	rs.browserRunner = func(ctx context.Context, proxyURL string, run func(browserDriver) error) error {
		return run(driver)
	}
	out, err := g.claimAutoAdmin(context.Background(), "one")
	if err != nil || str(out["status"]) != "claimed" {
		t.Fatalf("claimAutoAdmin = %v, %v", out, err)
	}
	if g.accounts["one"].Claim != "claimed" {
		t.Fatal("browser claim did not mark account claimed")
	}
}

func TestRandomElectronUAFormatUniquenessAndUpgrade(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 500; i++ {
		ua := randomElectronUA()
		if seen[ua] {
			t.Fatalf("duplicate random UA generated: %s", ua)
		}
		seen[ua] = true
		if !strings.HasPrefix(ua, "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) RaccoonWork/1.4.0 Chrome/146.0.") ||
			!strings.HasSuffix(ua, " Electron/41.0.1 Safari/537.36") {
			t.Fatalf("unexpected UA format: %s", ua)
		}
		if len(ua) > 256 || strings.IndexFunc(ua, func(r rune) bool { return r < 32 || r > 126 }) >= 0 {
			t.Fatalf("UA violates store constraints: %q", ua)
		}
	}

	// Legacy raccoon2api-go UA is upgraded on save; custom UA is preserved.
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected upstream call: %s", r.URL.Path)
	})
	g.mu.Lock()
	a := g.accounts["one"]
	d := a.Account
	d.UA = "raccoon2api-go/1.0 (Windows; instance/abcdef0123456789)"
	if err := g.saveLocked(a, d); err != nil {
		g.mu.Unlock()
		t.Fatal(err)
	}
	if !strings.Contains(a.UA, "Electron/41.0.1") {
		g.mu.Unlock()
		t.Fatalf("legacy gateway UA was not upgraded: %s", a.UA)
	}
	d = a.Account
	d.UA = "custom-agent/2.0"
	if err := g.saveLocked(a, d); err != nil {
		g.mu.Unlock()
		t.Fatal(err)
	}
	g.mu.Unlock()
	if a.UA != "custom-agent/2.0" {
		t.Fatalf("custom UA must not be replaced: %s", a.UA)
	}
}

func TestAutoClaimAndAutoCheckinDefaultOff(t *testing.T) {
	def := defaults().Config
	if def.AutoClaim || def.CheckinAuto || def.CheckinAutoBrowser || def.AutoDraw || def.ActivityAutoDrawAll {
		t.Fatalf("all automatic claim/checkin/draw switches must default to false: %+v", def)
	}

	// Legacy settings.json with only credits_auto_claim=true must NOT enable background daily check-in.
	legacyDir := t.TempDir()
	legacySettings := obj{"raccoon": obj{"credits_auto_claim": true}}
	if err := atomicSave(legacyDir+"/settings.json", legacySettings); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WB_RACCOON_ORIGIN", "https://xiaohuanxiong.com")
	loaded, err := newGateway(legacyDir)
	if err != nil {
		t.Fatal(err)
	}
	if !loaded.config().AutoClaim {
		t.Fatal("explicit credits_auto_claim=true should still load for balance refresh")
	}
	if loaded.config().CheckinAuto || loaded.config().CheckinAutoBrowser {
		t.Fatal("legacy credits_auto_claim=true must not implicitly enable auto check-in")
	}
	// Even if a checkin job is queued, CheckinAuto=false blocks background execution.
	now := time.Now()
	if loaded.checkinDueLocked("any", now) && loaded.maintenanceDueLocked(maintenance{&account{Account: Account{UID: "any"}}, "checkin"}, now) {
		t.Fatal("checkin should not be due when CheckinAuto is false")
	}
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected upstream call while auto checkin disabled: %s", r.URL.Path)
	})
	g.cfg.Config.AutoClaim = true
	g.cfg.Config.CheckinAuto = false
	if g.maintenanceDueLocked(maintenance{g.accounts["one"], "checkin"}, time.Now()) {
		t.Fatal("maintenanceDueLocked allowed checkin while CheckinAuto=false")
	}
	if !g.maintenanceDueLocked(maintenance{g.accounts["one"], "credits"}, time.Now()) {
		t.Fatal("credits balance refresh should still follow credits_auto_claim")
	}
	sch := g.maintenanceSchedule()
	tasks := object(sch["tasks"])
	if object(tasks["checkin"])["enabled"] == true {
		t.Fatal("maintenanceSchedule reported checkin task enabled by default")
	}
}

type claimFallbackDriver struct {
	out obj
	err error
}

func (d *claimFallbackDriver) sendWithCaptcha(ctx context.Context, sendFn func(string) error, onPhase func(string)) error {
	return d.err
}

func (d *claimFallbackDriver) runClaimPage(ctx context.Context, pageURL string, timeout time.Duration, onPhase func(string)) (obj, error) {
	return d.out, d.err
}

func TestManualCheckinTriesDirectClaimAndFallsBack(t *testing.T) {
	today := time.Now().In(beijing).Format(time.DateOnly)
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/bills"):
			fmt.Fprint(w, `{"code":0,"data":{"items":[]}}`)
		case strings.HasSuffix(r.URL.Path, "/setting_info"):
			fmt.Fprintf(w, `{"code":0,"data":{"daily_point_claim":{"enabled":true,"status":"claimable","business_date":%q}}}`, today)
		case strings.HasSuffix(r.URL.Path, "/daily-claim/prepare"):
			fmt.Fprint(w, `{"code":0,"data":{"claim_token":"direct-tok","points":100}}`)
		case strings.HasSuffix(r.URL.Path, "/balance"):
			fmt.Fprint(w, `{"code":0,"data":{"available_points":200}}`)
		default:
			http.NotFound(w, r)
		}
	})
	rs := g.feihuState()

	// Case 1: browser frictionless claim succeeds -> status claimed, Claim field updated.
	rs.browserRunner = func(ctx context.Context, proxyURL string, run func(browserDriver) error) error {
		return run(&claimFallbackDriver{out: obj{"status": "claimed", "message": "领取成功"}})
	}
	out, prob := g.checkin(context.Background(), g.accounts["one"])
	if prob != nil || str(out["status"]) != "claimed" {
		t.Fatalf("expected direct claim success, got out=%v prob=%v", out, prob)
	}
	if g.accounts["one"].Claim != "claimed" {
		t.Fatalf("account Claim not updated: %q", g.accounts["one"].Claim)
	}

	// Case 2: browser cannot complete (timeout / headless failure) -> manual_required for the slider button.
	rs.browserRunner = func(ctx context.Context, proxyURL string, run func(browserDriver) error) error {
		return run(&claimFallbackDriver{err: errors.New("未找到 Chrome / Chromium / Edge 浏览器")})
	}
	out2, prob2 := g.checkin(context.Background(), g.accounts["one"])
	if prob2 != nil || str(out2["status"]) != "manual_required" {
		t.Fatalf("expected manual_required fallback, got out=%v prob=%v", out2, prob2)
	}
	if g.accounts["one"].Claim != "manual_required" {
		t.Fatalf("account Claim should be manual_required for fallback button, got %q", g.accounts["one"].Claim)
	}
}
