package gateway

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func decoded(t *testing.T, w *httptest.ResponseRecorder) obj {
	t.Helper()
	b := check(t, w, 200)
	var m obj
	if decode([]byte(b), &m) != nil {
		t.Fatal("expected JSON object")
	}
	return m
}
func localAccounts(t *testing.T) *gateway {
	return setup(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected network request") })
}
func TestLocalStartup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "local")
	keys, err := openLocal(dir)
	if err != nil || keys.Admin == "" || keys.Admin == keys.API {
		t.Fatal("invalid initial local keys", err)
	}
	if next, err := openLocal(dir); err != nil || next != keys {
		t.Fatal("local keys changed on restart", err)
	}
	path := filepath.Join(dir, "local-keys.json")
	if err := os.WriteFile(path, []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := openLocal(dir); err == nil {
		t.Fatal("replaced damaged key file")
	}
	if runtime.GOOS == "windows" {
		g := localAccounts(t)
		for _, id := range []string{"ONE", "nul", "CON", "COM1.test"} {
			check(t, request(g, "/admin/accounts/import", obj{"uid": id, "access_token": "second"}), 400)
		}
	}
}
func TestIAMImportAndRefresh(t *testing.T) {
	var confirms atomic.Int32
	var rotated string
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/web/auth/v1/iam/confirm":
			if r.Header.Get("X-Org-Code") != "test-org" || r.Method != "POST" {
				t.Error("wrong IAM headers or method")
			}
			if confirms.Add(1) == 1 {
				fmt.Fprint(w, `{"code":"0"}`)
				return
			}
			fmt.Fprint(w, `{"code":0}`)
		case "/api/web/auth/v1/refresh":
			fmt.Fprintf(w, `{"code":0,"data":{"access_token":%q}}`, rotated)
		default:
			t.Error("unknown URL")
		}
	})
	makeToken := func(s string) string {
		return "h." + base64.RawURLEncoding.EncodeToString(encode(obj{"iss": strings.TrimPrefix(g.origin, "http://") + "/iam", "exp": time.Now().Unix() + 86400, "sub": s})) + ".t"
	}
	first := makeToken("first")
	rotated = makeToken("second")
	check(t, request(g, "/admin/accounts/import?mode=update", obj{"uid": "one", "access_token": first, "office_identity": "test-org"}), 200)
	a := g.accounts["one"]
	if g.token(context.Background(), a, "") == nil {
		t.Fatal("accepted invalid confirmation")
	}
	for _, failed := range []string{"", "", first, ""} {
		if p := g.token(context.Background(), a, failed); p != nil {
			t.Fatal(p)
		}
	}
	if confirms.Load() != 3 || a.Access != rotated {
		t.Fatal("incorrect confirmation count or refresh")
	}
}
func TestManualCallback(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"code":0,"data":{"uid":"demo","access_token":"test"}}`)
	})
	g.callbackPort = 8877
	t.Setenv("RACCOON_PUBLIC_ORIGIN", "https://public.example")
	x := decoded(t, request(g, "/admin/accounts/oauth/start", obj{}))
	id := str(x["session_id"])
	if len(id) != 64 || x["redirect"] != "http://127.0.0.1:8877/auth/callback" {
		t.Fatal("incorrect redirect")
	}
	path := "/admin/accounts/oauth/callback"
	m := obj{"session_id": id, "callback_url": "http://other.example/auth/callback?code=x&state=" + id}
	check(t, request(g, path, m), 400)
	m["callback_url"] = str(x["redirect"]) + "?code=x&state=" + id
	check(t, request(g, path, m), 200)
	check(t, request(g, path, m), 400)
	check(t, request(g, "/admin/accounts/oauth/cancel", m), 200)
	check(t, request(g, "/admin/accounts/oauth/poll", m), 400)
}
func TestBackupRoundTrip(t *testing.T) {
	g := localAccounts(t)
	slot := Slot{ID: "one", Name: "network", URL: "http://user:private-proxy@localhost:1080", Enabled: true}
	if e := g.settings(obj{"proxy_slots": []Slot{slot}}); e != nil {
		t.Fatal(e)
	}
	input := obj{"uid": "second", "nickname": "二号", "access_token": "a-secret", "refresh_token": "r-secret", "expires_at": "1950000000000", "office_identity": "private-org", "phone": "private-phone", "note": "memo", "user_agent": "raccoon-tests/2", "weight": 3, "group": "dev", "max_concurrent": 7, "reserve_credits": 42, "disabled_models": []string{"model-a"}, "tasks_disabled": true, "disabled": true}
	data := obj{"accounts": []obj{input}}
	res := decoded(t, request(g, "/admin/accounts/import?preview=1&mode=skip", data))
	if len(g.all()) != 1 || str(res["added"]) != "1" || str(res["imported"]) != "0" {
		t.Fatal("preview wrote credentials")
	}
	check(t, request(g, "/admin/accounts/import", data), 200)
	for _, path := range []string{"/admin/state", "/admin/accounts", "/admin/usage"} {
		out := check(t, request(g, path, nil), 200)
		for _, secret := range []string{"a-secret", "r-secret", "private-org", "private-phone", "private-proxy"} {
			if strings.Contains(out, secret) {
				t.Fatalf("secret in %s", path)
			}
		}
	}
	one := request(g, "/admin/accounts/export", obj{"uid": "second"})
	json := decoded(t, one)
	if json["access_token"] != "a-secret" || json["refresh_token"] != "r-secret" || json["proxy_slot"] != "one" || !strings.Contains(one.Header().Get("Content-Disposition"), "attachment") || !strings.Contains(one.Header().Get("Cache-Control"), "no-store") {
		t.Fatal("invalid export")
	}
	if strings.Contains(one.Body.String(), "up-token") || strings.Contains(one.Body.String(), "private-proxy") {
		t.Fatal("overscoped export")
	}
	both := decoded(t, request(g, "/admin/accounts/export", obj{"all": true}))
	if len(list(both["accounts"])) != 2 {
		t.Fatal("missing accounts")
	}
	dst := localAccounts(t)
	if e := dst.settings(obj{"proxy_slots": []Slot{slot}}); e != nil {
		t.Fatal(e)
	}
	check(t, request(dst, "/admin/accounts/import", both), 200)
	next, e := newGateway(dst.dir)
	if e != nil {
		t.Fatal(e)
	}
	next.password = dst.password
	after := decoded(t, request(next, "/admin/accounts/export", obj{"uid": "second"}))
	if !bytes.Equal(encode(json), encode(after)) {
		t.Fatal("backup round trip changed fields")
	}
	if info, e := os.Stat(next.path("second")); e != nil || info.Size() < 1 {
		t.Fatal("no account file")
	}
}
func TestJetBackup(t *testing.T) {
	g := localAccounts(t)
	creds := obj{"user_id": "123456", "access_token": "jet-access", "refresh_token": "jet-refresh", "expires_at": "1950000000000", "office_identity": "org", "phone": "hidden"}
	ref := "RACCOON_ACCOUNT_AABBCCDD"
	payload := obj{"format": jetFormat, "version": 1, "exportedAt": "2026-12-20T00:00:00Z", "accounts": []obj{
		{"id": "other-user", "provider": "other", "credentialRef": "OTHER_ACCOUNT_AABBCCDD"},
		{"id": "raccoon-abcd1234", "provider": "raccoon", "nickname": "Jet A", "enabled": false, "credentialRef": ref, "createdAt": 1888888888888},
	}, "credentials": obj{ref: string(encode(creds)), "OTHER_ACCOUNT_AABBCCDD": "other-secret"}, "disabledModels": obj{"raccoon": obj{"sn-disabled": true}}}
	preview := decoded(t, request(g, "/admin/accounts/import?preview=1", payload))
	if str(preview["skipped"]) != "1" || str(preview["added"]) != "1" || len(g.all()) != 1 {
		t.Fatal("provider selection mismatch")
	}
	result := decoded(t, request(g, "/admin/accounts/import", payload))
	if len(g.all()) != 2 || strings.Contains(string(encode(result)), "jet-access") {
		t.Fatal("import leaked data")
	}
	a := g.accounts["123456"]
	if a == nil || a.Name != "Jet A" || !a.Disabled || a.Exp != 1950000000 || a.Office != "org" || len(a.Block) != 1 {
		t.Fatal("lost Jet fields")
	}
	out := decoded(t, request(g, "/admin/accounts/export", obj{"format": "codearts", "uids": []string{"123456"}}))
	if out["format"] != jetFormat || str(out["version"]) != "1" || object(out["disabledModels"]) == nil || out["exportedAt"] == nil || len(list(out["accounts"])) != 1 || len(object(out["credentials"])) != 1 {
		t.Fatal("invalid v1 backup")
	}
	entry := object(list(out["accounts"])[0])
	var c obj
	if entry["credentialRef"] != ref || entry["enabled"] != false || str(entry["expiresAt"]) != "1950000000000" || decode([]byte(str(object(out["credentials"])[ref])), &c) != nil || c["user_id"] != "123456" || c["refresh_token"] != "jet-refresh" || c["phone"] != "hidden" {
		t.Fatal("credential reference not preserved")
	}
	other := localAccounts(t)
	check(t, request(other, "/admin/accounts/import", out), 200)
	if other.accounts["123456"].Access != "jet-access" {
		t.Fatal("reimport failed")
	}
	payload["version"] = 2
	check(t, request(g, "/admin/accounts/import", payload), 400)
	payload["version"] = 1
	payload["credentials"] = obj{}
	check(t, request(g, "/admin/accounts/import", payload), 400)
}
func TestImportValidation(t *testing.T) {
	g := localAccounts(t)
	existing := obj{"uid": "one", "access_token": "updated"}
	check(t, request(g, "/admin/accounts/import?mode=skip", existing), 200)
	if g.accounts["one"].Access != "up-token" {
		t.Fatal("overwrote existing")
	}
	for _, bad := range []obj{{"uid": "one", "access_token": 123}, {"uid": "../outside", "access_token": "another"}, {"uid": "bad", "access_token": "up-token"}, {"uid": "two", "access_token": "same"}, {"uid": "bad", "access_token": "bad", "max_concurrent": -1}} {
		check(t, request(g, "/admin/accounts/import", []obj{{"uid": "two", "access_token": "two"}, bad}), 400)
		if len(g.all()) != 1 {
			t.Fatal("part of invalid batch persisted")
		}
	}
	check(t, request(g, "/admin/accounts/import?mode=update", existing), 200)
	if g.accounts["one"].Access != "updated" {
		t.Fatal("update failed")
	}
}
func TestExportPermissions(t *testing.T) {
	g := localAccounts(t)
	for _, headers := range []http.Header{{}, {"Authorization": {"Bearer gateway"}}} {
		r := httptest.NewRequest("POST", "/admin/accounts/export", strings.NewReader(`{"all":true}`))
		r.Header = headers
		w := httptest.NewRecorder()
		g.ServeHTTP(w, r)
		check(t, w, 401)
	}
	check(t, request(g, "/admin/accounts/export", nil), 404)
	for _, m := range []obj{{}, {"uids": []string{}}, {"uid": "missing"}, {"uid": "one", "all": true}, {"all": true, "format": "unknown"}} {
		check(t, request(g, "/admin/accounts/export", m), 400)
	}
}
func TestQRFlow(t *testing.T) {
	var n atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/iam/v1/auth/mp/qrcode":
			fmt.Fprint(w, `{"code":"OK","data":{"qrcode_code":"ticket","scan_path":"/login/mp","poll_interval":1}}`)
		case "/api/iam/v1/auth/mp/qrcode/login":
			if n.Add(1) == 1 {
				fmt.Fprint(w, `{"code":"OK","data":{"status":"logging"}}`)
				return
			}
			fmt.Fprint(w, `{"code":"OK","data":{"status":"success","access_token":"qr-at","refresh_token":"qr-rt"}}`)
		case "/api/web/auth/v1/user_info":
			if r.Header.Get("Authorization") != "Bearer qr-at" {
				t.Error("profile auth")
			}
			fmt.Fprint(w, `{"code":0,"data":{"id":"qr-account","name":"demo","office_identity":"org"}}`)
		case "/api/web/desktop/v1/login/points/grant":
			fmt.Fprint(w, `{"code":0,"data":{"granted":true}}`)
		default:
			if strings.HasSuffix(r.URL.Path, "/balance") {
				fmt.Fprint(w, `{"code":0,"data":{"available_points":3000}}`)
				return
			}
			t.Error("unknown path", r.URL.Path)
		}
	})
	start := decoded(t, request(g, "/admin/accounts/qr/start", obj{}))
	if !strings.Contains(str(start["scan_url"]), "/login/mp?") {
		t.Fatal("scan URL")
	}
	id := str(start["session_id"])
	m := obj{"session_id": id}
	check(t, request(g, "/admin/accounts/oauth/callback", obj{"session_id": id, "code": "bad"}), 400)
	for _, want := range []string{"logging", "complete"} {
		g.oauth[id].next = time.Time{}
		x := decoded(t, request(g, "/admin/accounts/qr/poll", m))
		if x["status"] != want || strings.Contains(string(encode(x)), "qr-at") {
			t.Fatal("poll status")
		}
	}
	check(t, request(g, "/admin/accounts/qr/poll", m), 400)
	a := g.accounts["qr-account"]
	if a == nil || a.Refresh != "qr-rt" || a.Office != "org" {
		t.Fatal("missing saved session")
	}
}
func TestInteractiveSMS(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/api/web/desktop/v1/login/points/grant" {
			fmt.Fprint(w, `{"code":0,"data":{"granted":true}}`)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/balance") {
			fmt.Fprint(w, `{"code":0,"data":{"available_points":3000}}`)
			return
		}
		b, _ := io.ReadAll(r.Body)
		var m obj
		_ = decode(b, &m)
		encrypted, e := base64.StdEncoding.DecodeString(str(m["phone"]))
		if e != nil || len(encrypted) != 27 || m["nation_code"] != "86" {
			t.Error("invalid phone wire format")
			return
		}
		block, _ := aes.NewCipher([]byte("senseraccoon2023"))
		buf := encrypted[16:]
		cipher.NewCFBDecrypter(block, encrypted[:16]).XORKeyStream(buf, buf)
		if string(buf) != "10000000000" {
			t.Error("invalid phone")
		}
		switch r.URL.Path {
		case "/api/web/auth/v1/send_sms":
			if m["captcha_param"] != "manual" {
				t.Error("verification missing")
			}
			fmt.Fprint(w, `{"code":0}`)
		case "/api/web/auth/v1/login_with_sms":
			if m["sms_code"] != "000001" {
				t.Error("wrong code")
			}
			fmt.Fprint(w, `{"code":0,"data":{"uid":"demo","access_token":"sms-at","refresh_token":"sms-rt"}}`)
		default:
			t.Error("wrong endpoint")
		}
	})
	send := obj{"phone": "10000000000"}
	check(t, request(g, "/admin/accounts/sms/send", send), 400)
	send["captcha_param"] = "manual"
	x := decoded(t, request(g, "/admin/accounts/sms/send", send))
	check(t, request(g, "/admin/accounts/sms/send", send), 400)
	m := obj{"session_id": x["session_id"], "sms_code": "000001"}
	out := decoded(t, request(g, "/admin/accounts/sms/login", m))
	if out["status"] != "complete" || g.accounts["demo"].Access != "sms-at" || calls.Load() != 4 {
		t.Fatal("login failed")
	}
	check(t, request(g, "/admin/accounts/sms/login", m), 400)
}
func TestBatchDeleteAndDeleteDisabled(t *testing.T) {
	g := localAccounts(t)
	for _, acc := range []obj{
		{"uid": "two", "access_token": "tok-2"},
		{"uid": "three", "access_token": "tok-3", "disabled": true},
		{"uid": "four", "access_token": "tok-4", "disabled": true},
		{"uid": "five", "access_token": "tok-5", "disabled": true},
		{"uid": "six", "access_token": "tok-6"},
	} {
		check(t, request(g, "/admin/accounts/import", acc), 200)
	}

	// Unknown UID in batch delete rejects before deleting anything.
	check(t, request(g, "/admin/accounts/delete", obj{"uids": []string{"two", "missing"}}), 400)
	if g.accounts["two"] == nil {
		t.Fatal("deleted account despite unknown uid in batch")
	}

	// Bind activity_uid to "three" (disabled) and mark "two" (enabled) busy.
	check(t, request(g, "/admin/settings", obj{"activity_uid": "three"}), 200)
	g.mu.Lock()
	g.accounts["two"].busy = 1
	g.mu.Unlock()

	// Single delete of busy account still returns HTTP 400.
	check(t, request(g, "/admin/accounts/delete", obj{"uid": "two"}), 400)

	// Batch delete with one busy and one deletable deletes the deletable one and reports partial result.
	res := decoded(t, request(g, "/admin/accounts/delete", obj{"uids": []string{"two", "six"}}))
	if res["ok"] != false || str(res["deleted"]) != "1" || str(res["failed"]) != "1" || len(list(res["results"])) != 2 {
		t.Fatalf("unexpected partial batch delete response: %v", res)
	}
	if g.accounts["six"] != nil || g.accounts["two"] == nil {
		t.Fatal("partial batch delete mutated wrong accounts")
	}
	if _, err := os.Stat(g.path("six")); !os.IsNotExist(err) {
		t.Fatal("deleted account file still exists")
	}

	// Clear busy flag and delete remaining selected accounts cleanly.
	g.mu.Lock()
	g.accounts["two"].busy = 0
	g.mu.Unlock()
	res = decoded(t, request(g, "/admin/accounts/delete", obj{"uids": []string{"two", "five"}}))
	if res["ok"] != true || str(res["deleted"]) != "2" || str(res["failed"]) != "0" {
		t.Fatalf("unexpected full batch delete response: %v", res)
	}
	if g.accounts["two"] != nil || g.accounts["five"] != nil {
		t.Fatal("batch delete left accounts behind")
	}

	// One-click delete disabled: "four" deleted, "three" blocked by activity_uid, "one" (enabled) untouched.
	res = decoded(t, request(g, "/admin/accounts/delete-disabled", obj{}))
	if res["ok"] != false || str(res["deleted"]) != "1" || str(res["failed"]) != "1" {
		t.Fatalf("unexpected delete-disabled partial response: %v", res)
	}
	if g.accounts["four"] != nil || g.accounts["three"] == nil || g.accounts["one"] == nil {
		t.Fatal("delete-disabled mutated wrong accounts")
	}

	// Unbind activity_uid, then delete-disabled removes "three" cleanly and leaves "one".
	check(t, request(g, "/admin/settings", obj{"activity_uid": ""}), 200)
	res = decoded(t, request(g, "/admin/accounts/delete-disabled", obj{}))
	if res["ok"] != true || str(res["deleted"]) != "1" || str(res["failed"]) != "0" {
		t.Fatalf("unexpected delete-disabled response: %v", res)
	}
	if g.accounts["three"] != nil || g.accounts["one"] == nil {
		t.Fatal("delete-disabled left disabled account or deleted enabled account")
	}

	// Calling delete-disabled when none are disabled is a clean no-op.
	res = decoded(t, request(g, "/admin/accounts/delete-disabled", obj{}))
	if res["ok"] != true || str(res["deleted"]) != "0" || str(res["failed"]) != "0" || len(list(res["results"])) != 0 {
		t.Fatalf("unexpected empty delete-disabled response: %v", res)
	}

	// Verify persistence across reload.
	next, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(next.all()) != 1 || next.accounts["one"] == nil {
		t.Fatalf("unexpected persisted accounts after deletion: %d", len(next.all()))
	}
}
func TestCaptchaSandboxHeadersAndPostMessage(t *testing.T) {
	g := localAccounts(t)
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/captcha.html?embed=1", nil))
	body := check(t, w, 200)
	csp := w.Header().Get("Content-Security-Policy")
	for _, want := range []string{"sandbox allow-scripts", "frame-ancestors 'self'", "font-src data: https://*.alicdn.com https://*.aliyuncs.com"} {
		if !strings.Contains(csp, want) {
			t.Fatalf("captcha CSP missing %q: %s", want, csp)
		}
	}
	if strings.Contains(csp, "allow-same-origin") {
		t.Fatalf("captcha CSP must not allow-same-origin: %s", csp)
	}
	if strings.Contains(body, "parent.postMessage({kind:'sms-captcha',param},location.origin)") {
		t.Fatal("captcha.html still posts to opaque sandbox location.origin")
	}
	if !strings.Contains(body, "location.origin!=='null'") {
		t.Fatal("captcha.html missing opaque-origin postMessage guard")
	}
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": true}), 200)
	w = httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/captcha.html", nil))
	check(t, w, 503)
}
func TestIsolatedSMSLoginPage(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/web/desktop/v1/login/points/grant" {
			fmt.Fprint(w, `{"code":0,"data":{"granted":false}}`)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/balance") {
			fmt.Fprint(w, `{"code":0,"data":{"available_points":3000}}`)
			return
		}
		calls.Add(1)
		b, _ := io.ReadAll(r.Body)
		var m obj
		_ = decode(b, &m)
		switch r.URL.Path {
		case "/api/web/auth/v1/send_sms":
			if m["captcha_param"] != "aliyun-cap" || m["nation_code"] != "86" {
				t.Errorf("unexpected send_sms payload: %v", m)
			}
			fmt.Fprint(w, `{"code":0}`)
		case "/api/web/auth/v1/login_with_sms":
			if m["sms_code"] != "123456" {
				t.Errorf("unexpected sms_code: %v", m)
			}
			fmt.Fprint(w, `{"code":0,"data":{"uid":"sms-page-user","access_token":"sp-at","refresh_token":"sp-rt"}}`)
		default:
			t.Errorf("unexpected upstream path: %s", r.URL.Path)
		}
	})

	// Starting an isolated SMS page requires admin auth.
	unauth := httptest.NewRecorder()
	g.ServeHTTP(unauth, httptest.NewRequest("POST", "/admin/accounts/sms/page/start", strings.NewReader(`{}`)))
	check(t, unauth, 401)

	start := decoded(t, request(g, "/admin/accounts/sms/page/start", obj{}))
	id := str(start["session_id"])
	if len(id) != 64 || str(start["login_url"]) != "/sms-login?t="+id {
		t.Fatalf("unexpected start response: %v", start)
	}

	// Missing or invalid ticket returns 400 and does not load captcha script.
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/sms-login?t=invalid", nil))
	if body := check(t, w, 400); strings.Contains(body, "AliyunCaptcha.js") {
		t.Fatal("invalid ticket served captcha script")
	}

	// Malformed Host header is rejected before building CSP.
	badHost := httptest.NewRequest("GET", "/sms-login?t="+id, nil)
	badHost.Host = "evil.com; script-src *"
	w = httptest.NewRecorder()
	g.ServeHTTP(w, badHost)
	check(t, w, 400)

	// Valid ticket serves standalone page with strict path-scoped connect-src CSP isolating /admin/*.
	req := httptest.NewRequest("GET", "/sms-login?t="+id, nil)
	req.Host = "192.168.1.10:8788"
	w = httptest.NewRecorder()
	g.ServeHTTP(w, req)
	page := check(t, w, 200)
	if !strings.Contains(page, "initAliyunCaptcha") || w.Header().Get("Cross-Origin-Opener-Policy") != "same-origin" || w.Header().Get("X-Frame-Options") != "DENY" {
		t.Fatal("missing standalone SMS page or isolation headers")
	}
	csp := w.Header().Get("Content-Security-Policy")
	for _, want := range []string{
		"connect-src http://192.168.1.10:8788/sms-login/ https://192.168.1.10:8788/sms-login/",
		"form-action 'none'",
		"frame-src 'none'",
		"frame-ancestors 'none'",
	} {
		if !strings.Contains(csp, want) {
			t.Fatalf("sms-login CSP missing %q: %s", want, csp)
		}
	}
	if strings.Contains(csp, "connect-src 'self'") || strings.Contains(csp, "/admin") {
		t.Fatalf("sms-login CSP must not allow /admin access: %s", csp)
	}

	postPublic := func(path string, body obj) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", path, bytes.NewReader(encode(body)))
		r.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		g.ServeHTTP(rec, r)
		return rec
	}

	// Reject bad ticket or missing captcha_param without calling upstream.
	check(t, postPublic("/sms-login/send", obj{"ticket": "wrong", "phone": "13800138000", "captcha_param": "aliyun-cap"}), 400)
	check(t, postPublic("/sms-login/send", obj{"ticket": id, "phone": "13800138000", "captcha_param": ""}), 400)
	if calls.Load() != 0 {
		t.Fatalf("unexpected upstream calls: %d", calls.Load())
	}

	// Send SMS succeeds, updates poll state to "sent", and throttles duplicate send within 60s.
	check(t, postPublic("/sms-login/send", obj{"ticket": id, "phone": "13800138000", "captcha_param": "aliyun-cap"}), 200)
	poll := decoded(t, request(g, "/admin/accounts/sms/page/poll", obj{"session_id": id}))
	if poll["status"] != "sent" {
		t.Fatalf("expected poll status sent, got %v", poll)
	}
	check(t, postPublic("/sms-login/send", obj{"ticket": id, "phone": "13800138000", "captcha_param": "aliyun-cap"}), 400)

	// Verify SMS code logs in, saves account, and completes session without leaking tokens.
	res := decoded(t, postPublic("/sms-login/verify", obj{"ticket": id, "sms_code": "123456"}))
	if res["status"] != "complete" || res["uid"] != "sms-page-user" || strings.Contains(string(encode(res)), "sp-at") {
		t.Fatalf("unexpected verify response: %v", res)
	}
	if g.accounts["sms-page-user"] == nil || g.accounts["sms-page-user"].Access != "sp-at" || calls.Load() != 2 {
		t.Fatal("account not saved from isolated SMS login")
	}

	// Admin poll observes completion and cleans up the ticket.
	poll = decoded(t, request(g, "/admin/accounts/sms/page/poll", obj{"session_id": id}))
	if poll["status"] != "complete" || poll["uid"] != "sms-page-user" {
		t.Fatalf("expected complete poll, got %v", poll)
	}
	check(t, request(g, "/admin/accounts/sms/page/poll", obj{"session_id": id}), 400)
	w = httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/sms-login?t="+id, nil))
	check(t, w, 400)

	// Outbound stop blocks starting and accessing the isolated SMS page.
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": true}), 200)
	check(t, request(g, "/admin/accounts/sms/page/start", obj{}), 503)
	w = httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("GET", "/sms-login?t="+id, nil))
	check(t, w, 503)
	check(t, postPublic("/sms-login/send", obj{"ticket": id, "phone": "13800138000", "captcha_param": "x"}), 503)
	check(t, postPublic("/sms-login/verify", obj{"ticket": id, "sms_code": "123456"}), 503)
}
