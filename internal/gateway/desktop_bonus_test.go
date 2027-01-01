package gateway

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func adminPost(g *gateway, path string, data obj) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", path, bytes.NewReader(encode(data)))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer admin")
	r.Header.Set("X-Raccoon-Admin", "1")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	return w
}

func TestDesktopLoginBonusProtocolAndIdempotency(t *testing.T) {
	var bonusCalls, balanceCalls atomic.Int32
	grantedFlag := atomic.Bool{}
	grantedFlag.Store(true)

	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/web/desktop/v1/login/points/grant":
			bonusCalls.Add(1)
			if r.Method != http.MethodPost {
				t.Errorf("expected POST, got %s", r.Method)
			}
			if got := r.Header.Get("X-Client-Version"); got != "v"+desktopClientVersion {
				t.Errorf("X-Client-Version = %q, want v%s", got, desktopClientVersion)
			}
			if got := r.Header.Get("X-Client-Platform"); got != desktopPlatform() {
				t.Errorf("X-Client-Platform = %q, want %s", got, desktopPlatform())
			}
			if got := r.Header.Get("X-Org-Code"); got != "" {
				t.Errorf("unexpected X-Org-Code for personal account: %q", got)
			}
			if got := r.Header.Get("User-Agent"); !strings.Contains(got, "Electron/41.0.1") {
				t.Errorf("UA not official Electron: %q", got)
			}
			if got := r.Header.Get("Origin"); got != desktopShellOrigin {
				t.Errorf("Origin = %q", got)
			}
			if got := r.Header.Get("X-Raccoon-Language"); got != "zh" {
				t.Errorf("X-Raccoon-Language = %q", got)
			}
			if r.Header.Get("Authorization") != "Bearer up-token" {
				t.Errorf("unexpected Authorization header")
			}
			fmt.Fprintf(w, `{"code":0,"data":{"granted":%v}}`, grantedFlag.Load())
		case strings.HasSuffix(r.URL.Path, "/balance"):
			balanceCalls.Add(1)
			fmt.Fprint(w, `{"code":0,"data":{"available_points":13000}}`)
		default:
			t.Errorf("unexpected upstream path: %s", r.URL.Path)
		}
	})

	if g.accounts["one"].LoginBonus != "" {
		t.Fatalf("expected empty initial LoginBonus, got %q", g.accounts["one"].LoginBonus)
	}
	r := decoded(t, adminPost(g, "/admin/accounts/desktop-bonus", obj{"uid": "one"}))
	if number(r["granted_count"]) != 1 || r["granted"] != true {
		t.Fatalf("unexpected first claim result: %v", r)
	}
	if g.accounts["one"].LoginBonus != "granted" || balanceCalls.Load() != 1 {
		t.Fatalf("expected granted status and balance refresh, got status=%q bal=%d", g.accounts["one"].LoginBonus, balanceCalls.Load())
	}

	// Repeat call with granted=false: idempotent status becomes "already", no balance force.
	grantedFlag.Store(false)
	r2 := decoded(t, adminPost(g, "/admin/accounts/desktop-bonus", obj{"uid": "one"}))
	if number(r2["granted_count"]) != 0 || r2["granted"] != false || object(r2["data"])["status"] != "already" {
		t.Fatalf("unexpected second claim result: %v", r2)
	}
	if g.accounts["one"].LoginBonus != "already" || balanceCalls.Load() != 1 || bonusCalls.Load() != 2 {
		t.Fatalf("unexpected state after second claim: status=%q bal=%d bonus=%d", g.accounts["one"].LoginBonus, balanceCalls.Load(), bonusCalls.Load())
	}
}

func TestDesktopLoginBonusAutoOnSaveLoginAndFailureDoesNotBlock(t *testing.T) {
	var bonusCalls atomic.Int32
	failBonus := atomic.Bool{}
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "login_with_authorization_code"):
			fmt.Fprint(w, `{"code":0,"data":{"uid":"oauth-new","access_token":"tok-new","refresh_token":"rt-new"}}`)
		case r.URL.Path == "/api/web/desktop/v1/login/points/grant":
			bonusCalls.Add(1)
			if got := r.Header.Get("X-Client-Version"); got != "v"+desktopClientVersion {
				t.Errorf("bad X-Client-Version: %q", got)
			}
			if failBonus.Load() {
				w.WriteHeader(500)
				fmt.Fprint(w, `{"code":500,"message":"upstream error"}`)
				return
			}
			fmt.Fprint(w, `{"code":0,"data":{"granted":true}}`)
		case strings.HasSuffix(r.URL.Path, "/balance"):
			fmt.Fprint(w, `{"code":0,"data":{"available_points":8000}}`)
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
	})

	start := decoded(t, request(g, "/admin/accounts/oauth/start", obj{}))
	check(t, request(g, "/auth/callback?code=abc&state="+str(start["session_id"]), nil), 200)
	a := g.accounts["oauth-new"]
	if a == nil || a.LoginBonus != "granted" {
		t.Fatalf("expected auto-granted login bonus after OAuth login, account=%+v", a)
	}
	before := bonusCalls.Load()
	if before == 0 {
		t.Fatal("bonus endpoint never called during login")
	}

	// Upstream failure on bonus must not break login or account persistence.
	failBonus.Store(true)
	id, err := g.saveLogin(context.Background(), route{}, obj{"uid": "oauth-err", "access_token": "tok-err", "refresh_token": "rt-err"})
	if err != nil || id != "oauth-err" || g.accounts["oauth-err"] == nil {
		t.Fatalf("saveLogin must succeed even when bonus fails: id=%s err=%v", id, err)
	}
	if g.accounts["oauth-err"].LoginBonus != "failed" {
		t.Fatalf("expected failed status recorded, got %q", g.accounts["oauth-err"].LoginBonus)
	}
	if bonusCalls.Load() == before {
		t.Fatal("expected bonus attempt for second account")
	}
}

func TestDesktopLoginBonusOrgHeaderBatchAndAdminGuard(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/web/desktop/v1/login/points/grant" {
			org := ""
			if r.Header.Get("Authorization") == "Bearer tok-two" {
				org = r.Header.Get("X-Org-Code")
				if org != "org-office-2" {
					t.Errorf("expected X-Org-Code org-office-2, got %q", org)
				}
				fmt.Fprint(w, `{"code":0,"data":{"granted":true}}`)
				return
			}
			fmt.Fprint(w, `{"code":0,"data":{"granted":false}}`)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/balance") {
			fmt.Fprint(w, `{"code":0,"data":{"available_points":5000}}`)
			return
		}
		t.Errorf("unexpected path: %s", r.URL.Path)
	})
	if _, err := g.importOne(obj{"uid": "two", "access_token": "tok-two", "office_identity": "org-office-2"}); err != nil {
		t.Fatal(err)
	}

	// Missing X-Raccoon-Admin header must be rejected.
	rRaw := httptest.NewRequest("POST", "/admin/accounts/desktop-bonus", strings.NewReader(`{"all":true}`))
	rRaw.Header.Set("Content-Type", "application/json")
	rRaw.Header.Set("Authorization", "Bearer admin")
	wRec := httptest.NewRecorder()
	g.ServeHTTP(wRec, rRaw)
	if wRec.Code != 403 {
		t.Fatalf("expected 403 without admin header, got %d", wRec.Code)
	}

	res := decoded(t, adminPost(g, "/admin/accounts/desktop-bonus", obj{"all": true}))
	if number(res["granted_count"]) != 1 || len(list(res["results"])) != 2 {
		t.Fatalf("unexpected batch result: %v", res)
	}
	if g.accounts["two"].LoginBonus != "granted" || g.accounts["one"].LoginBonus != "already" {
		t.Fatalf("unexpected persisted statuses: two=%q one=%q", g.accounts["two"].LoginBonus, g.accounts["one"].LoginBonus)
	}
}
