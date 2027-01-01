package gateway

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAccountSpecificCatalogNoReplay(t *testing.T) {
	var first, second atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		a := r.Header.Get("Authorization") == "Bearer up-token"
		if r.URL.Path == catalogPath {
			if a {
				fmt.Fprint(w, `{"models":[{"model_name":"common"}]}`)
			} else {
				fmt.Fprint(w, `{"models":[{"model_name":"common"},{"model_name":"second-p"}]}`)
			}
			return
		}
		if a {
			first.Add(1)
			http.Error(w, "temporary", 503)
			return
		}
		second.Add(1)
		fmt.Fprint(w, complete)
	})
	check(t, request(g, "/admin/accounts/import", []obj{{"uid": "two", "auth": obj{"access_token": "token-b"}}}), 200)
	check(t, request(g, "/v1/chat/completions", strings.Replace(sample, "sn-ok", "common", 1)), 503)
	if second.Load() != 0 {
		t.Fatal("replayed POST on another account")
	}
	check(t, request(g, "/v1/chat/completions", strings.Replace(sample, "sn-ok", "second", 1)), 200)
	if first.Load() != 1 || second.Load() != 1 {
		t.Fatalf("dispatch %d %d", first.Load(), second.Load())
	}
}
func TestCooldownSurvivesRestart(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		w.WriteHeader(403)
		fmt.Fprint(w, `{"code":200109,"message":"restricted"}`)
	})
	check(t, request(g, "/v1/chat/completions", sample), 403)
	next, e := newGateway(g.dir)
	if e != nil {
		t.Fatal(e)
	}
	if next.all()[0].Hold != "review" || next.all()[0].Reason != "200109" {
		t.Fatal("missing cooldown")
	}
	check(t, request(g, "/v1/chat/completions", sample), 403)
	check(t, request(g, "/admin/accounts/clear-cooldown", obj{"uid": "one"}), 400)
	check(t, request(g, "/admin/accounts/recover", obj{"uid": "one"}), 400)
	check(t, request(g, "/admin/accounts/recover", obj{"uid": "one", "confirm": true}), 200)
	if g.all()[0].Hold != "" {
		t.Fatal("cooldown not cleared")
	}
}
func TestUnauthorizedRefreshReplay(t *testing.T) {
	var n atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/refresh") {
			fmt.Fprint(w, `{"data":{"access_token":"token-2","refresh_token":"rt-2"}}`)
			return
		}
		n.Add(1)
		if r.Header.Get("Authorization") == "Bearer token-2" {
			fmt.Fprint(w, complete)
			return
		}
		w.WriteHeader(401)
		fmt.Fprint(w, `{"code":200003}`)
	})
	check(t, request(g, "/v1/chat/completions", sample), 200)
	if n.Load() != 2 {
		t.Fatal("expected one replay")
	}
}
func TestDailyGrant(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/bills") {
			fmt.Fprintf(w, `{"data":{"items":[{"biz_type":"daily_grant","created_at":"%s","points":3}]}}`, time.Now().In(beijing).Format(time.DateOnly))
			return
		}
		if strings.HasSuffix(r.URL.Path, "/balance") {
			fmt.Fprint(w, `{"data":{"available_points":3,"topup_frozen":1}}`)
			return
		}
		t.Error("should not prepare a posted grant")
	})
	s := check(t, request(g, "/admin/accounts/checkin", obj{"uid": "one"}), 200)
	if !strings.Contains(s, "claimed") {
		t.Fatal(s)
	}
}
func TestBrowserAdminSession(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream call") })
	s := httptest.NewServer(g)
	defer s.Close()
	client := s.Client()
	res, e := client.Post(s.URL+"/admin/login", "application/json", strings.NewReader(`{"password":"admin"}`))
	if e != nil {
		t.Fatal(e)
	}
	res.Body.Close()
	if len(res.Cookies()) != 1 {
		t.Fatal("no cookie")
	}
	cookie := res.Cookies()[0]
	if !cookie.HttpOnly || cookie.SameSite != http.SameSiteStrictMode {
		t.Fatal("cookie policy")
	}
	for _, header := range []bool{false, true} {
		req, _ := http.NewRequest("POST", s.URL+"/admin/settings", strings.NewReader(`{"raccoon":{"enabled":true,"refresh_skew_seconds":300}}`))
		req.AddCookie(cookie)
		if header {
			req.Header.Set("X-Raccoon-Admin", "1")
		}
		r, e := client.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		r.Body.Close()
		if (r.StatusCode == 200) != header {
			t.Fatalf("admin write protection: %d", r.StatusCode)
		}
	}
	next, e := newGateway(g.dir)
	if e != nil || next.config().Skew != 300 {
		t.Fatal("settings not persisted", e)
	}
}
func TestOAuthState(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/web/desktop/v1/login/points/grant" {
			fmt.Fprint(w, `{"code":0,"data":{"granted":false}}`)
			return
		}
		if !strings.HasSuffix(r.URL.Path, "login_with_authorization_code") {
			t.Errorf("bad route %s", r.URL.Path)
		}
		fmt.Fprint(w, `{"data":{"uid":"oauth","access_token":"oauth-at","refresh_token":"oauth-rt"}}`)
	})
	s := check(t, request(g, "/admin/accounts/oauth/start", obj{}), 200)
	var m obj
	_ = decode([]byte(s), &m)
	check(t, request(g, "/auth/callback?code=a&state=wrong", nil), 400)
	path := "/auth/callback?code=a&state=" + str(m["session_id"])
	check(t, request(g, path, nil), 200)
	check(t, request(g, path, nil), 400)
	if len(g.all()) != 2 {
		t.Fatal("auth import")
	}
}
func TestParallelLimit(t *testing.T) {
	started := make(chan struct{}, 1)
	finish := make(chan struct{})
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-finish:
		case <-time.After(3 * time.Second):
		}
		fmt.Fprint(w, complete)
	})
	g.cfg.Config.Concurrent = 1
	g.cfg.Config.Busy = 0
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if request(g, "/v1/chat/completions", sample).Code != 200 {
			t.Error("first call failed")
		}
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("first request not started")
	}
	w := request(g, "/v1/chat/completions", sample)
	close(finish)
	wg.Wait()
	check(t, w, 429)
	if g.all()[0].busy != 0 {
		t.Fatal("busy slot leak")
	}
}
func TestNormalization(t *testing.T) {
	data := obj{"messages": []any{obj{"role": "developer", "content": "doc"}}, "functions": []any{obj{"name": "lookup"}}, "stop": "END", "temperature": 0, "max_tokens": 1, "other": true}
	normalizeOpenAI(data, defaults().Config)
	if object(list(data["messages"])[0])["role"] != "system" || data["tools"] == nil || data["other"] != nil || data["temperature"] != 0 || data["max_tokens"] != 1 || string(encode(data["stop"])) != `["END"]` {
		t.Fatal(data)
	}
}
func TestImageCostAndBudget(t *testing.T) {
	var n atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/balance") {
			fmt.Fprint(w, `{"data":{"available_points":4}}`)
			return
		}
		n.Add(1)
		fmt.Fprint(w, `{"data":[{"b64_json":"x"}]}`)
	})
	g.all()[0].Balance = obj{"available_points": 10}
	check(t, request(g, "/v1/images/generations", obj{"prompt": "test"}), 200)
	check(t, request(g, "/v1/images/generations", obj{"prompt": "test"}), 402)
	if n.Load() != 1 || g.config().ImageCost != 6 {
		t.Fatal("image budget")
	}
}
func TestStreamFirstError(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "event: error\ndata: {\"code\":200114,\"message\":\"restricted\"}\n\n")
	})
	check(t, request(g, "/v1/messages", strings.Replace(sample, "{", `{"stream":true,`, 1)), 403)
}
func TestGatewayEnabledByDefault(t *testing.T) {
	dir := t.TempDir()
	open := func() *gateway {
		t.Helper()
		g, err := newGateway(dir)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	g := open()
	if !g.config().Enabled || !open().config().Enabled {
		t.Fatal("new gateway should stay enabled across restart")
	}
	if err := os.WriteFile(filepath.Join(dir, "settings.json"), []byte(`{"raccoon":{"outbound_stopped":true}}`), 0600); err != nil {
		t.Fatal(err)
	}
	g = open()
	if !g.config().Enabled || !g.config().Stop {
		t.Fatal("missing enabled should default to true without clearing outbound stop")
	}
	if err := g.settings(obj{"enabled": false, "outbound_stopped": true}); err != nil {
		t.Fatal(err)
	}
	g = open()
	if g.config().Enabled || !g.config().Stop {
		t.Fatal("restart must respect explicit pause and outbound stop")
	}
	if err := g.settings(obj{"enabled": true}); err != nil {
		t.Fatal(err)
	}
	if c := open().config(); !c.Enabled || !c.Stop {
		t.Fatal("enabling the gateway must persist independently of outbound stop")
	}
}

func TestExample(t *testing.T) {
	s := defaults()
	b, err := os.ReadFile("../../configs/settings.example.json")
	if err != nil || decode(b, &s) != nil || s.validate() != nil || !s.Config.Enabled {
		t.Fatal("invalid example")
	}
}
