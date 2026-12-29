package gateway

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBudgetWindows(t *testing.T) {
	now := time.Date(2026, 12, 31, 23, 59, 59, 0, beijing)
	g := gateway{limits: map[string]*counter{}}
	c := g.countLocked("", now)
	c.charge(now, "refresh")
	if p := c.check(now, 0, 1, "global"); p == nil || p.Wait != 1 {
		t.Fatal("midnight reset")
	}
	next := g.countLocked("", now.Add(time.Second))
	if next.Today != 0 || next.Refresh != 0 || len(next.Recent) != 1 {
		t.Fatal("wrong midnight window")
	}
	if p := next.check(now.Add(time.Second), 1, 0, "global"); p == nil || p.Wait != 59 {
		t.Fatal("rolling minute")
	}
	if p := g.countLocked("", now.Add(time.Minute)).check(now.Add(time.Minute), 1, 1, "global"); p != nil {
		t.Fatal(p)
	}
}
func TestDurableBudget(t *testing.T) {
	var n atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		http.Error(w, "opaque failure", 504)
	})
	check(t, request(g, "/admin/settings", obj{"global_rpm": 2, "global_daily_limit": 2, "rpm": 5, "daily_limit": 4}), 200)
	check(t, request(g, "/admin/accounts/limits", obj{"uid": "one", "rpm": 2, "daily_limit": 2}), 200)
	check(t, request(g, "/v1/chat/completions", sample), 504)
	if n.Load() != 2 {
		t.Fatal("POST replayed")
	}
	next, e := newGateway(g.dir)
	if e != nil {
		t.Fatal(e)
	}
	next.password = "admin"
	next.key = "gateway"
	next.cfg.Config.Enabled = true
	for _, pair := range []struct {
		path string
		body any
	}{{"/v1/chat/completions", sample}, {"/admin/accounts/credits", obj{"uid": "one"}}, {"/admin/models/refresh", obj{}}} {
		w := request(next, pair.path, pair.body)
		check(t, w, 429)
		if w.Header().Get("Retry-After") == "" {
			t.Fatal("no backoff")
		}
	}
	if n.Load() != 2 || len(next.limits["one"].Recent) != 2 || next.limits[""].Today != 2 || next.accounts["one"].RPM != 2 {
		t.Fatal("lost persisted usage")
	}
	check(t, request(next, "/admin/settings", obj{"global_rpm": 0, "global_daily_limit": 0}), 200)
	check(t, request(next, "/v1/chat/completions", sample), 429)
	for _, k := range []string{"rpm", "daily_limit"} {
		for _, v := range []any{nil, -1, 1.5, "3"} {
			check(t, request(next, "/admin/accounts/limits", obj{"uid": "one", k: v}), 400)
			check(t, request(next, "/admin/settings", obj{k: v}), 400)
		}
	}
}
func TestConcurrentReservations(t *testing.T) {
	var n atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		fmt.Fprint(w, `{"data":{"available_points":7}}`)
	})
	check(t, request(g, "/admin/accounts/import", obj{"uid": "two", "access_token": "other", "rpm": 3}), 200)
	check(t, request(g, "/admin/settings", obj{"global_daily_limit": 5, "rpm": 3, "max_concurrent": 10}), 200)
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			w := request(g, "/admin/credits/refresh", obj{"uid": id})
			if w.Code != 200 && (w.Code != 429 || w.Header().Get("Retry-After") == "") {
				t.Error("unexpected status", w.Code)
			}
		}([]string{"one", "two"}[i%2])
	}
	wg.Wait()
	if n.Load() != 5 || g.limits["one"].Today > 3 || g.limits["two"].Today > 3 || g.active != 0 {
		t.Fatal("non-atomic reservation", n.Load())
	}
}
func TestLimitSignalAndNoImageReplay(t *testing.T) {
	var n atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.Header().Set("Retry-After", "120")
		fmt.Fprint(w, `{"code":200103,"message":"busy"}`)
	})
	g.cfg.Config.ImageLimiter = 3
	for i := 0; i < 2; i++ {
		w := request(g, "/v1/images/generations", obj{"prompt": "secret prompt"})
		check(t, w, 429)
		if i == 0 && w.Header().Get("Retry-After") != "120" {
			t.Fatal("ignored wait")
		}
	}
	if n.Load() != 1 {
		t.Fatal("repeated image")
	}
	check(t, request(g, "/admin/accounts/clear-cooldown", obj{"uid": "one"}), 400)
}
func TestPolicySurvivesImportAndOtherOperations(t *testing.T) {
	var n atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		if strings.HasSuffix(r.URL.Path, "/balance") {
			fmt.Fprint(w, `{"data":{"available_points":10}}`)
			return
		}
		http.Error(w, "检测到异常调用行为，当前账号已被临时限制使用", 403)
	})
	m := obj{"uid": "one"}
	check(t, request(g, "/admin/accounts/credits", m), 403)
	check(t, request(g, "/admin/accounts/import?mode=update", obj{"uid": "one", "access_token": "replacement"}), 200)
	for _, a := range []string{"test", "keepalive", "checkin", "credits"} {
		check(t, request(g, "/admin/accounts/"+a, m), 403)
	}
	g.cfg.Config.AutoClaim = true
	g.maintain(context.Background(), maintenance{g.accounts["one"], "credits"})
	check(t, request(g, "/admin/accounts/delete", m), 200)
	check(t, request(g, "/admin/accounts/import", obj{"uid": "one", "access_token": "other"}), 200)
	if n.Load() != 2 || g.accounts["one"].Hold != "review" {
		t.Fatal("restriction lost")
	}
	check(t, request(g, "/admin/accounts/recover", obj{"uid": "one", "confirm": true}), 200)
	body := check(t, request(g, "/admin/risks", nil), 200)
	if !strings.Contains(body, "recovered") || !strings.Contains(body, "policy_block") {
		t.Fatal("audit missing")
	}
}
func TestCatalogPolicyAndStreamStop(t *testing.T) {
	for _, stream := range []bool{true, false} {
		var post, cat atomic.Int32
		g := setup(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == catalogPath {
				cat.Add(1)
				if !stream {
					fmt.Fprint(w, `{"code":200109,"message":"sensitive"}`)
					return
				}
				models(w)
				return
			}
			post.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\nevent: error\ndata: {\"error\":{\"code\":200108}}\n\n")
		})
		check(t, request(g, "/admin/accounts/import", obj{"uid": "two", "access_token": "other"}), 200)
		status := 403
		if stream {
			status = 200
		}
		check(t, request(g, "/v1/chat/completions", strings.Replace(sample, "{", `{"stream":true,`, 1)), status)
		if cat.Load() != 1 || post.Load() > 1 || g.accounts["one"].Hold != "review" {
			t.Fatal("policy replay")
		}
	}
	if classify(200, obj{"choices": []any{}, "message": "[200109]"}) != nil || restrictedMessage("未检测到异常调用行为，账号已被临时限制使用") {
		t.Fatal("false positive")
	}
}
func TestStopSwitchAndAudit(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { calls.Add(1); models(w) })
	g.cfg.Config.Skew = 21600
	g.accounts["one"].Exp = time.Now().Unix() + 7200
	if p := g.token(context.Background(), g.accounts["one"], ""); p != nil || calls.Load() != 0 {
		t.Fatal("early rotation")
	}
	check(t, request(g, "/admin/models/refresh", obj{}), 200)
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": true, "credits_auto_claim": true}), 200)
	for _, path := range []string{"/admin/models/refresh", "/admin/accounts/credits", "/admin/accounts/qr/start", "/admin/proxies/test", "/v1/images/edits", "/v1/chat/completions"} {
		check(t, request(g, path, obj{"uid": "one", "image": "https://example.org/img.png"}), 503)
	}
	check(t, request(g, "/admin/models", nil), 200)
	g.maintain(context.Background(), maintenance{g.accounts["one"], "credits"})
	if calls.Load() != 1 {
		t.Fatal("unexpected outbound")
	}
	s := check(t, request(g, "/admin/audit", nil), 200)
	if strings.Contains(s, "up-token") || !strings.Contains(s, "catalog") {
		t.Fatal("audit content")
	}
}
func TestStorageFailsClosed(t *testing.T) {
	g := localAccounts(t)
	a := g.accounts["one"]
	if e := os.Mkdir(filepath.Join(g.dir, "limits.json"), 0700); e != nil {
		t.Fatal(e)
	}
	check(t, request(g, "/v1/images/generations", obj{"prompt": "x"}), 503)
	if !g.budgetError {
		t.Fatal("no storage error")
	}
	if err := os.Rename(filepath.Join(g.dir, "raccoon"), filepath.Join(g.dir, "offline")); err != nil {
		t.Fatal(err)
	}
	g.penalize(a, fail(403, "200109", "blocked"))
	if !a.storageError || a.Hold != "review" {
		t.Fatal("review not enforced in memory")
	}
}

func TestStopCancelsInflight(t *testing.T) {
	started := make(chan struct{})
	done := make(chan struct{})
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		select {
		case <-r.Context().Done():
		case <-time.After(4 * time.Second):
			t.Error("upstream request was not canceled")
		}
	})
	go func() { defer close(done); request(g, "/v1/images/generations", obj{"prompt": "x"}) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("missing upstream")
	}
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": true}), 200)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("stop did not cancel in-flight request")
	}
	if g.active != 0 || g.inflight != 0 {
		t.Fatal("leaked permits")
	}
	next, err := newGateway(g.dir)
	if err != nil || !next.config().Stop {
		t.Fatal("lost stop switch", err)
	}
}

func TestLoginAndCreditRecovery(t *testing.T) {
	var posts, renew atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/refresh"):
			renew.Add(1)
			fmt.Fprint(w, `{"data":{"access_token":"renewed","refresh_token":"rotated"}}`)
		case strings.HasSuffix(r.URL.Path, "/balance"):
			fmt.Fprint(w, `{"data":{"available_points":10}}`)
		default:
			if posts.Add(1) <= 2 {
				w.WriteHeader(401)
				fmt.Fprint(w, `{"code":200003}`)
				return
			}
			w.WriteHeader(502)
			fmt.Fprint(w, `{"code":14018}`)
		}
	})
	post := func(status int) {
		check(t, request(g, "/v1/images/generations", obj{"prompt": "private prompt"}), status)
	}
	post(502)
	post(403)
	if g.accounts["one"].Hold != "login" || renew.Load() != 1 || posts.Load() != 2 {
		t.Fatal("login guard")
	}
	check(t, request(g, "/admin/accounts/import?mode=update", obj{"uid": "one", "access_token": "authorized"}), 200)
	post(402)
	post(402)
	if posts.Load() != 3 || g.accounts["one"].Hold != "credits" {
		t.Fatal("quota guard")
	}
	check(t, request(g, "/admin/credits/refresh", obj{"uid": "one"}), 200)
	if g.accounts["one"].Hold != "" {
		t.Fatal("balance not restored")
	}
	s := check(t, request(g, "/admin/audit", nil), 200)
	for _, sensitive := range []string{"private prompt", "rotated", "renewed", "up-token"} {
		if strings.Contains(s, sensitive) {
			t.Fatal("audit secret")
		}
	}
	if g.limits["one"].Refresh != 1 || g.limits["one"].Today != 5 {
		t.Fatal("accounting undercount")
	}
}

func TestCoalescedCatalog(t *testing.T) {
	var n atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		time.Sleep(50 * time.Millisecond)
		models(w)
	})
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, p := g.catalog(context.Background(), g.accounts["one"], false); p != nil {
				t.Error(p)
			}
		}()
	}
	wg.Wait()
	if n.Load() != 1 {
		t.Fatal("duplicate catalog fetch")
	}
}

func TestRetryDateAndBackground(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", time.Now().UTC().Add(10*time.Minute).Format(http.TimeFormat))
		http.Error(w, "busy", 429)
	})
	a := g.accounts["one"]
	g.maintain(context.Background(), maintenance{a, "credits"})
	if g.limits[""] != nil {
		t.Fatal("background credits enabled by default")
	}
	g.cfg.Config.AutoClaim = true
	g.maintain(context.Background(), maintenance{a, "credits"})
	if a.RateUntil < time.Now().Unix()+595 {
		t.Fatal("date header not honored")
	}
	w := request(g, "/admin/credits/refresh", obj{"uid": "one"})
	check(t, w, 429)
	if g.limits[""].Today != 1 || !strings.Contains(check(t, request(g, "/admin/audit", nil), 200), `"background":true`) {
		t.Fatal("background audit")
	}
}
