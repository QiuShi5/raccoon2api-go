package gateway

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestGlobalHourlyCounterWindowAndCrossMidnight(t *testing.T) {
	g := gateway{limits: map[string]*counter{}}
	base := time.Date(2026, 12, 30, 23, 40, 0, 0, beijing)

	g.mu.Lock()
	for i := 0; i < 3; i++ {
		c := g.countLocked("", base.Add(time.Duration(i)*time.Minute))
		c.charge(base.Add(time.Duration(i)*time.Minute), "inference")
	}
	now := base.Add(10 * time.Minute)
	c := g.countLocked("", now)
	if c.view()["hour"] != 3 || g.quotaLocked(nil, now) != nil {
		t.Fatalf("before limit hour=%v p=%v", c.view()["hour"], g.quotaLocked(nil, now))
	}
	g.cfg.Config.GlobalHourly = 3
	p := g.quotaLocked(nil, now)
	if p == nil || p.Status != 429 || p.Code != "global_hourly" || p.Wait < 3000 || p.Wait > 3600 {
		t.Fatalf("expected global_hourly 429 with ~50min Retry-After, got %+v", p)
	}

	// Cross Beijing midnight: daily counter resets, rolling hour must NOT reset.
	midnight := time.Date(2026, 12, 31, 0, 5, 0, 0, beijing)
	cMid := g.countLocked("", midnight)
	if cMid.Today != 0 || len(cMid.RecentHour) != 3 || g.quotaLocked(nil, midnight) == nil {
		t.Fatalf("cross-midnight rolling hour lost: today=%d hour=%d", cMid.Today, len(cMid.RecentHour))
	}

	// After oldest entry passes 60 minutes, window slides and frees capacity.
	g.mu.Unlock()
	after := base.Add(61 * time.Minute)
	// base+0min and base+1min are >=60min old at base+61min; only base+2min remains.
	g.mu.Lock()
	cNext := g.countLocked("", after)
	if len(cNext.RecentHour) != 1 {
		t.Fatalf("window did not prune expired hour entries: len=%d want 1", len(cNext.RecentHour))
	}
	if p := g.quotaLocked(nil, after); p != nil {
		t.Fatalf("expected capacity freed after window slide, got %+v", p)
	}
	g.mu.Unlock()
}

func TestGlobalHourlyLimitEndToEndAndRestartPersistence(t *testing.T) {
	var chatCalls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		chatCalls.Add(1)
		fmt.Fprint(w, complete)
	})
	// Warm catalog so inference requests don't spend budget on catalog fetches.
	check(t, request(g, "/v1/models", nil), 200)

	// Invalid settings rejected.
	check(t, request(g, "/admin/settings", obj{"raccoon": obj{"global_hourly_limit": -1}}), 400)
	check(t, request(g, "/admin/settings", obj{"raccoon": obj{"global_hourly_limit": nil}}), 400)
	// Unknown typo key must still be rejected.
	check(t, request(g, "/admin/settings", obj{"raccoon": obj{"global_hourly_limt": 3}}), 400)

	// 3 more outbound inference HTTP calls on top of current hour usage are allowed.
	g.mu.Lock()
	baseHour := int(number(g.countLocked("", time.Now()).view()["hour"]))
	g.mu.Unlock()
	check(t, request(g, "/admin/settings", obj{"raccoon": obj{"global_hourly_limit": baseHour + 3}}), 200)
	payload := obj{"model": "sn-ok", "messages": []any{obj{"role": "user", "content": "hi"}}, "stream": false}
	for i := 1; i <= 3; i++ {
		check(t, request(g, "/v1/chat/completions", payload), 200)
		st := decoded(t, request(g, "/admin/state", nil))
		u := object(st["request_usage"])
		if int(number(u["hour"])) != baseHour+i {
			t.Fatalf("after %d chats expected hour=%d, got %v", i, baseHour+i, u)
		}
	}

	w := request(g, "/v1/chat/completions", payload)
	check(t, w, 429)
	if w.Header().Get("Retry-After") == "" || !strings.Contains(w.Body.String(), "global_hourly") {
		t.Fatalf("missing Retry-After or global_hourly code: hdr=%q body=%s", w.Header().Get("Retry-After"), w.Body.String())
	}
	before := chatCalls.Load()

	// Restart on the same data dir: limits.json + limits.wal must restore hour count and still block.
	next, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	next.key, next.password = g.key, g.password
	st := decoded(t, request(next, "/admin/state", nil))
	h := int(number(object(st["request_usage"])["hour"]))
	if h < 3 {
		t.Fatalf("hour usage lost after restart: hour=%d", h)
	}
	w2 := request(next, "/v1/chat/completions", payload)
	check(t, w2, 429)
	if chatCalls.Load() != before {
		t.Fatalf("throttled requests reached upstream after restart: calls %d -> %d", before, chatCalls.Load())
	}
}
