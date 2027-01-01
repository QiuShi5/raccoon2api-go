package gateway

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func routingAccount(t *testing.T, g *gateway) obj {
	t.Helper()
	return object(list(decoded(t, request(g, "/admin/state", nil))["accounts"])[0])
}

func TestModelRoutingBackoffAndSuccess(t *testing.T) {
	g := localAccounts(t)
	account := g.accounts["one"]
	account.recent429 = []time.Time{time.Now().Add(-11 * time.Minute)}
	g.cfg.Config.Soft, g.cfg.Config.SoftMax = 100, 350
	started := time.Now()
	for index, want := range []int64{0, 200, 350} {
		issue := fail(429, "rate_limit", "busy")
		g.penalizeModel(account, "OTHER-P", issue)
		if index == 0 && (issue.Wait < 85 || issue.Wait > 115 || account.RateUntil != 0) || index > 0 && (issue.Wait != want || account.RateUntil != account.modelCooldowns["other"]) {
			t.Fatal("incorrect backoff", index, issue.Wait, account.RateUntil, account.modelCooldowns)
		}
	}
	account.busy++
	g.release(account, &call{model: "other", modelStart: started}, nil)
	if account.lastUsed.IsZero() || account.rateErrCount != 3 || len(account.recent429) != 3 || account.modelCooldowns["other"] != account.RateUntil || account.RateUntil == 0 {
		t.Fatal("late success cleared newer rate limits")
	}
	past := time.Now().Unix() - 1
	account.Until, account.RateUntil, account.modelCooldowns["other"] = past, past, past
	account.busy++
	g.release(account, &call{model: "other", modelStart: time.Now()}, nil)
	if account.rateErrCount != 0 || len(account.modelCooldowns) != 0 {
		t.Fatal("fresh success did not reset expired model state")
	}
	g.cfg.Config.ModelLimits = map[string]ModelLimit{"other": {CooldownSeconds: 7}}
	issue := fail(429, "rate_limit", "busy")
	g.penalizeModel(account, "other", issue)
	if issue.Wait != 7 {
		t.Fatal("configured cooldown ignored", issue.Wait)
	}
}

func TestModelRoutingDeniedFallback(t *testing.T) {
	if restrictedMessage("未检测到无权访问模型服务的情况") {
		t.Fatal("negated model denial should not suspend an account")
	}
	for _, payload := range []obj{
		{"code": 200114, "message": "account has been suspended"},
		{"code": 200114, "error": obj{"code": "policy_block"}},
	} {
		if issue := classify(403, payload); issue == nil || issue.Code != "policy_block" {
			t.Fatal("model denial masked account restriction", issue)
		}
	}
	for _, model := range []string{"", "other"} {
		g := localAccounts(t)
		if model != "" {
			g.cfg.Config.ModelDeniedCooldown = 0
		}
		g.penalizeModel(g.accounts["one"], model, fail(403, "200114", "denied"))
		if g.accounts["one"].Hold != "review" {
			t.Fatal("missing model or disabled cooldown must require review")
		}
	}
}

func TestModelRoutingLiveLimits(t *testing.T) {
	g := localAccounts(t)
	first := &call{model: "other-p", clientModel: "alias", image: true}
	owner, _, issue := g.acquire(context.Background(), first, nil)
	if issue != nil {
		t.Fatal(issue)
	}
	check(t, request(g, "/admin/settings", obj{"busy_wait_seconds": 0, "model_limits": obj{"other": obj{"max_concurrent": 1, "rpm": 1}}}), 200)
	next := &call{model: "other", image: true}
	if _, _, issue := g.acquire(context.Background(), next, nil); issue == nil || issue.Status != 429 {
		t.Fatal("enabling a cap ignored existing activity")
	}
	g.release(owner, first, nil)
	for attempt := 0; attempt < 2; attempt++ {
		selected, _, issue := g.acquire(context.Background(), next, nil)
		if issue != nil {
			t.Fatal("unused reservation consumed RPM", issue)
		}
		g.release(selected, next, localFailure(409, "changed", "stopped"))
	}
}

func TestModelRoutingMixedFailover(t *testing.T) {
	var posts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		if posts.Add(1) == 1 {
			w.WriteHeader(402)
			fmt.Fprint(w, `{"code":1000007}`)
			return
		}
		http.Error(w, "busy", 429)
	})
	configureChatFailover(t, g, true, 2)
	check(t, request(g, "/admin/settings", obj{"chat_failover_429_retries": 0}), 200)
	check(t, request(g, "/v1/chat/completions", sample), 429)
	if posts.Load() != 2 {
		t.Fatal("429 replay despite zero retry limit", posts.Load())
	}
}

func TestModelRoutingRetryDispatchGuard(t *testing.T) {
	for _, test := range []string{"heartbeat", "disabled", "limit"} {
		t.Run(test, func(t *testing.T) {
			g := localAccounts(t)
			g.cfg.Config.Failover = test != "disabled"
			if test == "limit" {
				g.cfg.Config.FailoverMaxRetries = 0
			}
			route, issue := g.route(g.accounts["one"])
			if issue != nil {
				t.Fatal(issue)
			}
			route.model = "sn-ok"
			route.inference = &call{excluded: []string{"previous"}, rateFailover: true, output: &streamOutput{sent: test == "heartbeat"}}
			_, issue = g.send(context.Background(), route, g.llm+"/chat/completions", "application/json", []byte(sample), nil)
			if issue == nil || issue.Code != "failover_stopped" || g.active != 0 || len(g.outbound) != 0 {
				t.Fatal("invalid retry dispatched or permit leaked", issue)
			}
		})
	}
}

func TestModelRoutingAliasCooldownAndDefaultRetries(t *testing.T) {
	var posts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		if posts.Add(1) < 3 {
			http.Error(w, "busy", 429)
			return
		}
		fmt.Fprint(w, complete)
	})
	for _, uid := range []string{"two", "three"} {
		if _, err := g.importOne(obj{"uid": uid, "access_token": uid}); err != nil {
			t.Fatal(err)
		}
	}
	check(t, request(g, "/admin/settings", obj{"model_aliases": obj{"alias": "other"}, "model_limits": obj{"alias": obj{"cooldown_seconds": 120}}, "chat_failover": true}), 200)
	before := time.Now().Unix()
	check(t, request(g, "/v1/chat/completions", strings.Replace(sample, "sn-ok", "alias", 1)), 200)
	if posts.Load() != 3 || g.accounts["one"].modelCooldowns["other"] < before+120 {
		t.Fatal("expected two retries and alias-specific cooldown")
	}
}

func TestModelRoutingScores(t *testing.T) {
	g := localAccounts(t)
	if _, err := g.importOne(obj{"uid": "two", "access_token": "second"}); err != nil {
		t.Fatal(err)
	}
	one, two := g.accounts["one"], g.accounts["two"]
	first := func(reason string, want *account) {
		t.Helper()
		got := g.candidates("session", "SN-OK-P")
		if len(got) == 0 || got[0] != want {
			t.Fatalf("%s: want %s first", reason, want.UID)
		}
	}
	now := time.Now()
	first("UID", one)
	one.lastUsed = now
	first("least recently used", two)
	one.picks, two.picks, one.Weight = 3, 2, 2
	first("weight", one)
	one.Balance, two.Balance = obj{"available_points": 10}, obj{"available_points": 90}
	first("credit adjusted weight", two)
	two.recent429 = []time.Time{now.Add(-time.Minute)}
	first("recent limits", one)
	two.recent429 = []time.Time{now.Add(-11 * time.Minute)}
	first("old limits expire", two)
	one.picks, one.Balance, two.Balance = 0, obj{"available_points": 0}, nil
	first("unknown ahead of empty", two)
	one.Concurrent, one.busy, two.Concurrent, two.busy = 10, 2, 2, 1
	first("relative load", one)
	g.sticky["session"] = affinity{uid: "two", until: now.Add(time.Hour)}
	first("sticky", two)
	two.busy = 2
	first("saturated sticky", one)
	two.busy = 0
	two.modelCooldowns = map[string]int64{"sn-ok": now.Unix() + 60}
	if got := g.candidates("session", "SN-OK-P"); len(got) != 1 || got[0] != one || g.candidates("session", "other")[0] != two {
		t.Fatal("sticky ignored model-specific availability")
	}
}

func TestModelRoutingConcurrency(t *testing.T) {
	g := localAccounts(t)
	if _, err := g.importOne(obj{"uid": "two", "access_token": "second"}); err != nil {
		t.Fatal(err)
	}
	for _, account := range g.accounts {
		account.models = map[string]obj{"other-p": {"id": "other-p"}, "sn-ok": {"id": "sn-ok"}}
		account.fetched = time.Now()
	}
	g.cfg.Config.Busy = 0
	g.cfg.Config.ModelLimits = map[string]ModelLimit{"other": {MaxConcurrent: 1, RPM: 2}}
	ctx := context.Background()
	first := &call{model: "other"}
	owner, _, issue := g.acquire(ctx, first, nil)
	if issue != nil {
		t.Fatal(issue)
	}
	second := &call{model: "OTHER-P"}
	if _, _, issue := g.acquire(ctx, second, nil); issue == nil || issue.Status != 429 {
		t.Fatal("different account exceeded shared model cap", issue)
	}
	other := &call{model: "sn-ok"}
	free, _, issue := g.acquire(ctx, other, nil)
	if issue != nil {
		t.Fatal(issue)
	}
	g.release(free, other, nil)
	g.cfg.Config.Busy = 2
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	done := make(chan *problem, 1)
	go func() {
		selected, _, issue := g.acquire(ctx, second, nil)
		if issue == nil {
			g.release(selected, second, nil)
		}
		done <- issue
	}()
	var waiting chan struct{}
	for waiting == nil && ctx.Err() == nil {
		g.mu.Lock()
		waiting = g.capacityChanged
		g.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
	g.release(owner, first, nil)
	select {
	case <-waiting:
	default:
		t.Fatal("release did not signal capacity")
	}
	if issue := <-done; issue != nil {
		t.Fatal(issue)
	}
	if _, _, issue := g.acquire(ctx, second, nil); issue == nil || issue.Code != "model_rpm" || issue.Wait < 55 {
		t.Fatal("missing RPM limit", issue)
	}
	usage := g.modelUsage["other"]
	usage.starts[0] = time.Now().Add(-time.Minute)
	selected, _, issue := g.acquire(ctx, second, nil)
	if issue != nil {
		t.Fatal("expired RPM sample still counted", issue)
	}
	check(t, request(g, "/admin/settings", obj{"model_limits": obj{}}), 200)
	g.release(selected, second, localFailure(409, "changed", "stopped"))
	if usage.inflight != 0 || len(g.modelUsage) != 0 {
		t.Fatal("removing a live limit leaked capacity")
	}
}

func TestModelRoutingClearCooldown(t *testing.T) {
	g := localAccounts(t)
	account := g.accounts["one"]
	now := time.Now()
	until := now.Unix() + 60
	account.modelCooldowns = map[string]int64{"sn-ok": until, "other": until, "expired": now.Unix() - 1}
	account.recent429 = []time.Time{now.Add(-11 * time.Minute), now}
	account.RateUntil, account.Until, account.Hold = until, until, "review"
	state := routingAccount(t, g)
	if len(object(state["model_cooldowns"])) != 2 || number(state["recent_429"]) != 1 {
		t.Fatal("unexpected health state", state)
	}
	const path = "/admin/accounts/clear-model-cooldown"
	check(t, request(g, path, obj{"uid": "one", "model": nil}), 400)
	check(t, request(g, path, obj{"uid": "one", "model": "SN-OK-P"}), 200)
	if account.modelCooldowns["sn-ok"] != 0 || account.modelCooldowns["other"] != until {
		t.Fatal("wrong cooldown cleared")
	}
	check(t, request(g, path, obj{"uid": "one", "model": ""}), 200)
	if len(account.modelCooldowns) != 0 || account.Hold != "review" || account.RateUntil != until || account.Until != until || len(account.recent429) != 1 {
		t.Fatal("clearing model cooldowns changed account protection")
	}
}

func TestModelRoutingCooldown(t *testing.T) {
	var posts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		if posts.Add(1) == 2 {
			fmt.Fprint(w, complete)
			return
		}
		w.Header().Set("Retry-After", "80")
		w.WriteHeader(429)
		fmt.Fprint(w, `{"code":200113}`)
	})
	const path = "/v1/chat/completions"
	other := strings.Replace(sample, "sn-ok", "OTHER", 1)
	before := time.Now().Unix()
	check(t, request(g, path, other), 429)
	state := routingAccount(t, g)
	if number(state["rate_until"]) != 0 || number(state["cooldown_until"]) != 0 || number(state["recent_429"]) != 1 || int64(number(object(state["model_cooldowns"])["other"])) < before+80 {
		t.Fatal("first 429 must apply only to the resolved model", state)
	}
	blocked := request(g, path, strings.Replace(other, "OTHER", "other-p", 1))
	check(t, blocked, 429)
	if blocked.Header().Get("Retry-After") == "" || posts.Load() != 1 {
		t.Fatal("model cooldown was not enforced locally")
	}
	check(t, request(g, path, sample), 200)
	check(t, request(g, path, sample), 429)
	if g.accounts["one"].RateUntil != 0 {
		t.Fatal("success did not reset consecutive failures")
	}
	check(t, request(g, path, strings.Replace(sample, "sn-ok", defaultModel, 1)), 429)
	state = routingAccount(t, g)
	if int64(number(state["rate_until"])) < before+80 || number(state["cooldown_until"]) != number(state["rate_until"]) || number(state["recent_429"]) != 3 || len(object(state["model_cooldowns"])) != 3 {
		t.Fatal("second consecutive 429 must also cool the account", state)
	}
}

func TestModelRoutingDenied(t *testing.T) {
	for _, code := range []string{"200114", "200108", "200109", "policy_block"} {
		t.Run(code, func(t *testing.T) {
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == catalogPath {
					models(w)
					return
				}
				w.WriteHeader(403)
				fmt.Fprintf(w, `{"error":{"code":%q}}`, code)
			})
			before := time.Now().Unix()
			check(t, request(g, "/v1/chat/completions", sample), 403)
			state := routingAccount(t, g)
			if code == "200114" {
				if str(state["hold"]) != "" || int64(number(object(state["model_cooldowns"])["sn-ok"])) < before+1800 {
					t.Fatal("model denial should not suspend account", state)
				}
			} else if state["hold"] != "review" || state["reason"] != code {
				t.Fatal("account protection lost", state)
			}
		})
	}
}

func TestModelRoutingFailover(t *testing.T) {
	for _, test := range []struct {
		retries, status, count int
	}{{0, 429, 1}, {1, 429, 2}, {2, 200, 3}} {
		t.Run(fmt.Sprint(test.retries), func(t *testing.T) {
			var posts atomic.Int32
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == catalogPath {
					models(w)
					return
				}
				index := posts.Add(1)
				if index > 3 || bearer(r) != []string{"up-token", "second", "third"}[index-1] {
					t.Error("unexpected account or replay", index)
				}
				if index < 3 {
					http.Error(w, "busy", 429)
					return
				}
				fmt.Fprint(w, complete)
			})
			configureChatFailover(t, g, true, test.retries)
			start := time.Now()
			check(t, request(g, "/v1/chat/completions", sample), test.status)
			if int(posts.Load()) != test.count || g.usageRows[0]["attempts"] != test.count || time.Since(start) < time.Duration(test.count-1)*150*time.Millisecond {
				t.Fatal("unexpected attempts or missing backoff", posts.Load(), g.usageRows)
			}
		})
	}
}

func TestModelRoutingLimits(t *testing.T) {
	var posts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		posts.Add(1)
		fmt.Fprint(w, complete)
	})
	if _, err := g.importOne(obj{"uid": "two", "access_token": "token-two"}); err != nil {
		t.Fatal(err)
	}
	check(t, request(g, "/admin/settings", obj{"model_aliases": obj{"alias": "other"}, "model_limits": obj{"OTHER-P": obj{"rpm": 2}, "alias": obj{"rpm": 1}}}), 200)
	for _, test := range []struct {
		model  string
		status int
	}{{"alias", 200}, {"alias", 429}, {"other-p", 200}, {"other", 429}, {"sn-ok", 200}} {
		resp := request(g, "/v1/chat/completions", strings.Replace(sample, "sn-ok", test.model, 1))
		check(t, resp, test.status)
		if test.status == 429 && resp.Header().Get("Retry-After") == "" {
			t.Fatal("missing retry-after")
		}
	}
	if posts.Load() != 3 {
		t.Fatal("unexpected outbound posts", posts.Load())
	}
	for _, invalid := range []obj{{"model_denied_cooldown_seconds": -1}, {"model_denied_cooldown_seconds": 86401}, {"model_limits": obj{"other": obj{"rpm": -1}}}, {"model_limits": obj{"other": obj{"max_concurrent": -1}}}, {"model_limits": obj{"other": obj{"cooldown_seconds": -1}}}, {"model_limits": obj{"other": obj{"typo": 1}}}} {
		check(t, request(g, "/admin/settings", invalid), 400)
	}
	check(t, request(g, "/admin/settings", obj{"model_limits": nil, "model_denied_cooldown_seconds": 0}), 200)
	check(t, request(g, "/v1/chat/completions", strings.Replace(sample, "sn-ok", "other", 1)), 200)
}
