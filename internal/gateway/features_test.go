package gateway

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestJSONStreamConversion(t *testing.T) {
	var posts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if posts.Add(1) == 1 {
			fmt.Fprint(w, `{"model":"actual","choices":[{"message":{"role":"assistant","tool_calls":[{"id":"call","function":{"name":"lookup","arguments":"{}"}}]},"finish_reason":"tool_calls"},{"message":{"content":"world","provider_specific_fields":{"key":1}},"finish_reason":"stop"}],"usage":{"total_tokens":6,"private":"secret"}}`)
		} else {
			fmt.Fprint(w, complete)
		}
	})
	check(t, request(g, "/admin/settings", obj{"json_stream_fallback": true}), 200)
	body := strings.Replace(sample, "{", `{"stream":true,"n":2,`, 1)
	w := request(g, "/v1/chat/completions", body)
	out := check(t, w, 200)
	for _, s := range []string{`"object":"chat.completion.chunk"`, `"index":1`, `"delta":`, `"arguments":"{}"`, `"provider_specific_fields"`, `"total_tokens":6`, "data: [DONE]"} {
		if !strings.Contains(out, s) {
			t.Fatalf("lost %s: %s", s, out)
		}
	}
	if strings.Contains(out, `"message":`) || posts.Load() != 1 {
		t.Fatal(out)
	}
	id := w.Header().Get("X-Request-ID")
	log := check(t, request(g, "/admin/usage", nil), 200)
	audit := check(t, request(g, "/admin/audit", nil), 200)
	if id == "" || !strings.Contains(log, id) || !strings.Contains(audit, id) || strings.Contains(log, "secret") {
		t.Fatal(log, audit)
	}
	check(t, request(g, "/v1/chat/completions", body), 502)
	if posts.Load() != 2 {
		t.Fatal("unexpected retry")
	}
}

func TestHistoricalTools(t *testing.T) {
	call := func(id string) obj {
		return obj{"role": "assistant", "tool_calls": []any{obj{"id": id, "type": "function", "function": obj{"name": "lookup", "arguments": "{}"}}}}
	}
	reply := func(id string) obj { return obj{"role": "tool", "tool_call_id": id, "content": "result"} }
	m := obj{"messages": []any{call("x"), call("y"), reply("y"), reply("x")}}
	if p := normalizeToolHistory(m); p != nil || len(list(m["messages"])) != 3 || len(list(object(list(m["messages"])[0])["tool_calls"])) != 2 {
		t.Fatal(m, p)
	}
	for _, history := range [][]any{{reply("x")}, {call("a")}, {call(""), reply("")}, {call("a"), reply("b")}, {call("a"), call("a"), reply("a")}, {call("x"), obj{"role": "user", "content": "query"}, reply("x")}} {
		if p := normalizeToolHistory(obj{"messages": history}); p == nil || p.Status != 400 {
			t.Fatal(history)
		}
	}
}

func TestChatFailoverBoundary(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
		on     bool
		on5xx  bool
		want   int
	}{
		{402, "1000007", true, false, 200},
		{402, "1000007", false, true, 402},
		{402, "unknown", true, true, 402},
		{403, "200109", true, true, 403},
		{429, "200103", false, true, 429},
		{429, "200103", true, true, 200},
		{503, "200905", false, true, 502},
		{503, "200905", true, false, 502},
		{503, "200905", true, true, 200},
		{500, "unknown", true, false, 500},
		{500, "unknown", true, true, 200},
		{504, "unknown", true, false, 504},
		{504, "unknown", true, true, 200},
		{503, "200103", true, true, 429},
		{503, "200109", true, true, 403},
		{503, "100041", true, true, 400},
		{403, "200905", true, true, 502},
		{401, "200905", true, true, 502},
	} {
		t.Run(fmt.Sprint(tc), func(t *testing.T) {
			var posts atomic.Int32
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == catalogPath {
					models(w)
					return
				}
				if posts.Add(1) == 1 {
					w.WriteHeader(tc.status)
					fmt.Fprintf(w, `{"error":{"code":%q}}`, tc.code)
					return
				}
				if bearer(r) != "other" {
					t.Error("same account")
				}
				fmt.Fprint(w, complete)
			})
			if _, err := g.importOne(obj{"uid": "two", "access_token": "other"}); err != nil {
				t.Fatal(err)
			}
			g.cfg.Config.Failover = tc.on
			g.cfg.Config.Failover5xx = tc.on5xx
			check(t, request(g, "/v1/chat/completions", sample), tc.want)
			want := int32(1)
			if tc.want == 200 {
				want = 2
			}
			if posts.Load() != want || g.inflight != 0 || g.accounts["one"].busy != 0 || g.accounts["two"].busy != 0 {
				t.Fatal(posts.Load())
			}
			if want == 2 {
				log := check(t, request(g, "/admin/usage", nil), 200)
				if !strings.Contains(log, `"upstream_posts":2`) || !strings.Contains(log, `"previous_account":"one"`) {
					t.Fatal(log)
				}
				a := g.accounts["one"]
				if tc.status == 402 && a.Hold != "credits" || tc.status >= 500 && (a.Hold != "" || a.Failures != 1) {
					t.Fatalf("unexpected failure state: hold=%q failures=%d", a.Hold, a.Failures)
				}
			}
		})
	}
}
func TestJobCancellationAndStop(t *testing.T) {
	started := make(chan struct{})
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
			t.Error("not cancelled")
		}
	})
	check(t, request(g, "/admin/jobs/start", obj{"uid": "one", "action": "delete"}), 400)
	job := obj{"uid": "one", "action": "test"}
	check(t, request(g, "/admin/jobs/start", job), 200)
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("no job")
	}
	id := object(decoded(t, request(g, "/admin/jobs/start", job))["job"])["id"]
	check(t, request(g, "/admin/jobs/cancel", obj{"id": id}), 200)
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": true}), 200)
	check(t, request(g, "/admin/jobs/start", job), 503)
	for until := time.Now().Add(3 * time.Second); time.Now().Before(until); {
		log := check(t, request(g, "/admin/jobs", nil), 200)
		if strings.Count(log, `"state":"cancelled"`) == 2 {
			if strings.Contains(log, "up-token") || calls.Load() != 1 {
				t.Fatal(log)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(g.listJobs())
}

func TestRecentBillCache(t *testing.T) {
	var bills atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/bills") {
			if bills.Add(1) > 1 {
				http.Error(w, "unavailable", 503)
				return
			}
			fmt.Fprint(w, `{"data":{"items":[{"points":8},{"points":-2},{"points":1,"type":"expense"}]}}`)
		} else {
			fmt.Fprint(w, `{"data":{"available_points":0}}`)
		}
	})
	query := func() obj { return decoded(t, request(g, "/admin/accounts/credits", obj{"uid": "one"})) }
	first := query()
	if number(object(first["bills_summary"])["net"]) != 5 || first["bills_cached"] != false {
		t.Fatal(first)
	}
	g2, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	g = g2
	g.password = "admin"
	if v := query(); v["bills_cached"] != true || bills.Load() != 1 {
		t.Fatal(v)
	}
	a := g.accounts["one"]
	s := g.snapshot("one", "bills", g.cacheKeyLocked(a))
	s.At -= 700
	g.saveSnapshot("one", "bills", s)
	if v := query(); v["bills_stale"] != true || bills.Load() != 2 || v["bills_summary"] == nil {
		t.Fatal(v)
	}
}
func TestActivityDrawSafety(t *testing.T) {
	for _, success := range []bool{true, false} {
		t.Run(fmt.Sprint(success), func(t *testing.T) {
			var posts, requests atomic.Int32
			var checked atomic.Bool
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if bearer(r) != "up-token" {
					t.Error("missing authorization")
				}
				requests.Add(1)
				switch r.URL.Path {
				case activityPath + "/checkin/calendar":
					st := "unchecked"
					if checked.Load() {
						st = "checked_auto"
					}
					fmt.Fprintf(w, `{"biz_code":"success","data":{"cycles":[{"days":[{"date":%q,"status":%q}]}]}}`, time.Now().In(beijing).Format(time.DateOnly), st)
				case activityPath + "/me/assets":
					fmt.Fprint(w, `{"biz_code":"success","data":{"draw_count":3,"total_checkin_days":2}}`)
				case activityPath + "/lottery/draw":
					b, _ := io.ReadAll(r.Body)
					var m obj
					if r.Method != "POST" || decode(b, &m) != nil || len(str(m["request_id"])) != 36 {
						t.Error("invalid order")
					}
					posts.Add(1)
					if !success {
						http.Error(w, "unknown", 503)
						return
					}
					fmt.Fprint(w, `{"biz_code":"success","data":{"prize_name":"fixture","redeem_code":"secret","draw_count":2}}`)
				default:
					t.Error(r.URL.Path)
				}
			})
			uid := obj{"uid": "one"}
			check(t, request(g, "/admin/activity/check", uid), 400)
			check(t, request(g, "/admin/settings", obj{"activity_uid": "one", "activity_auto_draw": true}), 200)
			out := check(t, request(g, "/admin/activity/check", uid), 200)
			if !strings.Contains(out, "manual_required") || posts.Load() != 0 {
				t.Fatal(out)
			}
			checked.Store(true)
			want := 503
			if success {
				want = 200
			}
			check(t, request(g, "/admin/activity/check", uid), want)
			next, err := newGateway(g.dir)
			if err != nil {
				t.Fatal(err)
			}
			next.password = "admin"
			out = check(t, request(next, "/admin/activity/check", uid), 200)
			if posts.Load() != 1 || strings.Contains(out, "secret") {
				t.Fatal(out, posts.Load())
			}
			d, err := next.lastDraw("one")
			if err != nil || success != (d.State == "confirmed") {
				t.Fatal(d, err)
			}
			if !success {
				check(t, request(next, "/admin/activity/resolve", uid), 400)
				check(t, request(next, "/admin/activity/resolve", obj{"uid": "one", "request_id": d.Request, "confirm": true}), 200)
				check(t, request(next, "/admin/activity/check", uid), 200)
				if posts.Load() != 1 {
					t.Fatal("replayed reviewed draw")
				}
			}
			check(t, request(next, "/admin/settings", obj{"outbound_stopped": true}), 200)
			before := requests.Load()
			check(t, request(next, "/admin/activity/check", uid), 503)
			if requests.Load() != before {
				t.Fatal("ignored stop")
			}
		})
	}
}
func TestRotationUnknownAndReauthorization(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusTemporaryRedirect)
		fmt.Fprint(w, `{"data":{"access_token":"bad"}}`)
	})
	a := g.accounts["one"]
	a.Exp = time.Now().Unix() + 100
	if p := g.token(context.Background(), a, ""); p != nil || a.Access != "up-token" || a.pending == "" {
		t.Fatal(p)
	}
	if p := g.token(context.Background(), a, a.Access); p == nil || p.Code != "refresh_uncertain" || calls.Load() != 1 {
		t.Fatal(p)
	}
	if _, err := g.importOne(obj{"uid": "one", "access_token": "updated", "refresh_token": "other"}); err != nil || a.pending != "" {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(g.path("one")); err != nil || strings.Contains(string(b), "refresh_uncertain") {
		t.Fatal("pending marker not cleared")
	}
}

func TestUncertainRefreshDoesNotReuseRejectedAccess(t *testing.T) {
	var hits atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Error(w, "failed", 503)
	})
	a := g.accounts["one"]
	a.Exp = time.Now().Unix() + 7200
	if p := g.token(context.Background(), a, a.Access); p == nil || p.Status != 503 {
		t.Fatal(p)
	}
	if _, err := g.importOne(obj{"uid": "one", "access_token": "up-token", "refresh_token": "rotating"}); err != nil {
		t.Fatal(err)
	}
	next, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	if p := next.token(context.Background(), next.accounts["one"], ""); p == nil || p.Code != "refresh_uncertain" || hits.Load() != 1 {
		t.Fatal(p, hits.Load())
	}
}

func TestDialFailureCanRetryRefresh(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":{"access_token":"ok","refresh_token":"replacement"}}`)
	})
	a := g.accounts["one"]
	a.Exp = 1
	g.clients[""] = &http.Client{Transport: reviewTransport(func(r *http.Request) (*http.Response, error) {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: io.ErrClosedPipe}
	})}
	if p := g.token(context.Background(), a, ""); p == nil || !p.unsent || a.pending != "" {
		t.Fatal(p, a.pending)
	}
	delete(g.clients, "")
	if p := g.token(context.Background(), a, ""); p != nil || a.Access != "ok" {
		t.Fatal(p)
	}
}

func TestJobPartialProgress(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			fmt.Fprint(w, `{"data":{"available_points":10}}`)
			return
		}
		w.Header().Set("Retry-After", "70")
		http.Error(w, "limited", 429)
	})
	for _, uid := range []string{"two", "three"} {
		if _, err := g.importOne(obj{"uid": uid, "access_token": "fixture-" + uid}); err != nil {
			t.Fatal(err)
		}
	}
	check(t, request(g, "/admin/jobs/start", obj{"action": "credits/refresh", "uids": []string{"one", "two", "three"}}), 200)
	for until := time.Now().Add(3 * time.Second); time.Now().Before(until); {
		log := check(t, request(g, "/admin/jobs", nil), 200)
		if strings.Contains(log, `"state":"failed"`) {
			if calls.Load() != 2 || !strings.Contains(log, `"retry_after":70`) || strings.Contains(log, "available_points") || !strings.Contains(log, `"skipped":["three"]`) {
				t.Fatal(log)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(g.listJobs())
}

func TestSettingsStrictAndActivityScope(t *testing.T) {
	g := localAccounts(t)
	if _, err := g.importOne(obj{"uid": "second-person", "access_token": "different"}); err != nil {
		t.Fatal(err)
	}
	check(t, request(g, "/admin/settings", obj{"activity_uid": "one", "activity_auto_draw": true}), 200)
	check(t, request(g, "/admin/settings", obj{"activity_uid": "second-person"}), 200)
	if g.config().AutoDraw {
		t.Fatal("draw permission carried over")
	}
	before := string(encode(g.cfg))
	for _, v := range []obj{
		{"raccoon": obj{"enabled": false, "unknown": true}},
		{"raccoon": obj{"enabled": nil}},
		{"raccoon": obj{}, "typo": true},
		{"proxy_slots": []obj{{"max_account": 2}}},
		{"proxy_slots": nil},
		{"activity_uid": "not-present"},
	} {
		check(t, request(g, "/admin/settings", v), 400)
	}
	for _, v := range []obj{{"max_attempts": 1.25}, {"enabled": "false"}, {"project": 0}} {
		check(t, request(g, "/admin/feihu/settings", v), 400)
	}
	next, err := newGateway(g.dir)
	if err != nil || string(encode(g.cfg)) != before || string(encode(next.cfg)) != before {
		t.Fatal("invalid partial update", err)
	}
}

func TestCatalogSnapshotIdentityBoundary(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { calls.Add(1); models(w) })
	check(t, request(g, "/admin/models", nil), 200)
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": true}), 200)
	if _, err := g.importOne(obj{"uid": "one", "access_token": "changed"}); err != nil {
		t.Fatal(err)
	}
	check(t, request(g, "/admin/models", nil), 503)
	if calls.Load() != 1 {
		t.Fatal("outbound during stop")
	}
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": false}), 200)
	check(t, request(g, "/admin/models", nil), 200)
	if calls.Load() != 2 {
		t.Fatal("did not revalidate")
	}
}

func TestUsageStreamErrorAndRestart(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"private text\"}}]}\n\n")
	})
	w := request(g, "/v1/chat/completions", strings.Replace(sample, "{", `{"stream":true,`, 1))
	check(t, w, 200)
	check(t, request(g, "/v1/chat/completions", "{"), 400)
	next, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	log := string(encode(next.usage("10")))
	for _, s := range []string{`"http_status":200`, `"status":502`, `"upstream_status":200`, `"local_rejections":1`, `"upstream_posts":1`, w.Header().Get("X-Request-ID")} {
		if !strings.Contains(log, s) || strings.Contains(log, "private text") {
			t.Fatal(log, s)
		}
	}
}

func TestUsageHandlerLimit(t *testing.T) {
	g := localAccounts(t)
	for i := 0; i < cap(g.handlers); i++ {
		g.handlers <- struct{}{}
	}
	w := request(g, "/v1/chat/completions", sample)
	if w.Code != 503 || w.Header().Get("X-Request-ID") == "" || object(g.usage("1")["summary"])["local_rejections"] != 1 {
		t.Fatal(w.Code, g.usage("1"))
	}
}

func TestChatDialFailureOneLiveSubmission(t *testing.T) {
	var posts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		posts.Add(1)
		if bearer(r) != "other" {
			t.Error("unexpected account")
		}
		fmt.Fprint(w, complete)
	})
	if _, err := g.importOne(obj{"uid": "two", "access_token": "other"}); err != nil {
		t.Fatal(err)
	}
	g.cfg.Config.Failover = true
	g.clients[""] = &http.Client{Transport: reviewTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == chatPath && bearer(r) == "up-token" {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: io.ErrClosedPipe}
		}
		return http.DefaultTransport.RoundTrip(r)
	})}
	check(t, request(g, "/v1/chat/completions", sample), 200)
	log := check(t, request(g, "/admin/usage", nil), 200)
	if posts.Load() != 1 || !strings.Contains(log, `"attempts":2`) || !strings.Contains(log, `"upstream_posts":1`) {
		t.Fatal(log)
	}
}
