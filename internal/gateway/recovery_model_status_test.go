package gateway

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func accountStateByUID(t *testing.T, g *gateway, uid string) obj {
	t.Helper()
	m := decoded(t, request(g, "/admin/state", nil))
	for _, raw := range list(m["accounts"]) {
		row := object(raw)
		if str(row["uid"]) == uid {
			return row
		}
	}
	t.Fatalf("account %s not found in state", uid)
	return nil
}

func TestCatalog200114CacheFallbackAndNoReview(t *testing.T) {
	var catalogHits atomic.Int32
	var deny atomic.Bool
	srv := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case catalogPath:
			catalogHits.Add(1)
			if deny.Load() {
				w.WriteHeader(403)
				fmt.Fprint(w, `{"error":{"code":200114,"message":"当前请求无权访问模型服务","type":"invalid_request_error"}}`)
				return
			}
			models(w)
		case chatPath:
			fmt.Fprint(w, complete)
		default:
			fmt.Fprint(w, `{"code":0,"data":{"available_points":500}}`)
		}
	})
	srv.cfg.Config.Heartbeat = 0
	srv.cfg.Config.Timeout = 5
	a := srv.accounts["one"]

	// Prime a valid catalog first.
	if _, p := srv.catalog(t.Context(), a, true); p != nil {
		t.Fatal(p)
	}
	primedHits := catalogHits.Load()
	deny.Store(true)
	// Make in-memory TTL stale so next non-force catalog call would normally refetch.
	srv.mu.Lock()
	a.fetched = time.Now().Add(-time.Hour)
	srv.mu.Unlock()

	// Non-force catalog fetch should fall back to cache without Hold=review.
	m, p := srv.catalog(t.Context(), a, false)
	if p != nil || len(m) == 0 {
		t.Fatalf("expected cached catalog fallback, got len=%d p=%v", len(m), p)
	}
	if a.Hold != "" {
		t.Fatalf("catalog 200114 must not put account into review, got Hold=%q Reason=%q", a.Hold, a.Reason)
	}
	if a.catalogDeniedUntil <= time.Now().Unix() {
		t.Fatalf("expected catalog denial backoff timestamp to be set")
	}

	// Subsequent non-force fetch within backoff must not hit upstream again.
	afterFallbackHits := catalogHits.Load()
	if _, p := srv.catalog(t.Context(), a, false); p != nil {
		t.Fatal(p)
	}
	if catalogHits.Load() != afterFallbackHits {
		t.Fatalf("catalog backoff ignored: extra upstream hits, before=%d after=%d", afterFallbackHits, catalogHits.Load())
	}
	_ = primedHits

	// Chat inference continues working from cached catalog.
	w := request(srv, "/v1/chat/completions", sample)
	if w.Code != 200 {
		t.Fatalf("chat should still work from cached catalog during 200114 catalog denial: HTTP %d body=%s", w.Code, w.Body.String())
	}

	// Admin model catalog view records fallback source and reason 200114.
	adminModels := decoded(t, request(srv, "/admin/models", nil))
	catalogs := object(adminModels["catalogs"])
	entry := object(catalogs["one"])
	if str(entry["source"]) != "model_denied_cache" || str(entry["reason"]) != "200114" {
		t.Fatalf("expected catalog source=model_denied_cache reason=200114, got %+v (all=%+v)", entry, catalogs)
	}

	// Force refresh while still denied also falls back to cache without review.
	if _, p := srv.catalog(t.Context(), a, true); p != nil {
		t.Fatalf("force catalog refresh during 200114 should still serve cached fallback, got %v", p)
	}
	if a.Hold != "" {
		t.Fatalf("force catalog 200114 put account into review: %q", a.Hold)
	}
}

func TestCatalog200114NoCacheTriesOtherAccounts(t *testing.T) {
	srv := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case catalogPath:
			if r.Header.Get("Authorization") == "Bearer up-token" {
				w.WriteHeader(403)
				fmt.Fprint(w, `{"error":{"code":200114,"message":"当前请求无权访问模型服务"}}`)
				return
			}
			models(w)
		case chatPath:
			fmt.Fprint(w, complete)
		default:
			fmt.Fprint(w, `{"code":0,"data":{"available_points":500}}`)
		}
	})
	srv.cfg.Config.Heartbeat = 0
	srv.cfg.Config.Timeout = 5
	if _, err := srv.importOne(obj{"uid": "two", "access_token": "up-token-2"}); err != nil {
		t.Fatal(err)
	}
	// Account "one" has no cached catalog and gets 200114; account "two" serves model.
	w := request(srv, "/v1/chat/completions", sample)
	if w.Code != 200 {
		t.Fatalf("expected request to route to second account instead of failing on first account's catalog 200114: HTTP %d body=%s", w.Code, w.Body.String())
	}
	if a1 := srv.accounts["one"]; a1.Hold != "" {
		t.Fatalf("account one was put into hold=%q from catalog 200114", a1.Hold)
	}
}

func TestBatchJobContinuesAfterLocalBlocks(t *testing.T) {
	var balTwo, balThree atomic.Int32
	srv := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("Authorization") {
		case "Bearer up-token-2":
			balTwo.Add(1)
		case "Bearer up-token-3":
			balThree.Add(1)
		}
		fmt.Fprint(w, `{"code":0,"data":{"available_points":100}}`)
	})
	_, _ = srv.importOne(obj{"uid": "two", "access_token": "up-token-2"})
	_, _ = srv.importOne(obj{"uid": "three", "access_token": "up-token-3"})

	// Subtest A: first account is Hold=review -> probe-recover returns local review_required,
	// must not abort the remaining probe-recover targets.
	srv.mu.Lock()
	d := srv.accounts["one"].Account
	d.Hold, d.Reason = "review", "200109"
	srv.accounts["one"].Account = d
	for _, uid := range []string{"two", "three"} {
		ac := srv.accounts[uid]
		ad := ac.Account
		ad.Hold = "credits"
		ac.Account = ad
	}
	srv.mu.Unlock()

	res, err := srv.startJob(obj{"action": "probe-recover", "uids": []any{"one", "two", "three"}})
	if err != nil {
		t.Fatal(err)
	}
	jobID := res["job"].(adminJob).ID
	waitJob := func() (string, []obj, []string) {
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			srv.jobs.mu.Lock()
			var j *adminJob
			for _, cand := range srv.jobs.history {
				if cand.ID == jobID {
					j = cand
					break
				}
			}
			if j != nil && j.Finished > 0 {
				outState := j.State
				outRes := append([]obj(nil), j.Results...)
				outSkip := append([]string(nil), j.Skipped...)
				srv.jobs.mu.Unlock()
				return outState, outRes, outSkip
			}
			srv.jobs.mu.Unlock()
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("job did not finish")
		return "", nil, nil
	}
	_, results, skipped := waitJob()
	if len(results) != 3 || len(skipped) != 0 {
		t.Fatalf("review_required aborted batch: results=%+v skipped=%+v", results, skipped)
	}
	if balTwo.Load() == 0 || balThree.Load() == 0 {
		t.Fatalf("remaining accounts were not probed: two=%d three=%d", balTwo.Load(), balThree.Load())
	}
	if srv.accounts["one"].Hold != "review" || srv.accounts["two"].Hold != "" || srv.accounts["three"].Hold != "" {
		t.Fatalf("unexpected hold states after batch probe: one=%q two=%q three=%q", srv.accounts["one"].Hold, srv.accounts["two"].Hold, srv.accounts["three"].Hold)
	}

	// Subtest B: first account only has local RateUntil (local 429 upstream_limit) ->
	// credits/refresh batch must still process accounts two and three.
	srv.mu.Lock()
	srv.accounts["one"].RateUntil = time.Now().Unix() + 600
	srv.mu.Unlock()
	balTwoBefore, balThreeBefore := balTwo.Load(), balThree.Load()
	res2, err := srv.startJob(obj{"action": "credits/refresh", "uids": []any{"one", "two", "three"}})
	if err != nil {
		t.Fatal(err)
	}
	jobID = res2["job"].(adminJob).ID
	_, results2, skipped2 := waitJob()
	if len(results2) != 3 || len(skipped2) != 0 {
		t.Fatalf("local cooldown 429 aborted batch: results=%+v skipped=%+v", results2, skipped2)
	}
	if balTwo.Load() <= balTwoBefore || balThree.Load() <= balThreeBefore {
		t.Fatalf("local cooldown on first account prevented others from refreshing: two delta=%d three delta=%d", balTwo.Load()-balTwoBefore, balThree.Load()-balThreeBefore)
	}
}

func TestModelCooldownReasonAndLabelFields(t *testing.T) {
	srv := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case catalogPath:
			models(w)
		default:
			w.WriteHeader(429)
			fmt.Fprint(w, `{"code":200113,"message":"rate limit"}`)
		}
	})
	srv.cfg.Config.Heartbeat = 0
	srv.cfg.Config.Timeout = 5

	// 429 on resolved model other (resolved from other-p or other alias).
	w := request(srv, "/v1/chat/completions", strings.Replace(sample, "sn-ok", "other-p", 1))
	if w.Code != 429 {
		t.Fatalf("expected 429 from mock, got %d", w.Code)
	}
	st := accountStateByUID(t, srv, "one")
	reasons := object(st["model_cooldown_reasons"])
	labels := object(st["model_cooldown_labels"])
	if str(reasons["other"]) != "429" {
		t.Fatalf("expected model_cooldown_reasons[other]='429', got %+v", reasons)
	}
	if str(labels["other"]) == "" {
		t.Fatalf("expected non-empty model_cooldown_labels[other], got %+v", labels)
	}

	// 200114 denial on sn-ok -> reason should be 200114.
	srv2 := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		w.WriteHeader(403)
		fmt.Fprint(w, `{"error":{"code":200114,"message":"当前请求无权访问模型服务"}}`)
	})
	srv2.cfg.Config.ModelDeniedCooldown = 1800
	srv2.cfg.Config.Heartbeat = 0
	request(srv2, "/v1/chat/completions", sample)
	st2 := accountStateByUID(t, srv2, "one")
	if str(object(st2["model_cooldown_reasons"])["sn-ok"]) != "200114" {
		t.Fatalf("expected model_cooldown_reasons[sn-ok]='200114', got %+v", st2["model_cooldown_reasons"])
	}

	// Clearing cooldowns clears metadata maps too.
	check(t, request(srv, "/admin/accounts/clear-model-cooldown", obj{"uid": "one", "model": "other-p"}), 200)
	stAfter := accountStateByUID(t, srv, "one")
	if len(object(stAfter["model_cooldowns"])) != 0 || len(object(stAfter["model_cooldown_reasons"])) != 0 || len(object(stAfter["model_cooldown_labels"])) != 0 {
		t.Fatalf("clear-model-cooldown left metadata behind: %+v", stAfter["model_cooldown_reasons"])
	}
}

func TestProbeBlockReasonExposedAndHardCapKept(t *testing.T) {
	srv := localAccounts(t)
	srv.cfg.Config.RecoveryMaxAuthAttempts = 3
	srv.mu.Lock()
	a := srv.accounts["one"]
	d := a.Account
	d.Hold, d.Reason, d.Refresh = "login", "auth", "rt-valid"
	a.Account = d
	a.recoveryAttempts = 3
	srv.mu.Unlock()

	st := accountStateByUID(t, srv, "one")
	if st["can_probe_recover"] != false || str(st["probe_block_reason"]) != "recovery_exhausted" {
		t.Fatalf("expected recovery_exhausted probe_block_reason with hard cap kept, got can=%v reason=%v", st["can_probe_recover"], st["probe_block_reason"])
	}

	// review account reports review_required block reason.
	srv.mu.Lock()
	d2 := a.Account
	d2.Hold, d2.Reason = "review", "200109"
	a.Account = d2
	srv.mu.Unlock()
	st2 := accountStateByUID(t, srv, "one")
	if str(st2["probe_block_reason"]) != "review_required" {
		t.Fatalf("expected review_required probe_block_reason, got %v", st2["probe_block_reason"])
	}
}
func TestCatalogPolicyBlockStillProtected(t *testing.T) {
	srv := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			w.WriteHeader(403)
			fmt.Fprint(w, `{"code":200114,"error":{"code":"policy_block"},"message":"account has been suspended"}`)
			return
		}
		fmt.Fprint(w, `{"code":0,"data":{"available_points":500}}`)
	})
	_, p := srv.catalog(t.Context(), srv.accounts["one"], true)
	a := srv.accounts["one"]
	if p == nil || a.Hold != "review" {
		t.Fatalf("explicit policy_block on catalog must still hold account for review: p=%+v hold=%q", p, a.Hold)
	}
}
