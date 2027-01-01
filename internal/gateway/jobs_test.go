package gateway

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func waitJobFinished(t *testing.T, g *gateway, id string) obj {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, item := range list(decoded(t, request(g, "/admin/jobs", nil))["jobs"]) {
			job := object(item)
			if str(job["id"]) == id && number(job["finished_at"]) > 0 {
				return job
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("job %s did not finish: %v", id, g.listJobs())
	return nil
}

func TestDrainJobsContinuesPastPerAccountBlocks(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprint(w, `{"data":{"available_points":42}}`)
	})
	for _, uid := range []string{"two", "three"} {
		if _, err := g.importOne(obj{"uid": uid, "access_token": "fixture-" + uid}); err != nil {
			t.Fatal(err)
		}
	}
	g.mu.Lock()
	g.accounts["one"].Hold = "review"
	g.accounts["two"].RateUntil = time.Now().Unix() + 120
	g.mu.Unlock()

	started := decoded(t, request(g, "/admin/jobs/start", obj{
		"action": "credits/refresh",
		"uids":   []string{"one", "two", "three"},
	}))
	job := waitJobFinished(t, g, str(object(started["job"])["id"]))
	if str(job["state"]) != "failed" {
		t.Fatalf("expected failed state with partial failures, got %v", job)
	}
	if skipped := list(job["skipped"]); len(skipped) != 0 {
		t.Fatalf("healthy account should not be skipped: %v", job)
	}
	results := list(job["results"])
	if len(results) != 3 {
		t.Fatalf("expected 3 results, got %v", results)
	}
	r0, r1, r2 := object(results[0]), object(results[1]), object(results[2])
	if str(r0["uid"]) != "one" || r0["ok"] != false || str(r0["error"]) != "review_required" {
		t.Fatalf("unexpected result[0]: %v", r0)
	}
	if str(r1["uid"]) != "two" || r1["ok"] != false || str(r1["error"]) != "upstream_limit" || number(r1["retry_after"]) <= 0 {
		t.Fatalf("unexpected result[1]: %v", r1)
	}
	if str(r2["uid"]) != "three" || r2["ok"] != true {
		t.Fatalf("unexpected result[2]: %v", r2)
	}
	if calls.Load() != 1 || number(g.accounts["three"].Balance["available_points"]) != 42 {
		t.Fatalf("expected 1 upstream call updating account three, calls=%d balance=%v", calls.Load(), g.accounts["three"].Balance)
	}
}

func TestDrainJobsProbeRecoverContinuesPastReviewHold(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprint(w, `{"data":{"available_points":99}}`)
	})
	if _, err := g.importOne(obj{"uid": "two", "access_token": "fixture-two"}); err != nil {
		t.Fatal(err)
	}
	g.mu.Lock()
	g.accounts["one"].Hold = "review"
	g.accounts["two"].Failures = 2
	g.accounts["two"].Reason = "upstream_error"
	g.mu.Unlock()

	started := decoded(t, request(g, "/admin/jobs/start", obj{
		"action": "probe-recover",
		"uids":   []string{"one", "two"},
	}))
	job := waitJobFinished(t, g, str(object(started["job"])["id"]))
	if len(list(job["skipped"])) != 0 {
		t.Fatalf("unexpected skipped accounts: %v", job)
	}
	results := list(job["results"])
	if len(results) != 2 || str(object(results[0])["error"]) != "review_required" || object(results[1])["ok"] != true {
		t.Fatalf("unexpected probe-recover results: %v", results)
	}
	if calls.Load() != 1 || g.accounts["two"].Failures != 0 || g.accounts["one"].Hold != "review" {
		t.Fatalf("expected two recovered and one still on review hold, calls=%d", calls.Load())
	}
}

func TestRunSelectedSingleVsMultiPerAccountBlocks(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprint(w, `{"data":{"available_points":77}}`)
	})
	for _, uid := range []string{"two", "three"} {
		if _, err := g.importOne(obj{"uid": uid, "access_token": "fixture-" + uid}); err != nil {
			t.Fatal(err)
		}
	}
	g.mu.Lock()
	g.accounts["one"].Hold = "review"
	g.accounts["two"].RateUntil = time.Now().Unix() + 120
	g.mu.Unlock()

	// Single-account calls keep their direct HTTP error codes.
	wReview := request(g, "/admin/credits/refresh", obj{"uid": "one"})
	if wReview.Code != 403 || !strings.Contains(wReview.Body.String(), "review_required") {
		t.Fatalf("expected 403 review_required, got %d %s", wReview.Code, wReview.Body.String())
	}
	wRate := request(g, "/admin/credits/refresh", obj{"uid": "two"})
	if wRate.Code != 429 || !strings.Contains(wRate.Body.String(), "upstream_limit") || wRate.Header().Get("Retry-After") == "" {
		t.Fatalf("expected 429 upstream_limit with Retry-After, got %d %s", wRate.Code, wRate.Body.String())
	}

	// Multi-account direct call continues past per-account local blocks.
	wBatch := request(g, "/admin/credits/refresh", obj{"uids": []string{"one", "two", "three"}})
	if wBatch.Code != 200 {
		t.Fatalf("expected 200 partial batch, got %d %s", wBatch.Code, wBatch.Body.String())
	}
	body := decoded(t, wBatch)
	results := list(body["results"])
	if body["ok"] != false || len(results) != 3 {
		t.Fatalf("unexpected batch body: %v", body)
	}
	if str(object(results[0])["error"]) != "review_required" ||
		str(object(results[1])["error"]) != "upstream_limit" ||
		number(object(results[1])["retry_after"]) <= 0 ||
		object(results[2])["ok"] != true {
		t.Fatalf("unexpected batch results: %v", results)
	}
	if calls.Load() != 1 || number(g.accounts["three"].Balance["available_points"]) != 77 {
		t.Fatalf("expected account three refreshed, calls=%d balance=%v", calls.Load(), g.accounts["three"].Balance)
	}
}

func TestDrainJobsStopsOnGlobalAndLiveUpstreamBlocks(t *testing.T) {
	t.Run("live_restricted_stops_then_review_continues", func(t *testing.T) {
		var calls atomic.Int32
		g := setup(t, func(w http.ResponseWriter, r *http.Request) {
			if calls.Add(1) == 1 {
				fmt.Fprint(w, `{"code":200109,"message":"restricted"}`)
				return
			}
			fmt.Fprint(w, `{"data":{"available_points":55}}`)
		})
		if _, err := g.importOne(obj{"uid": "two", "access_token": "fixture-two"}); err != nil {
			t.Fatal(err)
		}

		// Live upstream 200109 stops the current batch and skips "two".
		started := decoded(t, request(g, "/admin/jobs/start", obj{
			"action": "credits/refresh",
			"uids":   []string{"one", "two"},
		}))
		job1 := waitJobFinished(t, g, str(object(started["job"])["id"]))
		if str(job1["state"]) != "failed" || calls.Load() != 1 {
			t.Fatalf("expected batch stop on live 200109, calls=%d job=%v", calls.Load(), job1)
		}
		if skipped := list(job1["skipped"]); len(skipped) != 1 || str(skipped[0]) != "two" {
			t.Fatalf("expected two skipped on live 200109, got %v", job1)
		}
		if g.accounts["one"].Hold != "review" {
			t.Fatalf("expected account one on review hold, got %q", g.accounts["one"].Hold)
		}

		// Next batch sees "one" fail locally with review_required and continues to "two".
		started2 := decoded(t, request(g, "/admin/jobs/start", obj{
			"action": "credits/refresh",
			"uids":   []string{"one", "two"},
		}))
		job2 := waitJobFinished(t, g, str(object(started2["job"])["id"]))
		if len(list(job2["skipped"])) != 0 || calls.Load() != 2 {
			t.Fatalf("expected second batch to continue to two, calls=%d job=%v", calls.Load(), job2)
		}
		results := list(job2["results"])
		if len(results) != 2 || str(object(results[0])["error"]) != "review_required" || object(results[1])["ok"] != true {
			t.Fatalf("unexpected second job results: %v", results)
		}
		if number(g.accounts["two"].Balance["available_points"]) != 55 {
			t.Fatalf("expected two balance updated, got %v", g.accounts["two"].Balance)
		}
	})

	t.Run("global_rpm_stops_batch", func(t *testing.T) {
		var calls atomic.Int32
		g := setup(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			fmt.Fprint(w, `{"data":{"available_points":11}}`)
		})
		for _, uid := range []string{"two", "three"} {
			if _, err := g.importOne(obj{"uid": uid, "access_token": "fixture-" + uid}); err != nil {
				t.Fatal(err)
			}
		}
		check(t, request(g, "/admin/settings", obj{"global_rpm": 1}), 200)

		started := decoded(t, request(g, "/admin/jobs/start", obj{
			"action": "credits/refresh",
			"uids":   []string{"one", "two", "three"},
		}))
		job := waitJobFinished(t, g, str(object(started["job"])["id"]))
		if calls.Load() != 1 {
			t.Fatalf("expected 1 upstream call before global_rpm stop, got %d", calls.Load())
		}
		results := list(job["results"])
		if len(results) != 2 || object(results[0])["ok"] != true || str(object(results[1])["error"]) != "global_rpm" {
			t.Fatalf("unexpected results: %v", results)
		}
		if skipped := list(job["skipped"]); len(skipped) != 1 || str(skipped[0]) != "three" {
			t.Fatalf("expected three skipped on global_rpm, got %v", job)
		}
	})

	t.Run("outbound_stopped_mid_batch_stops_remaining", func(t *testing.T) {
		var calls atomic.Int32
		var g *gateway
		g = setup(t, func(w http.ResponseWriter, r *http.Request) {
			if calls.Add(1) == 1 {
				g.mu.Lock()
				g.cfg.Config.Stop = true
				g.mu.Unlock()
			}
			fmt.Fprint(w, `{"data":{"available_points":33}}`)
		})
		for _, uid := range []string{"two", "three"} {
			if _, err := g.importOne(obj{"uid": uid, "access_token": "fixture-" + uid}); err != nil {
				t.Fatal(err)
			}
		}

		started := decoded(t, request(g, "/admin/jobs/start", obj{
			"action": "credits/refresh",
			"uids":   []string{"one", "two", "three"},
		}))
		job := waitJobFinished(t, g, str(object(started["job"])["id"]))
		if calls.Load() != 1 {
			t.Fatalf("expected 1 upstream call before outbound_stopped, got %d", calls.Load())
		}
		results := list(job["results"])
		if len(results) != 2 || object(results[0])["ok"] != true || str(object(results[1])["error"]) != "outbound_stopped" {
			t.Fatalf("unexpected results: %v", results)
		}
		skipped := make([]string, 0, len(list(job["skipped"])))
		for _, s := range list(job["skipped"]) {
			skipped = append(skipped, str(s))
		}
		if !slices.Equal(skipped, []string{"three"}) {
			t.Fatalf("expected three skipped on outbound_stopped, got %v", skipped)
		}
	})
}
