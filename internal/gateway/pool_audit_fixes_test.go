package gateway

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPoolBalanceSnapshots(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, req *http.Request) {
		if calls.Add(1) == 1 {
			fmt.Fprint(w, `{"data":{"available_points":12}}`)
			return
		}
		http.Error(w, "unavailable", 503)
	})
	acct := g.accounts["one"]
	g.cfg.Config.BalanceCacheTTLSeconds = 60
	for _, source := range []string{"fresh", "ttl", "failure", "backoff"} {
		if source == "failure" {
			g.cfg.Config.BalanceCacheTTLSeconds = 0
		}
		balance, issue := g.balance(context.Background(), acct)
		if issue != nil || number(balance["available_points"]) != 12 {
			t.Fatal(source, balance, issue)
		}
		balance["caller"] = source
		if acct.Balance["caller"] != nil {
			t.Errorf("%s returned the account map", source)
		}
	}
	before := acct.Balance
	grant := obj{"biz_type": "daily_grant", "points": 5, "expire_at": time.Now().Add(time.Hour).Unix()}
	g.saveSnapshot(acct.UID, "bills", snapshot{Key: g.cacheKeyLocked(acct), At: time.Now().Unix(), Bills: obj{"items": []any{grant}}})
	if issue := g.recentBills(context.Background(), acct, obj{}); issue != nil {
		t.Fatal(issue)
	}
	if before["earliest_expiry"] != nil || acct.Balance["earliest_expiry"] == nil || calls.Load() != 2 {
		t.Fatal("bill enrichment changed the original snapshot or bypassed cache", before, acct.Balance, calls.Load())
	}
}

func TestPoolAuditCompactionReadFailure(t *testing.T) {
	for _, suffix := range []string{".1", ""} {
		g := localAccounts(t)
		path := filepath.Join(g.dir, "audit.jsonl")
		contents := map[string][]byte{".1": []byte("older\n"), "": []byte("newer\n")}
		contents[suffix] = bytes.Repeat([]byte("x"), 1<<20+1)
		for ext, data := range contents {
			if err := os.WriteFile(path+ext, data, 0600); err != nil {
				t.Fatal(err)
			}
		}
		g.auditMu.Lock()
		g.compactAuditLocked(1)
		g.auditMu.Unlock()
		if !g.auditError {
			t.Errorf("scanner failure in %s not reported", path+suffix)
		}
		for ext, want := range contents {
			if got, err := os.ReadFile(path + ext); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("compaction damaged %s: %v", path+ext, err)
			}
		}
	}
}

func TestPoolAuditRotation(t *testing.T) {
	g := localAccounts(t)
	path := filepath.Join(g.dir, "audit.jsonl")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, 32<<20); err != nil {
		t.Fatal(err)
	}
	old := []obj{{"event": "drop"}, {"event": "keep"}}
	g.risks, g.currentRisks, g.auditDiskLines = old, 1, 1234
	g.audit(obj{"event": "next"})
	if g.auditError || g.auditDiskLines != 1 || old[0] != nil || len(g.risks) != 2 || g.risks[0]["event"] != "keep" || g.risks[1]["event"] != "next" {
		t.Fatal("incorrect rotated tail", g.auditError, g.auditDiskLines, old, g.risks)
	}
}

func TestPoolAuditTrimRotatedRequests(t *testing.T) {
	g := localAccounts(t)
	path := filepath.Join(g.dir, "audit.jsonl.1")
	if err := os.WriteFile(path, bytes.Repeat([]byte("{\"event\":\"request\"}\n"), 100), 0600); err != nil {
		t.Fatal(err)
	}
	g.audit(obj{"event": "request", "latest": true})
	g.logMax.Store(100)
	g.trimAuditToLimit()
	if _, err := os.Stat(path); !os.IsNotExist(err) || g.auditDiskLines != 100 || g.auditError {
		t.Fatal("retention ignored rotated request log", err, g.auditDiskLines, g.auditError)
	}
}

func TestPoolAuditOutsideStateLocks(t *testing.T) {
	for _, action := range []string{"restricted", "manual", "reauthorized"} {
		t.Run(action, func(t *testing.T) {
			g := localAccounts(t)
			acct := g.accounts["one"]
			if action == "manual" {
				acct.Hold = "review"
			} else if action == "reauthorized" {
				acct.Hold = "login"
			}
			g.auditMu.Lock()
			done := make(chan error, 1)
			go func() {
				var err error
				switch action {
				case "restricted":
					g.penalizeModel(acct, "", fail(403, "200109", "restricted"))
				case "manual":
					err = g.change("recover", acct, obj{"confirm": true})
				case "reauthorized":
					_, err = g.importOne(obj{"uid": acct.UID, "access_token": "replacement"})
				}
				done <- err
			}()
			unlocked := false
			deadline := time.Now().Add(2 * time.Second)
			for !unlocked && time.Now().Before(deadline) {
				if g.budgetMu.TryLock() {
					if g.mu.TryLock() {
						unlocked = (acct.Hold == "review") == (action == "restricted") && acct.Hold != "login"
						g.mu.Unlock()
					}
					g.budgetMu.Unlock()
				}
				if !unlocked {
					time.Sleep(time.Millisecond)
				}
			}
			g.auditMu.Unlock()
			if err := <-done; err != nil || !unlocked {
				t.Fatal("audit blocked account or budget state", err)
			}
			rows := g.auditRows(true, "1")["rows"].([]obj)
			if len(rows) != 1 || rows[0]["account"] != acct.UID || action != "restricted" && rows[0]["code"] != action || action == "restricted" && rows[0]["event"] != "review" {
				t.Fatal("missing audit event", rows)
			}
		})
	}
}

func TestPoolBudgetClockRollback(t *testing.T) {
	g := gateway{limits: map[string]*counter{}}
	midnight := time.Date(2027, 1, 2, 0, 0, 0, 0, beijing)
	g.countLocked("one", midnight).charge(midnight, "refresh")
	for _, at := range []time.Time{midnight.Add(-time.Second), midnight} {
		count := g.countLocked("one", at)
		if count.Today != 1 || count.Refresh != 1 || count.Day != "2027-01-02" {
			t.Fatal("clock rollback cleared budget", count)
		}
	}
}

func TestPoolRetryAfterCeiling(t *testing.T) {
	for header, want := range map[string]int64{
		"35": 35, "9223372036854775807": 86400, "9223372036854775808": 86400,
		time.Now().UTC().Add(96 * time.Hour).Format(http.TimeFormat): 86400,
	} {
		issue := fail(429, "limit", "limited")
		applyRetryAfter(&http.Response{Header: http.Header{"Retry-After": {header}}}, issue)
		if issue.Wait != want {
			t.Errorf("Retry-After %q: got %d, want %d", header, issue.Wait, want)
		}
	}
}

func TestPoolAtomicSaveReplacement(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	for _, value := range []string{"before", "after"} {
		if err := atomicSave(path, obj{"state": value}); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil || !strings.Contains(string(data), value) {
			t.Fatal("missing committed state", err)
		}
	}
	if err := atomicSave(dir, obj{}); err == nil {
		t.Fatal("ignored rename failure")
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
		t.Fatal("leftover state files", files, err)
	}
}

func TestPoolAuditConcurrentReaders(t *testing.T) {
	g := localAccounts(t)
	path := filepath.Join(g.dir, "audit.jsonl")
	g.audit(obj{"event": "older"})
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	g.audit(obj{"event": "newer"})
	g.auditMu.RLock()
	defer g.auditMu.RUnlock()
	read := make(chan []obj, 1)
	go func() { read <- g.auditRows(false, "2")["rows"].([]obj) }()
	select {
	case rows := <-read:
		if len(rows) != 2 || rows[0]["event"] != "newer" || rows[1]["event"] != "older" {
			t.Fatal("missing rotated entry", rows)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("audit readers serialized")
	}
}

func TestPoolAuditReadsDuringCompaction(t *testing.T) {
	g := localAccounts(t)
	g.logMax.Store(100)
	for index := range 100 {
		g.audit(obj{"event": "request", "index": index})
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for index := range 20 {
			g.audit(obj{"event": "request", "index": index + 100})
			g.trimAuditToLimit()
		}
	}()
	for range 20 {
		view := g.auditRows(false, "100")
		rows := view["rows"].([]obj)
		if view["audit_error"] != false || len(rows) != 100 || number(rows[0]["index"])-number(rows[99]["index"]) != 99 {
			t.Errorf("inconsistent audit window during compaction: %d rows, error=%v", len(rows), view["audit_error"])
			break
		}
	}
	<-done
	if g.auditError || g.auditDiskLines != 100 {
		t.Fatal("audit compaction failed", g.auditError, g.auditDiskLines)
	}
}

func TestPoolCancelledCatalog(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, req *http.Request) { models(w) })
	acct := g.accounts["one"]
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, issue := g.catalog(ctx, acct, true); issue == nil || issue.Status != 499 {
		t.Fatal("expected cancellation", issue)
	}
	if !acct.catalogFinished.IsZero() || acct.catalogErr != nil {
		t.Error("cancellation published to waiting callers")
	}
	expired, stop := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer stop()
	if _, issue := g.catalog(expired, acct, true); issue == nil || issue.Status != 504 || !acct.catalogFinished.IsZero() || acct.catalogErr != nil {
		t.Fatal("deadline published to waiting callers", issue, acct.catalogErr)
	}
	if catalog, issue := g.catalog(context.Background(), acct, true); issue != nil || catalog["other-p"] == nil {
		t.Fatal("healthy caller could not retry", issue)
	}
}

func TestPoolCatalogSkipsAccountFailures(t *testing.T) {
	for _, mode := range []string{"merge", "acquire"} {
		t.Run(mode, func(t *testing.T) {
			g := setup(t, func(w http.ResponseWriter, req *http.Request) {
				if bearer(req) != "healthy" {
					t.Error("used rejected credential")
				}
				models(w)
			})
			g.accounts["one"].rejected = digest("up-token")
			if _, err := g.importOne(obj{"uid": "two", "access_token": "healthy"}); err != nil {
				t.Fatal(err)
			}
			if mode == "merge" {
				catalog, issue := g.mergedCatalog(context.Background(), true, g.config())
				if issue != nil || catalog["other-p"] == nil {
					t.Fatal("account error aborted merge", issue)
				}
				return
			}
			attempt := &call{model: "other"}
			owner, model, issue := g.acquire(context.Background(), attempt, nil)
			if issue != nil || owner.UID != "two" || model != "other-p" {
				t.Fatal("account error aborted selection", issue)
			}
			g.release(owner, attempt, nil)
		})
	}
}

func TestPoolCatalogStopConditions(t *testing.T) {
	for _, code := range []string{"outbound_stopped", "paused", "budget_storage", "global_rpm", "global_hourly", "global_daily", "global_busy", "200108", "200109", "200114", "policy_block"} {
		if !isPoolStopProblem(rateError(code, 1)) {
			t.Errorf("missed pool stop %s", code)
		}
	}
	for _, code := range []string{"account_busy", "account_rpm", "account_daily", "refresh_uncertain", "changed", "recovering", "cooldown", "review_required", "account_storage", "login_required", "credits", "upstream_limit"} {
		if isPoolStopProblem(rateError(code, 1)) || isPoolStopProblem(localFailure(403, code, "blocked")) {
			t.Errorf("treated %s as a pool stop", code)
		}
	}
	for _, status := range []int{403, 429} {
		var calls atomic.Int32
		g := setup(t, func(w http.ResponseWriter, req *http.Request) {
			calls.Add(1)
			if status == 403 {
				fmt.Fprint(w, `{"code":200109}`)
				return
			}
			http.Error(w, "limited", status)
		})
		if _, err := g.importOne(obj{"uid": "two", "access_token": "other"}); err != nil {
			t.Fatal(err)
		}
		if _, issue := g.mergedCatalog(context.Background(), true, g.config()); issue == nil || issue.Status != status || calls.Load() != 1 {
			t.Fatal("did not stop at upstream refusal", status, issue, calls.Load())
		}
	}
}

func TestLateStreamDoesNotClearNewModelCooldown(t *testing.T) {
	for _, refusal := range []struct {
		code, status int
	}{{200113, 429}, {200114, 403}} {
		for _, successFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/successFirst=%t", refusal.code, successFirst), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				started := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
				finish := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
				done := [2]chan *httptest.ResponseRecorder{make(chan *httptest.ResponseRecorder, 1), make(chan *httptest.ResponseRecorder, 1)}
				var posts atomic.Int32
				g := setup(t, func(w http.ResponseWriter, req *http.Request) {
					if req.URL.Path == catalogPath {
						models(w)
						return
					}
					index := posts.Add(1) - 1
					if index >= 2 {
						http.Error(w, "unexpected replay", 500)
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					if index == 0 {
						fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n")
					} else {
						w.Header().Set("Retry-After", "120")
					}
					w.(http.Flusher).Flush()
					close(started[index])
					select {
					case <-finish[index]:
					case <-ctx.Done():
						return
					}
					if index == 0 {
						fmt.Fprint(w, "data: [DONE]\n\n")
					} else {
						fmt.Fprintf(w, "event: error\ndata: {\"code\":%d}\n\n", refusal.code)
					}
				})
				g.cfg.Config.Concurrent, g.cfg.Config.GlobalConcurrent = 2, 4
				g.cfg.Config.ModelDeniedCooldown, g.cfg.Config.Heartbeat, g.cfg.Config.Failover = 120, 0, false
				acct := g.accounts["one"]
				if refusal.code == 200114 {
					g.penalizeModel(acct, "other", fail(429, "rate_limit", "limited"))
				}
				const path = "/v1/chat/completions"
				body := strings.Replace(sample, "{", `{"stream":true,`, 1)
				for index := range started {
					go func() { done[index] <- request(g, path, body) }()
					select {
					case <-started[index]:
					case resp := <-done[index]:
						t.Fatalf("stream %d returned before admission: %d %s", index, resp.Code, resp.Body)
					case <-ctx.Done():
						t.Fatal("stream did not start", index)
					}
				}
				order := [2]int{1, 0}
				if successFirst {
					order = [2]int{0, 1}
				}
				before := time.Now().Unix()
				for _, index := range order {
					close(finish[index])
					select {
					case resp := <-done[index]:
						check(t, resp, [2]int{200, refusal.status}[index])
					case <-ctx.Done():
						t.Fatal("stream did not finish", index)
					}
				}
				wantCount := 1
				if refusal.code == 200114 && successFirst {
					wantCount = 0
				}
				if acct.modelCooldowns["sn-ok"] < before+120 || acct.rateErrCount != wantCount || acct.busy != 0 || acct.active != 0 {
					t.Fatalf("cooldowns=%v rateErrCount=%d (want %d) busy=%d active=%d", acct.modelCooldowns, acct.rateErrCount, wantCount, acct.busy, acct.active)
				}
				check(t, request(g, path, sample), 429)
				if posts.Load() != 2 {
					t.Fatal("cooled model reached upstream again")
				}
			})
		}
	}
}

func TestPoolStickyFailoverAtCapacity(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, req *http.Request) { models(w) })
	if _, err := g.importOne(obj{"uid": "two", "access_token": "second"}); err != nil {
		t.Fatal(err)
	}
	g.cfg.Config.Failover, g.cfg.Config.FailoverRetries = true, 1
	now := time.Now()
	g.stickySweepAt = now
	for index := range 8192 {
		g.sticky[strconv.Itoa(index)] = affinity{"one", now.Add(time.Hour)}
	}
	retry := &call{model: "other", session: "0", excluded: []string{"one"}}
	owner, _, issue := g.acquire(context.Background(), retry, fail(402, "credits", "exhausted"))
	if issue != nil || owner.UID != "two" {
		t.Fatal("failover did not select second account", issue)
	}
	g.release(owner, retry, nil)
	if entry := g.sticky["0"]; entry.uid != "two" || !entry.until.After(now.Add(time.Hour)) || len(g.sticky) != 8192 || g.stickySweepAt != now {
		t.Fatal("full table failed to replace affinity in place", entry, len(g.sticky), g.stickySweepAt)
	}
	next := &call{model: "other", session: "0"}
	selected, _, issue := g.acquire(context.Background(), next, nil)
	if issue != nil || selected != owner {
		t.Fatal("next turn lost replacement affinity", issue)
	}
	g.release(selected, next, nil)
}

func TestPoolStickyBoundedUpdates(t *testing.T) {
	g := localAccounts(t)
	now := time.Now()
	for index := range 8192 {
		g.sticky[strconv.Itoa(index)] = affinity{"old", now.Add(time.Hour)}
	}
	g.sticky["1"] = affinity{"old", now.Add(-time.Minute)}
	pick := func(session string) {
		t.Helper()
		attempt := &call{image: true, model: imageModel, session: session}
		owner, _, issue := g.acquire(context.Background(), attempt, nil)
		if issue != nil {
			t.Fatal(issue)
		}
		g.release(owner, attempt, nil)
	}
	pick("0")
	if g.sticky["0"].uid != "one" || len(g.sticky) != 8192 {
		t.Error("existing session scanned the table or failed to update")
	}
	pick("new")
	if g.sticky["new"].uid != "one" || len(g.sticky) != 8192 {
		t.Fatal("expired entry not reused")
	}
	g.sticky["2"] = affinity{"old", now.Add(-time.Minute)}
	pick("next")
	if _, kept := g.sticky["2"]; !kept || len(g.sticky) > 8192 {
		t.Error("repeated full sweep at capacity")
	}
	g.sticky["2"] = affinity{"old", now.Add(5 * time.Minute)}
	g.rememberSessionLocked("after-sweep", "one", now.Add(2*time.Minute))
	if _, kept := g.sticky["2"]; kept || g.sticky["after-sweep"].uid != "one" || len(g.sticky) != 8192 {
		t.Fatal("full sweep did not evict earliest expiry")
	}
}

func TestPoolDisabledSuffix(t *testing.T) {
	if !isModelDisabled([]string{"OTHER-P"}, "other") || !isModelDisabled([]string{"other"}, " OTHER-P ") {
		t.Error("uppercase premium suffix escaped global block")
	}
	g := localAccounts(t)
	g.accounts["one"].Block = []string{"OTHER-P"}
	if _, _, issue := g.acquire(context.Background(), &call{model: "other", image: true}, nil); issue == nil || issue.Code != "model_disabled" {
		t.Fatal("account block ignored", issue)
	}
}

func TestPoolCandidateTransportAndWeightedPicks(t *testing.T) {
	g := localAccounts(t)
	first := g.accounts["one"]
	first.Weight, first.picks = 2, 80
	for _, entry := range []obj{
		{"uid": "two", "access_token": "second", "weight": 4},
		{"uid": "off", "access_token": "off", "disabled": true},
	} {
		if _, err := g.importOne(entry); err != nil {
			t.Fatal(err)
		}
	}
	g.accounts["two"].picks, g.accounts["off"].picks = 120, 1
	if _, err := g.importOne(obj{"uid": "added", "access_token": "new", "weight": 3}); err != nil {
		t.Fatal(err)
	}
	if got := g.accounts["added"].picks; got != 90 {
		t.Errorf("new weighted picks = %d; want 90", got)
	}
	g.cfg.Slots = []Slot{{ID: "proxy", URL: "http://user-{uid}:pass@proxy.test:1234", Enabled: true}}
	first.Slot = "proxy"
	if got := g.candidates(""); len(got) != 1 || got[0] != first || len(g.clients) != 0 {
		t.Fatal("scoring allocated a transport or accepted an unavailable slot", len(got), len(g.clients))
	}
}

type poolIdleTransport struct {
	http.RoundTripper
	closed bool
}

func (tr *poolIdleTransport) CloseIdleConnections() { tr.closed = true }

func TestPoolClientEviction(t *testing.T) {
	g := localAccounts(t)
	if !g.slotAvailableLocked("") || g.slotAvailableLocked("missing") {
		t.Fatal("incorrect direct route availability")
	}
	g.cfg.Slots = []Slot{
		{ID: "first", URL: "http://u-{uid}:pw@proxy.test:1234", Enabled: true},
		{ID: "second", URL: "http://user:p%7Bsession%7D@proxy.test:1234", Enabled: true},
		{ID: "shared", URL: "http://proxy.test:1234", Enabled: true},
		{ID: "off", URL: "http://proxy.test:1234"},
	}
	if g.slotAvailableLocked("") || g.slotAvailableLocked("off") || !g.slotAvailableLocked("first") || len(g.clients) != 0 {
		t.Fatal("slot check created clients or allowed a disabled route")
	}
	want := make(map[*poolIdleTransport]bool)
	for _, slot := range []string{"first", "second", "shared"} {
		for _, uid := range []string{"one", "two"} {
			client, err := g.clientLocked(slot, uid)
			if err != nil {
				t.Fatal(err)
			}
			tr := &poolIdleTransport{RoundTripper: client.Transport}
			client.Transport = tr
			want[tr] = uid == "one" && slot != "shared"
		}
	}
	g.mu.Lock()
	removed := g.evictAccountClientsLocked("one")
	g.mu.Unlock()
	if len(removed) != 2 || len(g.clients) != 3 {
		t.Fatal("wrong eviction scope", len(removed), len(g.clients))
	}
	for tr := range want {
		if tr.closed {
			t.Fatal("client closed under state lock")
		}
	}
	closeIdleClients(removed)
	for tr, evicted := range want {
		if tr.closed != evicted {
			t.Fatal("incorrect transport closed")
		}
	}
}

type budgetChangeContext struct {
	context.Context
	change func()
}

func (ctx budgetChangeContext) Err() error {
	ctx.change()
	return context.Canceled
}

func TestPoolBudgetRecheck(t *testing.T) {
	for _, code := range []string{"login_required", "credits", "upstream_limit", "model_cooldown", "reauth", "reauth_limit"} {
		t.Run(code, func(t *testing.T) {
			g := localAccounts(t)
			acct := g.accounts["one"]
			rt, issue := g.route(acct)
			if issue != nil {
				t.Fatal(issue)
			}
			rt.model, rt.reauth = "other-P", strings.HasPrefix(code, "reauth")
			want := code
			if code == "reauth_limit" {
				want = "upstream_limit"
			}
			first := &reservation{ctx: context.Background(), rt: rt, kind: "inference"}
			second := &reservation{ctx: budgetChangeContext{context.Background(), func() {
				switch code {
				case "login_required", "reauth":
					acct.Hold = "login"
				case "credits":
					acct.Hold = "credits"
				case "reauth_limit":
					acct.Hold = "login"
					fallthrough
				case "upstream_limit":
					acct.RateUntil = time.Now().Unix() + 60
				case "model_cooldown":
					acct.coolModelLocked("other", time.Now(), 60)
				}
			}}}
			g.commitBudgetBatch([]*reservation{first, second})
			if code == "reauth" {
				if first.issue != nil || first.ticket == nil {
					t.Fatal("login recovery blocked", first.issue)
				}
				first.ticket.finish(200)
			} else if first.issue == nil || first.issue.Code != want || first.ticket != nil || first.ctx.Err() == nil {
				t.Fatal("hold did not revoke reservation", first.issue, first.ticket)
			}
			if g.active != 0 || acct.active != 0 || len(g.outbound) != 0 || g.limits[acct.UID].Today != 1 {
				t.Fatal("leaked permit or lost durable charge")
			}
		})
	}
}

func TestPoolNativeAndRendererHeaders(t *testing.T) {
	for _, test := range []struct{ ua, platform, major string }{
		{"Mozilla/5.0 (X11; Linux x86_64) Chrome/132.0.1.2", "Linux", "132"},
		{"Macintosh Chrome/118", "macOS", "118"},
		{"Windows Chrome/invalid", "Windows", "146"},
	} {
		req := httptest.NewRequest("POST", "/devices_current_bind", nil)
		req.Header.Set("X-Client-Platform", "desktop")
		applyOfficialHeaders(req, route{ua: test.ua})
		if req.UserAgent() != test.ua || len(req.Header) != 2 || req.Header.Get("X-Client-Platform") != "desktop" {
			t.Errorf("native bind injected renderer headers: %v", req.Header)
		}
		req = httptest.NewRequest("GET", "/model_catalog", nil)
		applyOfficialHeaders(req, route{ua: test.ua})
		if req.Header.Get("Sec-CH-UA-Platform") != strconv.Quote(test.platform) || !strings.Contains(req.Header.Get("Sec-CH-UA"), `"Chromium";v=`+strconv.Quote(test.major)) {
			t.Errorf("client hints do not match %s: %v", test.ua, req.Header)
		}
	}
}

func TestPoolAccountUAUpgrade(t *testing.T) {
	g := localAccounts(t)
	custom := "custom-" + nonce(6)
	if _, err := g.importOne(obj{"uid": "two", "access_token": "second", "user_agent": custom}); err != nil {
		t.Fatal(err)
	}
	loaded, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	uaRecent.Lock()
	_, seeded := uaRecent.seen[custom]
	uaRecent.Unlock()
	if !seeded {
		t.Error("loaded agents not tracked")
	}
	for _, idx := range []*accountIndex{nil, newAccountIndex(loaded.accounts)} {
		loaded.usageIndex = idx
		count := 0
		ua, err := loaded.uniqueUALocked("three", func() string {
			count++
			if count == 1 {
				return strings.ToUpper(custom)
			}
			return "unused"
		})
		if err != nil || ua != "unused" || count != 2 {
			t.Fatal("did not retry UA collision", ua, count, err)
		}
	}
	loaded.usageIndex = nil
	acct := loaded.accounts["one"]
	oldVersion := acct.version
	updated := acct.Account
	updated.UA = "raccoon2api-go/legacy"
	if err := loaded.saveLocked(acct, updated); err != nil {
		t.Fatal(err)
	}
	if isLegacyGatewayUA(acct.UA) || acct.UA == custom || acct.version != oldVersion+1 {
		t.Error("legacy upgrade left a stale route or duplicate agent", acct.version, acct.UA)
	}
	if _, err := loaded.importOne(obj{"uid": "three", "access_token": "third", "user_agent": strings.ToUpper(custom)}); err == nil {
		t.Fatal("explicit duplicate silently regenerated")
	}
}

func poolConnect(t *testing.T, bridge *proxyBridge, host, payload string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(bridge.Port())), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n%s", host, host, payload); err != nil {
		t.Fatal(err)
	}
	return conn
}

func TestPoolBridgeDestinationFilter(t *testing.T) {
	if !bridgeDestinationAllowed("localhost", "localhost") || bridgeDestinationAllowed("127.0.0.1", "proxy.test") {
		t.Error("local exception should be limited to the configured loopback host")
	}
	var calls atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		calls.Add(1)
		w.WriteHeader(502)
	}))
	defer proxy.Close()
	bridge, err := startProxyBridge(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()
	for _, target := range []string{"0.0.0.0:443", "127.0.0.2:1234", "10.0.0.1:443", "192.168.2.1:80", "169.254.169.254:80", "[::]:80", "[::1]:80", "[::ffff:10.0.0.1]:80", "[fe80::1]:443", "[fd00::1]:443", "localhost:80", "127.1:80"} {
		conn := poolConnect(t, bridge, target, "")
		resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: "CONNECT"})
		if err != nil {
			t.Fatal(target, err)
		}
		resp.Body.Close()
		conn.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("%s returned %d", target, resp.StatusCode)
		}
	}
	if calls.Load() != 0 {
		t.Fatal("blocked destinations reached proxy", calls.Load())
	}
}

func TestPoolBridgeBufferedHandshake(t *testing.T) {
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		fmt.Fprint(conn, "HTTP/1.1 200 Connection Established\r\n\r\nhello")
		_, _ = io.CopyN(conn, conn, 4)
	}))
	defer proxy.Close()
	bridge, err := startProxyBridge(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()
	reader := bufio.NewReader(poolConnect(t, bridge, "example.com:443", "ping"))
	resp, err := http.ReadResponse(reader, &http.Request{Method: "CONNECT"})
	if err != nil || resp.StatusCode != 200 {
		t.Fatal(resp, err)
	}
	data := make([]byte, 9)
	if _, err := io.ReadFull(reader, data); err != nil || string(data) != "helloping" {
		t.Fatalf("lost buffered data: %q, %v", data, err)
	}
}

func TestPoolBridgeCloseCancelsHandshake(t *testing.T) {
	started, stopped := make(chan struct{}), make(chan struct{})
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		close(started)
		select {
		case <-req.Context().Done():
			close(stopped)
		case <-time.After(4 * time.Second):
		}
	}))
	defer proxy.Close()
	bridge, err := startProxyBridge(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()
	if bridge.srv.BaseContext == nil {
		t.Fatal("missing cancellable base context")
	}
	base := bridge.srv.BaseContext(bridge.ln)
	poolConnect(t, bridge, "example.com:443", "")
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream handshake not started")
	}
	bridge.Close()
	if base.Err() != context.Canceled {
		t.Fatal("server context was not cancelled")
	}
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream handshake survived shutdown")
	}
}

type poolSocksConn struct {
	net.Conn
	input  *bytes.Reader
	output bytes.Buffer
	closed bool
}

func (conn *poolSocksConn) Read(data []byte) (int, error)  { return conn.input.Read(data) }
func (conn *poolSocksConn) Write(data []byte) (int, error) { return conn.output.Write(data) }
func (conn *poolSocksConn) Close() error                   { conn.closed = true; return nil }

func TestPoolSocksAuthenticationAndReplies(t *testing.T) {
	proxy := &url.URL{User: url.UserPassword("", "secret")}
	for _, test := range []struct {
		name                string
		auth, version, atyp byte
	}{
		{"ok", 1, 5, 1}, {"auth-version", 2, 5, 1}, {"reply-version", 1, 4, 1}, {"address-type", 1, 5, 9},
	} {
		input := []byte{5, 2, test.auth, 0, test.version, 0, 0, test.atyp, 1, 2, 3, 4, 0, 80}
		conn := &poolSocksConn{input: bytes.NewReader(input)}
		tunnel, err := dialSocks5Tunnel(conn, proxy, "example.com", 443)
		if test.name == "ok" {
			if err != nil || tunnel != conn || !bytes.HasPrefix(conn.output.Bytes(), []byte("\x05\x02\x00\x02\x01\x00\x06secret")) {
				t.Error("password-only method missing", err, conn.output.Bytes())
			}
		} else if err == nil || tunnel != nil || !conn.closed {
			t.Error("accepted malformed SOCKS5", test.name)
		}
	}
}
