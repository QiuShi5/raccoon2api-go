package gateway

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func claimRequest(path string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "https://gateway.example"+path, nil)
	req.Header.Set("Origin", "https://gateway.example")
	return req
}

func TestAuditClaimTicketPurposesAndLimit(t *testing.T) {
	g := localAccounts(t)
	links, err := g.claimTicketLinks("one")
	if err != nil {
		t.Fatal(err)
	}
	page, bm := str(links["page_ticket"]), str(links["ticket"])
	if _, ok := g.claimAccountForTicket(bm); ok {
		t.Error("browser exchange ticket authorized a claim")
	}
	check(t, adminClaimRequest(g, "GET", "/claim/bm/"+page, nil, g.origin), 404)
	if _, ok := g.claimAccountForTicket(page); !ok {
		t.Fatal("failed exchange burned the page ticket")
	}
	check(t, adminClaimRequest(g, "GET", "/claim/bm/"+bm, nil, g.origin), 200)
	for count := 1; count < 63; count++ {
		if _, err := g.newPageClaimTicket("one"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := g.claimTicketLinks("one"); err == nil {
		t.Fatal("pair allocation exceeded 64 tickets")
	}
	if _, err := g.newPageClaimTicket("one"); err != nil {
		t.Fatal(err)
	}
	if _, err := g.newPageClaimTicket("one"); err == nil {
		t.Fatal("browser allocation exceeded 64 tickets")
	}
}

func TestAuditClaimTicketAccountChanges(t *testing.T) {
	for _, change := range []string{"version", "disabled", "empty", "delete", "replace", "revoke"} {
		t.Run(change, func(t *testing.T) {
			g := localAccounts(t)
			if _, err := g.importOne(obj{"uid": "two", "access_token": "other"}); err != nil {
				t.Fatal(err)
			}
			other, err := g.newPageClaimTicket("two")
			if err != nil {
				t.Fatal(err)
			}
			links, err := g.claimTicketLinks("one")
			if err != nil {
				t.Fatal(err)
			}
			browser, err := g.newPageClaimTicket("one")
			if err != nil {
				t.Fatal(err)
			}
			g.mu.Lock()
			acct := g.accounts["one"]
			switch change {
			case "version":
				acct.version++
				acct.Access = "new-login"
			case "disabled":
				acct.Disabled = true
			case "empty":
				acct.Access = ""
			case "delete":
				delete(g.accounts, "one")
			case "replace":
				g.accounts["one"] = &account{UID: "one", Account: acct.Account, version: acct.version}
			case "revoke":
				g.revokeClaimTicketsLocked("one")
			}
			g.mu.Unlock()
			check(t, adminClaimRequest(g, "GET", "/claim/bm/"+str(links["ticket"]), nil, g.origin), 404)
			if g.claimPageTicketValid(str(links["page_ticket"])) || g.claimPageTicketValid(browser) || !g.claimPageTicketValid(other) || len(g.claimTickets) != 1 {
				t.Fatal("incorrect ticket scope after account change", len(g.claimTickets))
			}
		})
	}
}

func TestAuditClaimStartConsumesTerminalTickets(t *testing.T) {
	for _, state := range []string{"claimed", "pending", "no_pending_claim", "unbound"} {
		t.Run(state, func(t *testing.T) {
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/prepare") && state == "pending":
					fmt.Fprint(w, `{"business_date":"2000-01-01"}`)
				case strings.HasSuffix(r.URL.Path, "/prepare") && state == "claimed":
					fmt.Fprint(w, `{"code":1000204}`)
				case strings.HasSuffix(r.URL.Path, "/user_info") && state == "unbound":
					fmt.Fprint(w, `{"device_bound":false}`)
				default:
					fmt.Fprint(w, `{}`)
				}
			})
			ticket, err := g.newPageClaimTicket("one")
			if err != nil {
				t.Fatal(err)
			}
			out, issue := g.claimPageStart(claimRequest("/daily-claim/start"), ticket)
			if issue != nil || out["status"] != state {
				t.Fatal(out, issue)
			}
			if _, ok := g.claimAccountForTicket(ticket); ok {
				t.Fatal("terminal ticket still valid")
			}
		})
	}
}

type callbackClaimDriver struct {
	fakeBrowserDriver
	claim func(ticket string) (obj, error)
}

func (driver callbackClaimDriver) runClaimPage(ctx context.Context, pageURL string, timeout time.Duration, onPhase func(string)) (obj, error) {
	page, err := url.Parse(pageURL)
	if err != nil {
		return nil, err
	}
	return driver.claim(page.Query().Get("t"))
}

func TestAuditBrowserCheckinCallbacksRecordOnce(t *testing.T) {
	var balances, submissions atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/prepare"):
			fmt.Fprint(w, `{"data":{"claim_token":"ticket","points":77}}`)
		case strings.HasSuffix(r.URL.Path, "/daily-claim"):
			submissions.Add(1)
			fmt.Fprint(w, `{"data":{"status":"claimed","granted_points":76.5,"available_points":80}}`)
		case strings.HasSuffix(r.URL.Path, "/balance"):
			balances.Add(1)
			fmt.Fprint(w, `{"available_points":80}`)
		default:
			fmt.Fprint(w, `{}`)
		}
	})
	g.cfg.Config.CheckinAutoBrowser = true
	acct := g.accounts["one"]
	acct.Hold = "credits"
	if _, err := g.bindDevice(context.Background(), "one"); err != nil {
		t.Fatal(err)
	}
	g.feihuState().browserRunner = func(ctx context.Context, proxy string, run func(browserDriver) error) error {
		return run(callbackClaimDriver{claim: func(ticket string) (obj, error) {
			start, issue := g.claimPageStart(claimRequest("/daily-claim/start"), ticket)
			if issue != nil || start["claim_token"] != "ticket" {
				return nil, fmt.Errorf("start: %v %v", start, issue)
			}
			payload := obj{"claim_token": start["claim_token"], "captcha_param": "param"}
			replies := make(chan int, 2)
			for range 2 {
				go func() {
					out, issue := g.claimPageSubmit(claimRequest("/daily-claim/submit"), ticket, payload)
					switch {
					case issue != nil:
						replies <- issue.Status
					case out["status"] == "claimed":
						replies <- 200
					default:
						replies <- 0
					}
				}()
			}
			first, second := <-replies, <-replies
			if min(first, second) != 200 || max(first, second) != 404 {
				t.Errorf("duplicate submits: %d, %d", first, second)
			}
			return obj{"status": "claimed"}, nil
		}})
	}
	out, issue := g.checkin(context.WithValue(context.Background(), backgroundKey{}, true), acct)
	if issue != nil || out["status"] != "claimed" || number(out["points"]) != 76.5 || number(object(out["balance"])["available_points"]) != 80 || acct.Hold != "" || acct.Claim != "claimed" {
		t.Fatal(out, issue, acct.Hold, acct.Claim)
	}
	next := restartForCheckin(t, g)
	row := next.checkinDays[0].Accounts[0]
	if row.Points != 76.5 || row.Attempts != 1 || next.checkinTrack["one"].tries != 1 || balances.Load() != 1 || submissions.Load() != 1 {
		t.Fatal(row, next.checkinTrack, balances.Load(), submissions.Load())
	}
}

func TestAuditCheckinBrowserOptInAndAlert(t *testing.T) {
	alerts := make(chan string, 3)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		alerts <- string(body)
	}))
	defer hook.Close()
	g := setup(t, func(w http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/prepare") {
			fmt.Fprint(w, `{"claim_token":"manual"}`)
			return
		}
		fmt.Fprint(w, `{"available_points":50}`)
	})
	g.cfg.Config.Webhook = hook.URL
	g.cfg.Config.CheckinAuto = true
	g.cfg.Config.CheckinAutoBrowser = false
	var browsers atomic.Int32
	g.feihuState().browserRunner = func(ctx context.Context, proxy string, run func(browserDriver) error) error {
		browsers.Add(1)
		return errors.New("browser unavailable")
	}
	for index, automatic := range []bool{true, false} {
		ctx := context.WithValue(context.Background(), backgroundKey{}, automatic)
		out, issue := g.checkin(ctx, g.accounts["one"])
		if issue != nil || out["status"] != "manual_required" || browsers.Load() != int32(index) {
			t.Fatal(out, issue, browsers.Load())
		}
		if automatic {
			select {
			case body := <-alerts:
				if !strings.Contains(body, `"code":"manual_required"`) || !strings.Contains(body, `"uid":"one"`) {
					t.Fatal(body)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("no manual intervention alert")
			}
		}
	}
}

func TestAuditClaimPersistsOnBalanceFailure(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/bills") {
			fmt.Fprintf(w, `{"items":[{"biz_type":"daily_grant","points":9,"created_at":%q}]}`, time.Now().In(beijing).Format(time.DateOnly))
			return
		}
		http.Error(w, "failed", 503)
	})
	acct := g.accounts["one"]
	acct.Hold = "credits"
	out, issue := g.checkin(context.Background(), acct)
	if issue == nil || issue.Status != 503 || out["status"] != "claimed" || restartForCheckin(t, g).accounts["one"].Claim != "claimed" {
		t.Fatal(out, issue, acct.Claim)
	}
}

func TestAuditBrowserGrantDuringPageStart(t *testing.T) {
	var bills, balances atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/bills") && bills.Add(1) == 2:
			fmt.Fprintf(w, `{"items":[{"biz_type":"daily_grant","points":38,"created_at":%q}]}`, time.Now().In(beijing).Format(time.DateOnly))
		case strings.HasSuffix(r.URL.Path, "/prepare"):
			fmt.Fprint(w, `{"claim_token":"ready"}`)
		case strings.HasSuffix(r.URL.Path, "/balance"):
			balances.Add(1)
			fmt.Fprint(w, `{"available_points":40}`)
		default:
			fmt.Fprint(w, `{}`)
		}
	})
	g.feihuState().browserRunner = func(ctx context.Context, proxy string, run func(browserDriver) error) error {
		return run(callbackClaimDriver{claim: func(ticket string) (obj, error) {
			out, issue := g.claimPageStart(claimRequest("/daily-claim/start"), ticket)
			if issue != nil {
				return nil, issue
			}
			return obj{"status": out["status"]}, nil
		}})
	}
	out, issue := g.checkin(context.Background(), g.accounts["one"])
	if issue != nil || out["status"] != "claimed" || number(out["points"]) != 38 || balances.Load() != 1 || g.checkinTrack["one"].points != 38 {
		t.Fatal(out, issue, balances.Load(), g.checkinTrack)
	}
}

func TestAuditBrowserClaimUsesAccountProxy(t *testing.T) {
	g := localAccounts(t)
	if err := g.settings(obj{"proxy_slots": []Slot{{ID: "res", URL: "http://user-{uid}:pass@127.0.0.1:18080", Enabled: true}}}); err != nil {
		t.Fatal(err)
	}
	g.feihuState().browserRunner = func(ctx context.Context, proxy string, run func(browserDriver) error) error {
		if !strings.Contains(proxy, "user-"+proxyTemplateToken("one")+":") {
			t.Error("browser proxy not seeded by uid")
		}
		return run(&claimFallbackDriver{out: obj{"status": "manual_required"}})
	}
	if _, err := g.claimAutoAdmin(context.Background(), "one"); err != nil {
		t.Fatal(err)
	}
}

func TestAuditDailyAndActivityProblems(t *testing.T) {
	for _, path := range []string{"/daily-claim/prepare", "/me/assets"} {
		for _, test := range []struct{ status, code int }{{401, 200001}, {403, 200108}, {429, 200103}, {503, 1234}} {
			t.Run(fmt.Sprintf("%s/%d", path, test.status), func(t *testing.T) {
				g := setup(t, func(w http.ResponseWriter, r *http.Request) {
					if !strings.HasSuffix(r.URL.Path, path) {
						fmt.Fprint(w, `{}`)
						return
					}
					w.WriteHeader(test.status)
					fmt.Fprintf(w, `{"code":%d}`, test.code)
				})
				acct := g.accounts["one"]
				acct.Refresh = ""
				var issue *problem
				if path == "/me/assets" {
					g.cfg.Config.ActivityUID = "one"
					rt, _ := g.route(acct)
					_, issue = g.communityCall(context.Background(), rt, path, nil)
				} else {
					_, _, issue = g.dailyStatus(context.Background(), acct)
				}
				if issue == nil || issue.Status != test.status || !issue.Handled || acct.Failures != 1 {
					t.Fatalf("problem=%+v failures=%d", issue, acct.Failures)
				}
			})
		}
	}
}

func TestAuditRefreshOnlySafeRequests(t *testing.T) {
	for _, path := range []string{"/daily-claim/prepare", "/daily-claim", "/checkin/calendar", "/me/assets"} {
		t.Run(path, func(t *testing.T) {
			var calls, refreshes atomic.Int32
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/refresh") {
					refreshes.Add(1)
					fmt.Fprint(w, `{"data":{"access_token":"fresh-access","refresh_token":"new-refresh"}}`)
					return
				}
				if calls.Add(1) == 1 {
					w.WriteHeader(401)
					fmt.Fprint(w, `{"code":200001}`)
					return
				}
				if bearer(r) != "fresh-access" {
					t.Error("stale route after refresh")
				}
				fmt.Fprint(w, `{"biz_code":"success","data":{"ok":true}}`)
			})
			acct := g.accounts["one"]
			var issue *problem
			var out obj
			if strings.HasPrefix(path, "/daily") {
				out, _, issue = g.dailyCall(context.Background(), acct, g.points2+path, obj{})
			} else {
				g.cfg.Config.ActivityUID = "one"
				rt, _ := g.route(acct)
				out, issue = g.communityCall(context.Background(), rt, path, nil)
			}
			if issue != nil || out["ok"] != true || calls.Load() != 2 || refreshes.Load() != 1 || acct.Failures != 0 {
				t.Fatal(out, issue, calls.Load(), refreshes.Load(), acct.Failures)
			}
		})
	}
}

func TestAuditDailyIAMAndAmbiguousSubmit(t *testing.T) {
	for _, prepare := range []bool{false, true} {
		var calls, confirms atomic.Int32
		g := setup(t, func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/iam/confirm") {
				confirms.Add(1)
				fmt.Fprint(w, `{"code":0}`)
			} else if calls.Add(1) == 1 {
				fmt.Fprint(w, `{"code":200901}`)
			} else {
				fmt.Fprint(w, `{"data":{"claim_token":"ready"}}`)
			}
		})
		acct := recoveryIAMAccount(g)
		if prepare {
			data, _, issue := g.prepareDailyRaw(context.Background(), acct)
			if issue != nil || data["claim_token"] != "ready" || confirms.Load() != 1 || calls.Load() != 2 {
				t.Fatal(data, issue, confirms.Load(), calls.Load())
			}
		} else {
			_, _, issue := g.claimDailyPoints(context.Background(), acct, "token", "param")
			if issue == nil || issue.Code != "200901" || calls.Load() != 1 {
				t.Fatal("ambiguous claim must not be replayed", issue, calls.Load())
			}
		}
	}
}

func TestAuditFeihuCancelledPurchase(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := newFeihuClient().get(ctx, "http://127.0.0.1:1", "/getPhone", nil)
	if !errors.Is(err, context.Canceled) || errors.Is(err, errOrderUnknown) {
		t.Fatal(err)
	}
}

func TestAuditFeihuStoppedPurchaseAndMalformedSuccess(t *testing.T) {
	g := localAccounts(t)
	started := make(chan struct{})
	fc := reviewClient(g, func(req *http.Request) (*http.Response, error) {
		close(started)
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := fc.get(ctx, "https://mock.invalid", "/getPhone", nil); done <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": true}), 200)
	var issue *problem
	if err := <-done; !errors.As(err, &issue) || issue.Code != "outbound_stopped" || errors.Is(err, errOrderUnknown) {
		t.Fatal(err)
	}
	check(t, request(g, "/admin/settings", obj{"outbound_stopped": false}), 200)
	fc = reviewClient(g, func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/login" {
			return reviewResponse(`{"code":200,"data":{"token":"test"}}`)
		}
		return reviewResponse(`{"code":200,"data":{}}`)
	})
	if _, err := fc.startOrder(ctx, "u", "p", 1); !errors.Is(err, errOrderUnknown) || isReplenishOrderRetryable(err) {
		t.Fatal("ambiguous success entered retry loop", err)
	}
}

func TestAuditStayScriptAndPageValidity(t *testing.T) {
	g := localAccounts(t)
	g.cfg.Config.Callback = "https://gateway.example:8080/oauth/callback"
	w := httptest.NewRecorder()
	g.serveStayScript(w)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"https://gateway.example:8080"`) || strings.Contains(w.Body.String(), "__GATEWAY_ORIGIN__") {
		t.Fatal(w.Code, w.Body)
	}
	for _, origin := range []string{g.origin, "https://xiaohuanxiong.com:443", "javascript:alert(1)", "https://user@example.org", "https://example.org/';alert(1);//", "https://example.org\n", "https://example.org:99999"} {
		w = httptest.NewRecorder()
		g.serveStayScriptForOrigin(w, origin)
		if w.Code != 400 || strings.Contains(w.Body.String(), "UserScript") {
			t.Fatal(origin, w.Code)
		}
	}
	links, err := g.claimTicketLinks("one")
	page := str(links["page_ticket"])
	if err != nil || !g.claimPageTicketValid(page) || g.claimPageTicketValid(str(links["ticket"])) {
		t.Fatal(err, "wrong page validation")
	}
	item := g.claimTickets[page]
	item.ExpiresAt = time.Now().Add(-time.Second)
	g.claimTickets[page] = item
	if g.claimPageTicketValid(page) {
		t.Fatal("expired page ticket accepted")
	}
}

func TestAuditClaimWorkflowSerializesBrowsers(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"claim_token":"ready","available_points":10}`)
	})
	started := make(chan struct{})
	release := make(chan struct{})
	var runs, active atomic.Int32
	g.feihuState().browserRunner = func(ctx context.Context, proxy string, run func(browserDriver) error) error {
		if active.Add(1) > 1 {
			t.Error("parallel browsers for one account")
		}
		defer active.Add(-1)
		if runs.Add(1) == 1 {
			close(started)
			<-release
		}
		return run(&claimFallbackDriver{out: obj{"status": "claimed", "points": 42}})
	}
	done := make(chan struct{}, 3)
	checkin := func() {
		out, issue := g.checkin(context.Background(), g.accounts["one"])
		if issue != nil || number(out["points"]) != 42 {
			t.Error(out, issue)
		}
		done <- struct{}{}
	}
	go checkin()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("checkin did not try the browser")
	}
	go checkin()
	go func() {
		if _, err := g.claimAutoAdmin(context.Background(), "one"); err != nil {
			t.Error(err)
		}
		done <- struct{}{}
	}()
	select {
	case <-done:
		t.Error("another claim completed while the first browser was active")
		done <- struct{}{}
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	for range 3 {
		<-done
	}
}

func TestAuditHistoryEmptyAndLateFailure(t *testing.T) {
	g := localAccounts(t)
	now := time.Now()
	if history := g.checkinSnapshotLocked(now); history.Days == nil {
		t.Error("nil history days")
	}
	g.recordCheckin(now, checkinAccountSummary{UID: "one", Status: "claimed", Points: 19}, false)
	g.recordCheckin(now, checkinAccountSummary{UID: "one", Status: "failed", Error: "timeout"}, true)
	next := restartForCheckin(t, g)
	row := next.checkinDays[0].Accounts[0]
	if row.Error != "" || row.Status != "claimed" || row.Points != 19 || next.checkinTrack["one"].err != "" {
		t.Fatal(row)
	}
}

func TestAuditSlowWritersReleaseGatewayLock(t *testing.T) {
	for _, kind := range []string{"history", "recovery"} {
		t.Run(kind, func(t *testing.T) {
			g := localAccounts(t)
			acct := g.accounts["one"]
			var writer sync.Locker = &g.checkinWriter
			if kind == "recovery" {
				writer = &g.auditMu
				acct.storageError = true
			}
			writer.Lock()
			done := make(chan struct{})
			go func() {
				defer close(done)
				if kind == "history" {
					g.recordAutoCheckin("one", time.Now(), "claimed")
				} else if issue := g.recoverAccount(context.Background(), acct, true); issue != nil {
					t.Error(issue)
				}
			}()
			observed := false
			for deadline := time.Now().Add(time.Second); !observed && time.Now().Before(deadline); {
				if g.mu.TryLock() {
					observed = g.checkinTrack["one"].done || acct.lastRecoveryReason == "storage"
					g.mu.Unlock()
				}
				time.Sleep(time.Millisecond)
			}
			writer.Unlock()
			<-done
			if !observed {
				t.Fatal("gateway remained locked during disk write")
			}
		})
	}
}

func TestAuditCheckinSchedulerFullQueue(t *testing.T) {
	g := localAccounts(t)
	g.cfg.Config.CheckinAuto = true
	g.cfg.Config.CheckinDailyTime = "00:00"
	g.cfg.Config.ModelsRefreshInterval = 0
	g.cfg.Config.AutoRecoveryEnabled = false
	for index := range 35 {
		uid := fmt.Sprintf("idle-%d", index)
		g.accounts[uid] = &account{UID: uid, Account: Account{UID: uid, Hold: "credits"}}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); g.scheduler(ctx) }()
	defer func() { cancel(); <-done }()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		g.mu.Lock()
		scanned := !g.maintLast["checkin"].IsZero()
		g.mu.Unlock()
		if scanned {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("scheduler blocked on the checkin queue")
}

func TestAuditPrizeHistoryDoesNotBlockReview(t *testing.T) {
	g := localAccounts(t)
	g.cfg.Config.ActivityUID = "one"
	record := drawRecord{UID: "one", Day: "2026-01-01", State: "pending", Request: "abc"}
	if err := atomicSave(g.drawPath("one"), record); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(g.dir, "winter-prizes.json"), []byte("bad"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := g.resolveDraw(obj{"uid": "one", "confirm": true, "request_id": "abc"}); err != nil {
		t.Fatal(err)
	}
	if got, err := g.lastDraw("one"); err != nil || got.State != "reviewed" {
		t.Fatal(got, err)
	}
	record.State = "confirmed"
	if err := g.saveDrawOutcome(record); err != nil {
		t.Fatal(err)
	}
	if got, err := g.lastDraw("one"); err != nil || got.State != "confirmed" {
		t.Fatal(got, err)
	}
}

func TestAuditDrawUnauthorizedIsNotReplayed(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(401)
		fmt.Fprint(w, `{"code":200001}`)
	})
	g.cfg.Config.ActivityUID, g.cfg.Config.AutoDraw = "one", true
	rt, _ := g.route(g.accounts["one"])
	order := drawRecord{UID: "one", Day: time.Now().In(beijing).Format(time.DateOnly), State: "pending", Count: 1}
	_, issue := g.submitDraw(context.Background(), rt, drawRecord{}, order, 1)
	last, err := g.lastDraw("one")
	if issue == nil || issue.Status != 401 || !issue.Handled || calls.Load() != 1 || err != nil || last.State != "pending" {
		t.Fatal(issue, calls.Load(), last, err)
	}
}

func TestAuditFeihuAccountCounts(t *testing.T) {
	g := localAccounts(t)
	g.cfg.Slots = []Slot{{ID: "ok", Enabled: true}, {ID: "off"}}
	until := time.Now().Add(time.Minute).Unix()
	for _, data := range []Account{
		{UID: "enabled", Slot: "ok"}, {UID: "disabled", Disabled: true},
		{UID: "storage"}, {UID: "broken", Slot: "off"}, {UID: "missing", Slot: "gone"},
		{UID: "limited", RateUntil: until, Until: until}, {UID: "rate", RateUntil: until},
		{UID: "cooldown", Until: until}, {UID: "held", Hold: "credits"},
	} {
		data.Access = "token"
		g.accounts[data.UID] = &account{UID: data.UID, Account: data, storageError: data.UID == "storage"}
	}
	state := g.feihuPublicState()
	if g.usableAccountCount() != 4 || state["usable_accounts"] != 4 || state["dispatchable_accounts"] != 2 {
		t.Fatal(state["usable_accounts"], state["dispatchable_accounts"])
	}
	rs := g.feihuState()
	rs.cfg.User, rs.cfg.Pass, rs.cfg.AutoReplenish, rs.cfg.MinAccounts = "demo", "test", true, 4
	rs.browserRunner = func(context.Context, string, func(browserDriver) error) error {
		return errors.New("unexpected replenishment")
	}
	g.checkAutoReplenish()
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.status.Running || rs.status.LastRunAt != 0 {
		t.Fatal("temporary rate limit triggered purchase")
	}
}

func TestAuditUsageByteAndLineRetention(t *testing.T) {
	for _, mode := range []string{"append", "startup"} {
		t.Run(mode, func(t *testing.T) {
			g := localAccounts(t)
			g.logMax.Store(50000)
			path := filepath.Join(g.dir, "usage.jsonl")
			payload := strings.Repeat("x", 900<<10)
			var lines [][]byte
			for index := 0; index < 37; index++ {
				row := obj{"id": index, "text": payload}
				if mode == "append" {
					g.record(row)
				} else {
					lines = append(lines, encode(row))
				}
			}
			if mode == "startup" {
				if err := writeJSONLinesAtomic(path, lines); err != nil {
					t.Fatal(err)
				}
				g.loadUsage()
			}
			before, err := os.Stat(path)
			if err != nil || before.Size() > 24<<20 || len(g.usageRows) != 27 || g.usageDiskLines != 27 || number(g.usageRows[0]["id"]) != 10 {
				t.Fatal(before, err, len(g.usageRows), g.usageDiskLines)
			}
			g.record(obj{"id": 37})
			after, err := os.Stat(path)
			if err != nil || !os.SameFile(before, after) || after.Size() <= before.Size() {
				t.Fatal("append rewrote journal", err)
			}
			next := restartForCheckin(t, g)
			if len(next.usageRows) != 28 || number(next.usageRows[0]["id"]) != 10 || number(next.usageRows[27]["id"]) != 37 {
				t.Fatal("retention changed at restart", len(next.usageRows))
			}
		})
	}
	g := localAccounts(t)
	g.logMax.Store(100)
	for index := 0; index < 120; index++ {
		g.record(obj{"id": index})
	}
	next := &gateway{dir: g.dir}
	next.logMax.Store(100)
	next.loadUsage()
	if len(next.usageRows) != 100 || next.usageDiskLines != 100 || number(next.usageRows[0]["id"]) != 20 {
		t.Fatal("startup line limit", len(next.usageRows), next.usageDiskLines)
	}
}

func auditFeihu(t *testing.T, handler http.HandlerFunc) *gateway {
	t.Helper()
	for _, key := range []string{"FEIHU_SMS_BASE", "FEIHU_API_USER", "FEIHU_API_PASS", "FEIHU_SMS_PROJECT_ID"} {
		t.Setenv(key, "")
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	g := localAccounts(t)
	check(t, request(g, "/admin/feihu/settings", obj{"enabled": true, "user": "u", "pass": "p", "bases": []string{server.URL}, "proxy_slot": "-", "max_attempts": 3}), 200)
	return g
}

func auditRound(t *testing.T, g *gateway, automatic bool) replenishStatus {
	t.Helper()
	if err := g.startReplenish("audit", automatic); err != nil {
		t.Fatal(err)
	}
	defer g.stopReplenish()
	rs := g.feihuState()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		rs.mu.Lock()
		status := rs.status
		rs.mu.Unlock()
		if !status.Running {
			return status
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("replenishment round did not finish")
	return replenishStatus{}
}

func TestAuditFeihuPendingOrderSurvivesRestart(t *testing.T) {
	for _, mode := range []string{"eof", "partial", "partial-http", "partial-read"} {
		t.Run(mode, func(t *testing.T) {
			var orders, releases atomic.Int32
			var reservationPath atomic.Value
			g := auditFeihu(t, func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/login":
					fmt.Fprint(w, `{"code":200,"data":{"token":"test"}}`)
				case "/getPhone":
					orders.Add(1)
					raw, err := os.ReadFile(reservationPath.Load().(string))
					if err != nil || !strings.Contains(string(raw), `"pending_order"`) {
						t.Error("no durable reservation before purchase", err)
					}
					if mode == "eof" {
						conn, _, err := w.(http.Hijacker).Hijack()
						if err != nil {
							t.Error(err)
							return
						}
						conn.Close()
						return
					}
					if mode == "partial-read" {
						w.Header().Set("Content-Length", "1000")
					}
					if mode == "partial-http" {
						w.WriteHeader(503)
					}
					fmt.Fprint(w, `{"code":200,"data":{"order_id":"FH-partial"},"msg":"private vendor text"}`)
				case "/cancelRecv":
					if req.URL.Query().Get("order_id") != "FH-partial" {
						t.Error("order ID lost")
					}
					releases.Add(1)
					fmt.Fprint(w, `{"code":200}`)
				default:
					t.Error(req.URL.Path)
				}
			})
			reservationPath.Store(filepath.Join(g.dir, feihuConfigFile))
			check(t, request(g, "/admin/feihu/settings", obj{"auto_replenish": true, "min_accounts": 5}), 200)
			rs := g.feihuState()
			clock := time.Now()
			rs.now = func() time.Time { return clock }
			remaining := replenishmentMaxOrders
			_, _, err := g.runReplenishAttempt(context.Background(), &remaining, func(string) {})
			if !errors.Is(err, errOrderUnknown) || remaining != replenishmentMaxOrders-1 || rs.status.PendingOrder == nil || orders.Load() != 1 {
				t.Fatal(err, remaining, rs.status.PendingOrder, orders.Load())
			}
			if mode != "eof" && (rs.status.PendingOrder.OrderID != "FH-partial" || releases.Load() != 1 || !strings.Contains(string(encode(rs.status.Logs)), "FH-partial")) {
				t.Fatal(rs.status, releases.Load())
			}
			if strings.Contains(string(encode(rs.status)), "private vendor text") {
				t.Fatal("vendor text leaked")
			}
			ref := rs.status.PendingOrder.Reference
			clock = clock.Add(2 * time.Hour)
			g.checkAutoReplenish()
			if err := g.startReplenish("manual", false); !errors.Is(err, errOrderUnknown) {
				t.Fatal("manual retry bypassed reservation", err)
			}
			check(t, request(g, "/admin/feihu/settings", obj{"max_attempts": 2}), 200)
			next := restartForCheckin(t, g)
			next.cfg.Config.Enabled = true
			next.feihuState().now = rs.now
			if pending := next.feihuState().status.PendingOrder; pending == nil || *pending != *rs.status.PendingOrder {
				t.Fatal("pending order changed on restart", pending)
			}
			next.checkAutoReplenish()
			if err := next.startReplenish("manual", false); !errors.Is(err, errOrderUnknown) {
				t.Fatal("restart bypassed reservation", err)
			}
			_, _, err = next.runReplenishAttempt(context.Background(), &remaining, func(string) {})
			if !errors.Is(err, errOrderUnknown) || orders.Load() != 1 || remaining != replenishmentMaxOrders-1 {
				t.Fatal(err, orders.Load(), remaining)
			}
			check(t, request(next, "/admin/feihu/settings", obj{"verified_order": "wrong"}), 400)
			check(t, request(next, "/admin/feihu/settings", obj{"verified_order": ref}), 200)
			if restartForCheckin(t, next).feihuState().status.PendingOrder != nil {
				t.Fatal("verification did not persist")
			}
		})
	}
}

func TestAuditFeihuCanceledBeforeAndDuringOrder(t *testing.T) {
	for _, path := range []string{"/login", "/getPhone"} {
		t.Run(path, func(t *testing.T) {
			g := localAccounts(t)
			rs := g.feihuState()
			rs.cfg.User, rs.cfg.Pass = "demo", "private"
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			reviewClient(g, func(req *http.Request) (*http.Response, error) {
				if req.URL.Path == path {
					cancel()
					return nil, ctx.Err()
				}
				return reviewResponse(`{"code":200,"data":{"token":"session"}}`)
			})
			remaining := replenishmentMaxOrders
			_, _, err := g.runReplenishAttempt(ctx, &remaining, func(string) {})
			purchased := path == "/getPhone"
			if !errors.Is(err, context.Canceled) || errors.Is(err, errOrderUnknown) || (rs.status.PendingOrder != nil) != purchased || (remaining == replenishmentMaxOrders-1) != purchased {
				t.Fatal(err, rs.status.PendingOrder, remaining)
			}
		})
	}
}

func TestAuditFeihuStockWaitsAndRejections(t *testing.T) {
	for _, mode := range []string{"retry", "cancel", "reject"} {
		t.Run(mode, func(t *testing.T) {
			var orders atomic.Int32
			g := auditFeihu(t, func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == "/login" {
					fmt.Fprint(w, `{"code":200,"data":{"token":"test"}}`)
					return
				}
				count := orders.Add(1)
				switch {
				case mode == "reject":
					fmt.Fprint(w, `{"code":200,"msg":"余额不足 private"}`)
				case count <= 3:
					fmt.Fprint(w, `{"code":200,"msg":"当前项目暂无可用号码"}`)
				default:
					fmt.Fprint(w, `{"code":400,"msg":"private"}`)
				}
			})
			rs := g.feihuState()
			clock := time.Now()
			rs.now = func() time.Time { return clock }
			rs.status.NextRetryAt = clock.Add(time.Hour).Unix()
			rs.sleep = func(ctx context.Context, delay time.Duration) {
				rs.mu.Lock()
				if delay != time.Minute || rs.status.NextRetryAt != clock.Add(delay).Unix() || rs.status.Attempt != 1 {
					t.Error("incorrect wait schedule", delay, rs.status)
				}
				clock = clock.Add(delay)
				rs.mu.Unlock()
				if mode == "cancel" {
					g.stopReplenish()
				}
			}
			status := auditRound(t, g, false)
			if status.NextRetryAt != 0 || status.Phase != "failed" || status.PendingOrder != nil || strings.Contains(status.LastError, "private") {
				t.Fatal(status)
			}
			switch mode {
			case "reject":
				if orders.Load() != 1 || !strings.Contains(status.LastError, "余额不足") || status.NoPhoneWaits != 0 {
					t.Fatal(status, orders.Load())
				}
			case "cancel":
				if orders.Load() != 1 || status.NoPhoneWaits != 1 || !strings.Contains(status.LastError, "取消") {
					t.Fatal(status, orders.Load())
				}
			case "retry":
				if orders.Load() != 6 || status.Attempt != 3 || status.NoPhoneWaits != 3 {
					t.Fatal(status, orders.Load())
				}
			}
		})
	}
}

func TestAuditFeihuBusinessRejections(t *testing.T) {
	g := localAccounts(t)
	var message string
	fc := reviewClient(g, func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/login" {
			return reviewResponse(`{"code":200,"data":{"token":"session"}}`)
		}
		return reviewResponse(string(encode(obj{"code": 200, "msg": message + " sensitive"})))
	})
	for _, message = range []string{"余额不足", "额度不足", "密码", "账号", "项目", "冻结", "停用", "封禁", "权限", "无效", "错误", "拉黑", "TOKEN", "余额不足 暂无号码"} {
		_, err := fc.startOrder(context.Background(), "user", "pass", 1)
		if !errors.Is(err, errFeihuRejected) || isReplenishOrderRetryable(err) || errors.Is(err, errOrderUnknown) || strings.Contains(err.Error(), "sensitive") {
			t.Fatal(message, err)
		}
	}
}

func TestAuditFeihuLocalFailuresStopPurchases(t *testing.T) {
	for _, mode := range []string{"slot", "directory", "reservation", "save"} {
		t.Run(mode, func(t *testing.T) {
			var orders, releases atomic.Int32
			g := auditFeihu(t, func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/login":
					fmt.Fprint(w, `{"code":200,"data":{"token":"test"}}`)
				case "/getPhone":
					orders.Add(1)
					fmt.Fprint(w, `{"code":200,"data":{"order_id":"FH-local","phone":"13800000000"}}`)
				case "/getMessage":
					fmt.Fprint(w, `{"code":200,"data":{"status":3,"code":"123456"}}`)
				case "/cancelRecv":
					releases.Add(1)
					fmt.Fprint(w, `{"code":200}`)
				}
			})
			rs := g.feihuState()
			rs.browserRunner = func(ctx context.Context, proxy string, run func(browserDriver) error) error {
				return run(fakeBrowserDriver{})
			}
			rs.smsSendOverride = func(context.Context, route, string, string) error { return nil }
			want := int32(0)
			switch mode {
			case "slot":
				g.cfg.Slots = []Slot{{ID: "full", URL: "http://127.0.0.1:1", Enabled: true, Max: 1}}
				g.accounts["one"].Slot = "full"
				rs.cfg.ProxySlot = "full"
			case "directory":
				if err := os.Rename(filepath.Join(g.dir, "raccoon"), filepath.Join(g.dir, "saved")); err != nil {
					t.Fatal(err)
				}
			case "reservation":
				if err := os.Rename(rs.path(g), filepath.Join(g.dir, "saved.json")); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(rs.path(g), 0700); err != nil {
					t.Fatal(err)
				}
			case "save":
				want = 1
				auth := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					fmt.Fprint(w, `{"code":0,"data":{"uid":"blocked","access_token":"token"}}`)
				}))
				defer auth.Close()
				g.auth = auth.URL
				if err := os.Mkdir(g.path("blocked"), 0700); err != nil {
					t.Fatal(err)
				}
			}
			status := auditRound(t, g, false)
			if status.Phase != "failed" || status.LastError == "" || status.Attempt > 1 || orders.Load() != want || releases.Load() != want {
				t.Fatal(status, orders.Load(), releases.Load())
			}
			if mode == "save" && !strings.Contains(status.LastError, "cannot persist account") {
				t.Fatal("local failure detail lost", status.LastError)
			}
		})
	}
}

func TestAuditFeihuReleaseOnBrowserFailure(t *testing.T) {
	for _, mode := range []string{"cancel", "launch_failed", "no_number", "stopped"} {
		t.Run(mode, func(t *testing.T) {
			var releases, orders, browsers atomic.Int32
			g := auditFeihu(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/login":
					fmt.Fprint(w, `{"code":200,"data":{"token":"test"}}`)
				case "/getPhone":
					orders.Add(1)
					if mode == "no_number" {
						fmt.Fprint(w, `{"code":400,"msg":"no phone"}`)
						return
					}
					fmt.Fprint(w, `{"code":200,"data":{"order_id":"lease-1","phone":"13800000000"}}`)
				case "/cancelRecv":
					if r.URL.Query().Get("order_id") != "lease-1" {
						t.Error("wrong order")
					}
					releases.Add(1)
					fmt.Fprint(w, `{"code":200}`)
				default:
					t.Error(r.URL.Path)
				}
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			g.feihuState().browserRunner = func(ctx context.Context, proxy string, run func(browserDriver) error) error {
				browsers.Add(1)
				if mode == "stopped" {
					g.mu.Lock()
					g.cfg.Config.Stop = true
					g.mu.Unlock()
				}
				if mode == "cancel" {
					cancel()
					return run(fakeBrowserDriver{})
				}
				return errors.New("browser unavailable")
			}
			remaining := 3
			_, _, err := g.runReplenishAttempt(ctx, &remaining, func(string) {})
			wantRelease := int32(1)
			if mode == "no_number" || mode == "stopped" {
				wantRelease = 0
			}
			if err == nil || orders.Load() != 1 || releases.Load() != wantRelease || (mode == "no_number") != (browsers.Load() == 0) {
				t.Fatal(err, orders.Load(), releases.Load(), browsers.Load())
			}
		})
	}
}

func TestAuditFeihuUncertainStopsRound(t *testing.T) {
	var orders atomic.Int32
	g := auditFeihu(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/login" {
			fmt.Fprint(w, `{"code":200,"data":{"token":"test"}}`)
			return
		}
		orders.Add(1)
		fmt.Fprint(w, `{"code":500,"msg":"unknown"}`)
	})
	rs := g.feihuState()
	rs.browserRunner = func(ctx context.Context, proxy string, run func(browserDriver) error) error {
		return run(fakeBrowserDriver{})
	}
	if err := g.startReplenish("test", false); err != nil {
		t.Fatal(err)
	}
	defer g.stopReplenish()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		rs.mu.Lock()
		running, phase := rs.status.Running, rs.status.Phase
		rs.mu.Unlock()
		if !running {
			if phase != "failed" || orders.Load() != 1 {
				t.Fatal(phase, orders.Load())
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("uncertain order entered retry loop")
}

func TestAuditFeihuTokenDeniedDoesNotReplayPurchase(t *testing.T) {
	var orders, logins atomic.Int32
	g := auditFeihu(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/login" {
			logins.Add(1)
			fmt.Fprint(w, `{"code":200,"data":{"token":"test"}}`)
			return
		}
		orders.Add(1)
		fmt.Fprint(w, `{"code":400,"msg":"Token invalid"}`)
	})
	fc := g.feihuState().fc
	for range 2 {
		body, err := fc.authed(context.Background(), "u", "p", "/getPhone", nil)
		if err != nil || codeNum(body["code"]) != 400 {
			t.Fatal(body, err)
		}
	}
	if logins.Load() != 2 || orders.Load() != 2 {
		t.Fatal(logins.Load(), orders.Load())
	}
}

func TestAuditCDPLoopbackOnly(t *testing.T) {
	good := "ws://127.0.0.1:9222/devtools/page/one"
	for _, address := range []string{"ws://example.org:9222/x", "ws://localhost:9222/x", "ws://127.0.0.1:9223/x", "ws://user@127.0.0.1:9222/x", "wss://127.0.0.1:9222/x", "ws://[::1]:9222/x"} {
		for _, kind := range []string{"page", "browser"} {
			target := obj{"type": kind, "webSocketDebuggerUrl": address}
			if got, err := parseCDPList(encode([]obj{target}), 9222); err == nil || got != "" {
				t.Error("untrusted CDP target", got)
			}
			if got, err := parseCDPList(encode([]obj{target, {"type": "page", "webSocketDebuggerUrl": good}}), 9222); err != nil || got != good {
				t.Error("valid target skipped", got, err)
			}
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, address := range []string{"ws://outside.invalid:9222/x", "ws://127.0.0.1@outside.invalid:9222/x"} {
		if _, err := dialCDP(ctx, address); err == nil || errors.Is(err, context.Canceled) {
			t.Error("attempted external dial", err)
		}
	}
}

func auditCDPDriver(t *testing.T, evaluate func(string) string) *replenishBrowserDriver {
	t.Helper()
	local, remote := net.Pipe()
	client := func(conn net.Conn) *cdpClient {
		return &cdpClient{conn: conn, br: bufio.NewReader(conn), pending: map[int]chan cdpReply{}, closed: make(chan struct{})}
	}
	cdp, peer := client(local), client(remote)
	go cdp.readLoop()
	var group sync.WaitGroup
	group.Add(1)
	go func() {
		defer group.Done()
		for {
			_, frame, err := peer.readFrame()
			if err != nil {
				return
			}
			var command obj
			if err := decode(frame, &command); err != nil {
				t.Error(err)
				return
			}
			result := obj{}
			switch command["method"] {
			case "Runtime.evaluate":
				result["result"] = obj{"value": evaluate(str(object(command["params"])["expression"]))}
			case "Page.navigate":
			default:
				t.Error("unexpected browser input", command["method"])
			}
			if peer.writeFrame(1, encode(obj{"id": command["id"], "result": result})) != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { cdp.Close(); peer.Close(); group.Wait() })
	return &replenishBrowserDriver{cdp: cdp, origin: "https://gateway.example"}
}

func TestAuditCDPClaimCompletionAndVerifyGuard(t *testing.T) {
	for _, key := range []string{"granted_points", "points", "error"} {
		t.Run(key, func(t *testing.T) {
			driver := auditCDPDriver(t, func(expr string) string {
				if key == "error" {
					return `{"status":"error","done":true,"message":"terminal failure"}`
				}
				return string(encode(obj{"status": "claimed", key: 51.25}))
			})
			out, err := driver.runClaimPage(context.Background(), "https://gateway.example/daily-claim", time.Second, func(string) {})
			if key == "error" {
				if err == nil || err.Error() != "terminal failure" {
					t.Fatal(out, err)
				}
			} else if err != nil || number(out["granted_points"]) != 51.25 {
				t.Fatal(out, err)
			}
		})
	}
	for _, path := range []string{"/daily-claim", "/captcha.html"} {
		driver := auditCDPDriver(t, func(expr string) string {
			for _, guard := range []string{"location.pathname", path, "aliyunCaptcha-window-popup", "getComputedStyle"} {
				if !strings.Contains(expr, guard) {
					t.Error("missing click guard", guard)
				}
			}
			return ""
		})
		if driver.clickVerify(context.Background(), path) {
			t.Error("clicked without visible verify target")
		}
	}
}

func TestAuditXvfbReservationsAndOwnership(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, ".X11-unix"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{".X99-lock", filepath.Join(".X11-unix", "X100")} {
		if err := os.WriteFile(filepath.Join(dir, path), []byte("busy"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	reservations := make(chan xvfbDisplay, 24)
	for range cap(reservations) {
		go func() {
			display, err := reserveXvfbDisplay(dir)
			if err != nil {
				t.Error(err)
			}
			reservations <- display
		}()
	}
	seen := map[int]bool{}
	for range cap(reservations) {
		display := <-reservations
		defer display.release()
		if display.number <= 100 || seen[display.number] {
			t.Errorf("display collision: %d", display.number)
		}
		seen[display.number] = true
		if err := os.WriteFile(display.lock, []byte("   1234\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if !display.ownedBy(1234) || display.ownedBy(123) {
			t.Fatal("incorrect lock ownership")
		}
	}
}

func TestAuditBrowserHelperProcess(t *testing.T) {
	switch os.Getenv("RACCOON_AUDIT_HELPER") {
	case "browser":
		child := exec.Command(os.Args[0], "-test.run=^TestAuditBrowserHelperProcess$")
		child.Env = append(os.Environ(), "RACCOON_AUDIT_HELPER=renderer")
		child.Stdout = os.Stdout
		if err := child.Run(); err != nil {
			t.Fatal(err)
		}
	case "renderer":
		fmt.Println("ready")
		time.Sleep(15 * time.Second)
	case "display":
		signal.Ignore(syscall.SIGTERM)
		fmt.Println("ready")
		time.Sleep(15 * time.Second)
	}
}

func TestAuditBrowserTreeAndDisplayStop(t *testing.T) {
	for _, kind := range []string{"browser", "display"} {
		t.Run(kind, func(t *testing.T) {
			if kind == "display" && runtime.GOOS == "windows" {
				t.Skip("Xvfb is Unix-only")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAuditBrowserHelperProcess$")
			cmd.Env = append(os.Environ(), "RACCOON_AUDIT_HELPER="+kind)
			if kind == "browser" && configureBrowserProcess(cmd) != (runtime.GOOS != "windows") {
				t.Fatal("wrong process group configuration")
			}
			pipe, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			reader := bufio.NewReader(pipe)
			if line, err := reader.ReadString('\n'); err != nil || strings.TrimSpace(line) != "ready" {
				cancel()
				_ = cmd.Wait()
				t.Fatal(line, err)
			}
			if kind == "display" {
				dir := t.TempDir()
				display := xvfbDisplay{lock: filepath.Join(dir, "lock"), socket: filepath.Join(dir, "socket")}
				for _, path := range []string{display.lock, display.socket} {
					if err := os.WriteFile(path, []byte(strconv.Itoa(cmd.Process.Pid)), 0600); err != nil {
						t.Fatal(err)
					}
				}
				before := time.Now()
				display.stop(cmd)
				if time.Since(before) < time.Second {
					t.Error("no SIGTERM grace period")
				}
				for _, path := range []string{display.lock, display.socket} {
					if _, err := os.Stat(path); !os.IsNotExist(err) {
						t.Error("stale Xvfb file", path)
					}
				}
				return
			}
			cancel()
			closed := make(chan error, 1)
			go func() { _, err := io.Copy(io.Discard, reader); closed <- err }()
			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Error("renderer kept its inherited pipe open")
			}
			_ = cmd.Wait()
		})
	}
}

func TestAuditBrowserProfileCleanup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "profile")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	file, err := os.Create(filepath.Join(dir, "open"))
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	go func() { time.Sleep(40 * time.Millisecond); _ = file.Close(); close(closed) }()
	removeBrowserProfile(dir)
	<-closed
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("profile directory leaked", err)
	}
}
