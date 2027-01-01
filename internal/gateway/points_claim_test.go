package gateway

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func adminClaimRequest(g *gateway, method, path string, data any, origin string) *httptest.ResponseRecorder {
	var body []byte
	if data != nil {
		body = encode(data)
	}
	r := httptest.NewRequest(method, path, bytes.NewReader(body))
	r.Header.Set("Authorization", "Bearer admin")
	r.Header.Set("X-Raccoon-Admin", "1")
	if origin != "" {
		r.Header.Set("Origin", origin)
	}
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	return w
}

func TestGrantPostedV1ForbiddenFallsBackToV2PagingLimit(t *testing.T) {
	today := time.Now().In(beijing).Format(time.DateOnly)
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/points/v1/bills") {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `{"message":"v1 forbidden"}`)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/points/v2/bills") {
			if r.URL.Query().Get("paging.limit") != "100" || r.URL.Query().Get("type") != "income" {
				t.Fatalf("unexpected v2 query: %s", r.URL.RawQuery)
			}
			fmt.Fprintf(w, `{"data":{"items":[{"event_name":"每日积分发放","created_at":%q,"points":5}]}}`, today)
			return
		}
		t.Fatalf("unexpected upstream request: %s", r.URL.Path)
	})
	points, p := g.grantPosted(context.Background(), g.accounts["one"], today)
	if p != nil || points != 5 {
		t.Fatalf("grantPosted = %v, %v", points, p)
	}
}

func TestBalanceSingleflightTTLAndForce(t *testing.T) {
	var calls atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/balance") {
			calls.Add(1)
			time.Sleep(30 * time.Millisecond)
			fmt.Fprint(w, `{"data":{"available_points":42,"daily_points":4}}`)
			return
		}
		t.Fatalf("unexpected upstream request: %s", r.URL.Path)
	})
	g.cfg.Config.BalanceCacheTTLSeconds = 300
	a := g.accounts["one"]
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, p := g.balance(context.Background(), a); p != nil {
				t.Errorf("balance: %v", p)
			}
		}()
	}
	wg.Wait()
	if got := calls.Load(); got != 1 {
		t.Fatalf("singleflight upstream calls = %d, want 1", got)
	}
	if _, p := g.balance(context.Background(), a); p != nil {
		t.Fatal(p)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("TTL cache upstream calls = %d, want 1", got)
	}
	if _, p := g.balanceForce(context.Background(), a, true); p != nil {
		t.Fatal(p)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("forced upstream calls = %d, want 2", got)
	}
}

func TestClaimTicketStrictOriginSingleUseTTLAndScript(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { t.Fatalf("unexpected upstream request: %s", r.URL.Path) })
	issued := adminClaimRequest(g, http.MethodPost, "/admin/accounts/claim-ticket", obj{"uid": "one"}, "")
	if issued.Code != http.StatusOK {
		t.Fatalf("issue status = %d: %s", issued.Code, issued.Body)
	}
	var ticket obj
	if err := decode(issued.Body.Bytes(), &ticket); err != nil {
		t.Fatal(err)
	}
	value := str(ticket["ticket"])
	if value == "" || str(ticket["claim_url"]) != g.origin+"/work/home#rc_ticket="+value {
		t.Fatalf("bad ticket response: %v", ticket)
	}
	for _, origin := range []string{"", "https://evil.example"} {
		w := adminClaimRequest(g, http.MethodGet, "/claim/bm/"+value, nil, origin)
		if w.Code != http.StatusForbidden {
			t.Fatalf("origin %q status = %d", origin, w.Code)
		}
	}
	valid := adminClaimRequest(g, http.MethodGet, "/claim/bm/"+value, nil, g.origin)
	if valid.Code != http.StatusOK || !strings.Contains(valid.Body.String(), `"access_token":"up-token"`) {
		t.Fatalf("valid exchange: %d %s", valid.Code, valid.Body)
	}
	second := adminClaimRequest(g, http.MethodGet, "/claim/bm/"+value, nil, g.origin)
	if second.Code != http.StatusNotFound {
		t.Fatalf("second exchange status = %d", second.Code)
	}

	issued = adminClaimRequest(g, http.MethodPost, "/admin/accounts/claim-ticket", obj{"uid": "one"}, "")
	if issued.Code != http.StatusOK {
		t.Fatal(issued.Body)
	}
	if err := decode(issued.Body.Bytes(), &ticket); err != nil {
		t.Fatal(err)
	}
	value = str(ticket["ticket"])
	g.mu.Lock()
	item := g.claimTickets[value]
	item.ExpiresAt = time.Now().Add(-time.Second)
	g.claimTickets[value] = item
	g.mu.Unlock()
	expired := adminClaimRequest(g, http.MethodGet, "/claim/bm/"+value, nil, g.origin)
	if expired.Code != http.StatusNotFound {
		t.Fatalf("expired ticket status = %d", expired.Code)
	}
	script := adminClaimRequest(g, http.MethodGet, g.localOrigin()+"/claim/stay.user.js", nil, "")
	if script.Code != http.StatusOK || script.Header().Get("Cache-Control") != "no-store" || !strings.Contains(script.Body.String(), "@match        https://xiaohuanxiong.com/work/home*") || !strings.Contains(script.Body.String(), g.localOrigin()) || strings.Contains(script.Body.String(), g.origin) || !strings.Contains(script.Body.String(), "/claim/bm/") {
		t.Fatalf("bad script response: %d %s", script.Code, script.Body)
	}
	if strings.Contains(script.Body.String(), "up-token") {
		t.Fatal("userscript leaked account token")
	}
}

func TestWalletBreakdownAndEarliestDailyExpiry(t *testing.T) {
	future := time.Now().Add(2 * time.Hour).Unix()
	wallet := walletSummary(obj{"daily_points": 10, "monthly_points": 20, "reward_points": 30, "topup_points": 40, "daily_points_frozen": 2, "topup_frozen": 4})
	if number(wallet["daily"]) != 10 || number(wallet["monthly"]) != 20 || number(wallet["reward"]) != 30 || number(wallet["topup"]) != 40 || number(object(wallet["frozen"])["daily"]) != 2 {
		t.Fatalf("wallet = %v", wallet)
	}
	expiry := earliestDailyExpiry([]any{obj{"biz_type": "daily_grant", "points": 3, "expire_at": future + 3600}, obj{"event_name": "每日积分发放", "points": 4, "expired_at": future}, obj{"event_name": "每日积分发放", "points": 5, "expire_at": future}, obj{"biz_type": "daily_grant", "points": 99, "expire_at": time.Now().Add(-time.Hour).Unix()}})
	if int64(number(expiry["expire_at"])) != future || number(expiry["points"]) != 9 {
		t.Fatalf("expiry = %v", expiry)
	}
}
