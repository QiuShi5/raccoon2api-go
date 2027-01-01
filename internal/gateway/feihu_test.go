package gateway

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestFeihuClientProtocolAndFallback(t *testing.T) {
	var logins, getPhones, getMessages, cancels atomic.Int32
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch r.URL.Path {
		case "/login":
			logins.Add(1)
			if q.Get("user") != "alice" || q.Get("pass") != "secret123" {
				fmt.Fprint(w, `{"code":400,"msg":"bad credentials"}`)
				return
			}
			fmt.Fprintf(w, `{"code":200,"data":{"token":"tok-%d"}}`, logins.Load())
		case "/userInfo":
			if !strings.HasPrefix(q.Get("token"), "tok-") {
				fmt.Fprint(w, `{"code":401,"msg":"invalid token"}`)
				return
			}
			fmt.Fprint(w, `{"code":200,"data":{"money":"88.5","max_num":100,"available_num":20}}`)
		case "/getPhone":
			getPhones.Add(1)
			fmt.Fprintf(w, `{"code":200,"data":{"phone":"1380013800%d","order_id":"ord-%d"}}`, getPhones.Load(), getPhones.Load())
		case "/getMessage":
			getMessages.Add(1)
			fmt.Fprint(w, `{"code":200,"data":{"status":3,"code":"482917","message":"您的验证码是482917"}}`)
		case "/cancelRecv":
			cancels.Add(1)
			fmt.Fprint(w, `{"code":200,"msg":"OK"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer fake.Close()

	fc := newFeihuClient()
	// First base is a closed port -> must fall back to fake.
	fc.bases = []string{"http://127.0.0.1:1/api", fake.URL}
	fc.pollState = map[string]feihuPollEntry{}

	info, err := fc.test(context.Background(), "alice", "secret123")
	if err != nil || numAny(info["balance"]) != 88.5 {
		t.Fatalf("test connection failed: %v %v", info, err)
	}
	// Second call uses cached token (no extra login).
	_, _ = fc.test(context.Background(), "alice", "secret123")
	if logins.Load() != 1 {
		t.Fatalf("expected token cached, got %d logins", logins.Load())
	}

	// Force token invalidation on next request.
	fc.mu.Lock()
	saved := fc.token
	fc.token = ""
	fc.mu.Unlock()
	order, err := fc.startOrder(context.Background(), "alice", "secret123", 11825)
	if err != nil || order.Phone != "13800138001" || order.OrderID != "ord-1" {
		t.Fatalf("startOrder failed: %+v %v", order, err)
	}
	if logins.Load() != 2 {
		t.Fatalf("expected re-login, got %d", logins.Load())
	}

	// Poll twice rapidly: second call must be throttled (served from cache).
	r1, err := fc.pollMessage(context.Background(), "alice", "secret123", order.OrderID)
	r2, err2 := fc.pollMessage(context.Background(), "alice", "secret123", order.OrderID)
	if err != nil || err2 != nil || r1.Code != "482917" || r2.Code != "482917" {
		t.Fatalf("poll failed: %+v %+v %v %v", r1, r2, err, err2)
	}
	if getMessages.Load() != 1 {
		t.Fatalf("expected polling throttled to 1 HTTP request, got %d", getMessages.Load())
	}

	fc.releaseOrder(context.Background(), "alice", "secret123", order.OrderID)
	time.Sleep(50 * time.Millisecond)
	if cancels.Load() != 1 {
		t.Fatalf("expected 1 cancelRecv, got %d", cancels.Load())
	}
	_ = saved
}

func TestFeihuStartOrderAcceptsCompatibleSuccessEnvelope(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/login":
			fmt.Fprint(w, `{"code":200,"data":{"token":"tok"}}`)
		case "/getPhone":
			fmt.Fprint(w, `{"code":0,"data":{"phone_num":"13800138000","orderId":"order-compat"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	fc := newFeihuClient()
	fc.bases = []string{server.URL}
	order, err := fc.startOrder(context.Background(), "user", "pass", 11825)
	if err != nil {
		t.Fatalf("compatible success envelope was rejected: %v", err)
	}
	if order == nil || order.Phone != "13800138000" || order.OrderID != "order-compat" {
		t.Fatalf("unexpected order: %+v", order)
	}
}

func TestFeihuStartOrderReportsExplicitNoNumberSeparately(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/login" {
			fmt.Fprint(w, `{"code":200,"data":{"token":"tok"}}`)
			return
		}
		fmt.Fprint(w, `{"code":0,"msg":"暂无可用号码","data":{}}`)
	}))
	defer server.Close()
	fc := newFeihuClient()
	fc.bases = []string{server.URL}
	_, err := fc.startOrder(context.Background(), "user", "pass", 11825)
	if !errors.Is(err, errNoPhoneAvailable) {
		t.Fatalf("expected explicit no-number error, got %v", err)
	}
}

func TestReplenishOrderRetryPolicy(t *testing.T) {
	if isReplenishOrderRetryable(errOrderUnknown) || !isReplenishOrderRetryable(errNoPhoneAvailable) {
		t.Fatal("only a definite lack of numbers may enter the order retry loop")
	}
	if isReplenishOrderRetryable(errors.New("invalid credentials")) {
		t.Fatal("unrelated errors must not enter order retry loop")
	}
	if replenishRoundTimeout != time.Hour || replenishOrderRetryInterval != time.Minute {
		t.Fatalf("retry policy is %v round / %v interval, want 1h / 1m", replenishRoundTimeout, replenishOrderRetryInterval)
	}
}

func TestFeihuTimeoutNeverRetriesOtherBase(t *testing.T) {
	var secondHits atomic.Int32
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		secondHits.Add(1)
		fmt.Fprint(w, `{"code":200,"data":{"token":"should-not-be-used"}}`)
	}))
	defer second.Close()

	// Slow server that delays response beyond client timeout (request already sent).
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(800 * time.Millisecond)
		fmt.Fprint(w, `{"code":200,"data":{"token":"slow-token"}}`)
	}))
	defer slow.Close()

	fc := newFeihuClient()
	fc.bases = []string{slow.URL, second.URL}
	fc.httpClient.Timeout = 200 * time.Millisecond

	_, err := fc.login(context.Background(), "u", "p")
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if secondHits.Load() != 0 {
		t.Fatalf("timeout MUST NOT retry on fallback base (duplicate order risk), but got %d hits", secondHits.Load())
	}
}

func TestProxyBridgeHTTPCONNECT(t *testing.T) {
	// Local TCP echo backend acting as HTTPS endpoint.
	echoLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echoLn.Close()
	go func() {
		for {
			c, err := echoLn.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(c)
		}
	}()

	// Upstream HTTP proxy requiring Basic auth.
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("u:p"))
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "connect only", 405)
			return
		}
		if r.Header.Get("Proxy-Authorization") != wantAuth {
			http.Error(w, "unauthorized", 407)
			return
		}
		target, err := net.DialTimeout("tcp", r.Host, 3*time.Second)
		if err != nil {
			http.Error(w, "unreachable", 502)
			return
		}
		hj := w.(http.Hijacker)
		client, _, _ := hj.Hijack()
		_, _ = client.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))
		go func() { _, _ = io.Copy(target, client) }()
		_, _ = io.Copy(client, target)
	}))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL)
	upstreamProxy := fmt.Sprintf("http://u:p@%s", u.Host)

	br, err := startProxyBridge(upstreamProxy)
	if err != nil {
		t.Fatal(err)
	}
	defer br.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	d := net.Dialer{}
	conn, err := d.DialContext(ctx, "tcp", fmt.Sprintf("127.0.0.1:%d", br.Port()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	echoPort := echoLn.Addr().(*net.TCPAddr).Port
	fmt.Fprintf(conn, "CONNECT 127.0.0.1:%d HTTP/1.1\r\nHost: 127.0.0.1:%d\r\n\r\n", echoPort, echoPort)
	brd := bufio.NewReader(conn)
	resp, err := http.ReadResponse(brd, &http.Request{Method: "CONNECT"})
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("bridge CONNECT failed: %v %+v", err, resp)
	}
	_, _ = conn.Write([]byte("ping"))
	buf := make([]byte, 4)
	if _, err := io.ReadFull(brd, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("tunnel echo failed: %q %v", buf, err)
	}
}

func TestFeihuReplenishFlowAndPhoneSwitch(t *testing.T) {
	// A developer's real provider settings must never override this local server.
	for _, k := range []string{"FEIHU_SMS_BASE", "FEIHU_API_USER", "FEIHU_API_PASS", "FEIHU_SMS_PROJECT_ID"} {
		t.Setenv(k, "")
	}
	var releasedOrders []string
	orderSeq := 0
	fakeFeihu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch r.URL.Path {
		case "/login":
			fmt.Fprint(w, `{"code":200,"data":{"token":"fh-tok"}}`)
		case "/userInfo":
			fmt.Fprint(w, `{"code":200,"data":{"money":"50","max_num":10,"available_num":5}}`)
		case "/getPhone":
			orderSeq++
			fmt.Fprintf(w, `{"code":200,"data":{"phone":"1390000%04d","order_id":"FH-%d"}}`, orderSeq, orderSeq)
		case "/getMessage":
			code := "654321"
			if q.Get("order_id") == "FH-1" {
				code = "111111"
			}
			fmt.Fprintf(w, `{"code":200,"data":{"status":3,"code":"%s"}}`, code)
		case "/cancelRecv":
			releasedOrders = append(releasedOrders, q.Get("order_id"))
			fmt.Fprint(w, `{"code":200,"msg":"ok"}`)
		}
	}))
	defer fakeFeihu.Close()

	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/web/auth/v1/send_sms" {
			// Simulate phone FH-1 hitting daily flow control; FH-2 succeeds.
			if len(releasedOrders) == 0 {
				fmt.Fprint(w, `{"code":"BUSINESS_LIMIT_CONTROL","message":"触发号码天级流控 Permits:40"}`)
				return
			}
			fmt.Fprint(w, `{"code":0}`)
			return
		}
		if r.URL.Path == "/api/web/auth/v1/login_with_sms" {
			fmt.Fprint(w, `{"code":0,"data":{"uid":"feihu-user-1","access_token":"feihu-at","refresh_token":"feihu-rt"}}`)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/user_info") {
			fmt.Fprint(w, `{"code":0,"data":{"id":"feihu-user-1","name":"自动补号"}}`)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/balance") {
			fmt.Fprint(w, `{"code":0,"data":{"available_points":250}}`)
			return
		}
		http.NotFound(w, r)
	})

	// Configure Feihu through admin API.
	w := request(g, "/admin/feihu/settings", obj{
		"enabled": true, "user": "testuser", "pass": "supersecret", "project_id": 11825,
		"bases": []string{fakeFeihu.URL}, "auto_replenish": true, "min_accounts": 3, "proxy_slot": "-",
	})
	check(t, w, 200)
	var public obj
	_ = decode(w.Body.Bytes(), &public)
	feihuView := object(public["feihu"])
	if feihuView["user"] != "te***er" || strings.Contains(fmt.Sprint(public), "supersecret") {
		t.Fatalf("password or account leaked in public state: %v", feihuView)
	}

	// Verify test connection endpoint works with saved credentials.
	w = request(g, "/admin/feihu/test", obj{})
	check(t, w, 200)

	// Inject captcha override so no real browser window opens.
	rs := g.feihuState()
	rs.browserRunner = func(ctx context.Context, proxyURL string, run func(browserDriver) error) error {
		return run(fakeBrowserDriver{})
	}

	// Trigger replenish.
	w = request(g, "/admin/feihu/start", obj{})
	check(t, w, 200)

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		w = request(g, "/admin/feihu", nil)
		var st obj
		_ = decode(w.Body.Bytes(), &st)
		status := object(st["status"])
		if status["running"] == false {
			if status["phase"] != "ok" {
				t.Fatalf("replenish failed: %v", st)
			}
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if g.accounts["feihu-user-1"] == nil || g.accounts["feihu-user-1"].Access != "feihu-at" {
		t.Fatal("account was not saved after SMS login")
	}
	if number(g.accounts["feihu-user-1"].Balance["available_points"]) != 250 || g.accounts["feihu-user-1"].CreditAt == 0 {
		t.Fatalf("expected balance queried after replenish, got %+v credit_at=%d", g.accounts["feihu-user-1"].Balance, g.accounts["feihu-user-1"].CreditAt)
	}
	// FH-1 failed daily limit -> released. FH-2 succeeded -> released at end too.
	if len(releasedOrders) != 2 || releasedOrders[0] != "FH-1" || releasedOrders[1] != "FH-2" {
		t.Fatalf("unexpected released orders: %v", releasedOrders)
	}
}

func TestCheckAutoReplenishTrigger(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) })
	// Account "one" exists from setup; add a second disabled account so usable=1.
	rs := g.feihuState()
	rs.mu.Lock()
	rs.cfg.Enabled = true
	rs.cfg.User = "u"
	rs.cfg.Pass = "p"
	rs.cfg.AutoReplenish = true
	rs.cfg.MinAccounts = 5
	rs.status.Running = true // busy -> must not start another
	rs.mu.Unlock()

	// Mark running: checkAutoReplenish should be a no-op and not panic.
	g.checkAutoReplenish()
	rs.mu.Lock()
	r := rs.status.Running
	rs.mu.Unlock()
	if !r {
		t.Fatal("expected running state unchanged while busy")
	}
}

type fakeBrowserDriver struct{}

func (fakeBrowserDriver) sendWithCaptcha(ctx context.Context, sendFn func(string) error, onPhase func(string)) error {
	return sendFn("test-captcha-param")
}

func TestProxyBridgeSocks5(t *testing.T) {
	// Echo server target
	echoLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echoLn.Close()
	go func() {
		for {
			c, e := echoLn.Accept()
			if e != nil {
				return
			}
			go func(c net.Conn) { defer c.Close(); _, _ = io.Copy(c, c) }(c)
		}
	}()

	// Minimal SOCKS5 server with username/password auth, ATYP=0x03 domain support.
	s5Ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer s5Ln.Close()
	go func() {
		for {
			c, e := s5Ln.Accept()
			if e != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				h := make([]byte, 2)
				io.ReadFull(c, h)
				m := make([]byte, int(h[1]))
				io.ReadFull(c, m)
				c.Write([]byte{5, 2}) // choose user/pass
				uh := make([]byte, 2)
				io.ReadFull(c, uh)
				ub := make([]byte, int(uh[1]))
				io.ReadFull(c, ub)
				pl := make([]byte, 1)
				io.ReadFull(c, pl)
				pb := make([]byte, int(pl[0]))
				io.ReadFull(c, pb)
				if string(ub) != "su" || string(pb) != "sp" {
					c.Write([]byte{1, 1})
					return
				}
				c.Write([]byte{1, 0})
				rh := make([]byte, 5)
				io.ReadFull(c, rh)
				dlen := int(rh[4])
				rest := make([]byte, dlen+2)
				io.ReadFull(c, rest)
				port := int(rest[dlen])<<8 | int(rest[dlen+1])
				target, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 3*time.Second)
				if err != nil {
					c.Write([]byte{5, 5, 0, 1, 0, 0, 0, 0, 0, 0})
					return
				}
				defer target.Close()
				c.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0})
				go io.Copy(target, c)
				io.Copy(c, target)
			}(c)
		}
	}()

	br, err := startProxyBridge("socks5://" + url.UserPassword("su", "sp").String() + "@" + s5Ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer br.Close()

	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", br.Port()), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	echoPort := echoLn.Addr().(*net.TCPAddr).Port
	fmt.Fprintf(conn, "CONNECT example.com:%d HTTP/1.1\r\nHost: example.com:%d\r\n\r\n", echoPort, echoPort)
	brd := bufio.NewReader(conn)
	resp, err := http.ReadResponse(brd, &http.Request{Method: "CONNECT"})
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("socks5 bridge failed: %v %+v", err, resp)
	}
	_, _ = conn.Write([]byte("pong"))
	buf := make([]byte, 4)
	io.ReadFull(brd, buf)
	if string(buf) != "pong" {
		t.Fatalf("bad echo: %s", buf)
	}
}

func TestFeihuStartOrderDiagnosticsTLSFallbackAndFilters(t *testing.T) {
	// 1. Self-signed TLS server on bases[0] must fail over to healthy bases[1] before any HTTP request is sent.
	badTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("untrusted TLS server should not receive request")
	}))
	defer badTLS.Close()

	var capturedQuery url.Values
	step := 0
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/login" {
			fmt.Fprint(w, `{"code":200,"data":{"token":"tok-1"}}`)
			return
		}
		if r.URL.Path == "/getPhone" {
			capturedQuery = r.URL.Query()
			step++
			switch step {
			case 1:
				// Top-level phone/order_id + UTF-8 BOM
				_, _ = w.Write([]byte("\xef\xbb\xbf" + `{"code":200,"phone":"13800138001","order_id":"ord-bom"}`))
			case 2:
				// code=500 with explicit no-number message -> errNoPhoneAvailable with details
				fmt.Fprint(w, `{"code":500,"msg":"当前项目暂无可用号码"}`)
			case 3:
				// code=500 with other business message -> wraps errOrderUnknown with code & msg
				fmt.Fprint(w, `{"code":500,"msg":"未加入专属对接码"}`)
			}
			return
		}
		http.NotFound(w, r)
	}))
	defer good.Close()

	g := setup(t, func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) })
	check(t, request(g, "/admin/feihu/settings", obj{
		"enabled":      true,
		"user":         "alice",
		"pass":         "secret",
		"project_id":   11825,
		"bases":        []string{badTLS.URL, good.URL},
		"phone_mode":   3,
		"connect_code": "MYCODE",
		"card_type":    "1",
		"isp":          "2",
		"include_hk":   true,
	}), 200)

	rs := g.feihuState()
	order, err := rs.fc.startOrder(context.Background(), "alice", "secret", 11825)
	if err != nil {
		t.Fatalf("expected TLS failover + BOM top-level order to succeed, got: %v", err)
	}
	if order.Phone != "13800138001" || order.OrderID != "ord-bom" {
		t.Fatalf("unexpected order: %+v", order)
	}
	if capturedQuery.Get("mode") != "3" || capturedQuery.Get("code") != "MYCODE" || capturedQuery.Get("cardType") != "1" || capturedQuery.Get("isp") != "2" || capturedQuery.Get("hk") != "1" {
		t.Fatalf("unexpected getPhone query params: %v", capturedQuery)
	}

	_, err = rs.fc.startOrder(context.Background(), "alice", "secret", 11825)
	if !errors.Is(err, errNoPhoneAvailable) || !strings.Contains(err.Error(), "暂无可用号码") {
		t.Fatalf("expected errNoPhoneAvailable with detail, got: %v", err)
	}

	_, err = rs.fc.startOrder(context.Background(), "alice", "secret", 11825)
	if !errors.Is(err, errOrderUnknown) || !strings.Contains(err.Error(), "code=500") || !strings.Contains(err.Error(), "对接码配置异常") {
		t.Fatalf("expected errOrderUnknown with code=500 and safe classified detail, got: %v", err)
	}
}
