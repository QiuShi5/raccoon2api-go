package gateway

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"

	"os"
	"strings"
	"sync/atomic"
	"time"
)

type problem struct {
	clientModel   string
	Status        int
	Code, Message string
	Wait          int64
	Local         bool
	Handled       bool
	unsent        bool
	authVersion   uint64 // only applies to authentication failures
}

func (p *problem) Error() string { return p.Message }
func fail(status int, code, msg string) *problem {
	return &problem{Status: status, Code: code, Message: msg}
}
func netProblem(err error) *problem {
	var n net.Error
	if errors.Is(err, context.Canceled) {
		return fail(499, "cancelled", "client disconnected")
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &n) && n.Timeout() {
		return fail(504, "timeout", "upstream timeout")
	}
	return fail(502, "transport", "upstream connection failed")
}

type metric struct {
	Requests   int64 `json:"requests"`
	Errors     int64 `json:"errors"`
	Reused     int64 `json:"reused"`
	LastMS     int64 `json:"last_ms"`
	LastStatus int   `json:"last_status"`
	DNS        int64 `json:"dns_ms"`
	Connect    int64 `json:"connect_ms"`
	TLS        int64 `json:"tls_ms"`
	TTFB       int64 `json:"ttfb_ms"`
}
type route struct {
	model                    string
	inference                *call
	reauth                   bool
	owner                    *account
	client                   *http.Client
	slot, ua, access, office string
	version                  uint64
}

func (g *gateway) slotURLLocked(slot string) string {
	for _, proxy := range g.cfg.Slots {
		if proxy.ID == slot && proxy.Enabled {
			return proxy.URL
		}
	}
	return ""
}

func (g *gateway) slotAvailableLocked(slot string) bool {
	return slot == "" && len(g.cfg.Slots) == 0 || g.slotURLLocked(slot) != ""
}

func (g *gateway) evictAccountClientsLocked(uid string) []*http.Client {
	var removed []*http.Client
	token := proxyTemplateToken(uid)
	for _, slot := range g.cfg.Slots {
		expanded, err := expandProxyUserinfo(slot.URL, token)
		if err != nil || expanded == slot.URL {
			continue
		}
		key := slot.ID + "\x00" + expanded
		if client := g.clients[key]; client != nil {
			delete(g.clients, key)
			removed = append(removed, client)
		}
	}
	return removed
}

func closeIdleClients(list []*http.Client) {
	for _, client := range list {
		client.CloseIdleConnections()
	}
}

func (g *gateway) clientLocked(slot string, uids ...string) (*http.Client, error) {
	seed := slot
	if seed == "" {
		seed = "probe"
	}
	if len(uids) > 0 && strings.TrimSpace(uids[0]) != "" {
		seed = strings.TrimSpace(uids[0])
	}
	var proxy *url.URL
	key := slot
	if slot != "" || len(g.cfg.Slots) > 0 {
		rawURL := g.slotURLLocked(slot)
		if rawURL == "" {
			return nil, errors.New("proxy unavailable")
		}
		expanded, err := expandProxyUserinfo(rawURL, proxyTemplateToken(seed))
		if err != nil {
			return nil, errors.New("proxy template invalid")
		}
		proxy, _ = url.Parse(expanded)
		if proxy == nil {
			return nil, errors.New("proxy unavailable")
		}
		if expanded != rawURL {
			// Templated URLs expand per account: key the client pool by the concrete URL.
			key = slot + "\x00" + expanded
		}
	}
	if c := g.clients[key]; c != nil {
		return c, nil
	}
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	if proxy != nil {
		t.Proxy = http.ProxyURL(proxy)
	}
	t.MaxIdleConnsPerHost = envInt("RACCOON_UPSTREAM_POOL_MAX_IDLE", 4)
	t.IdleConnTimeout = seconds(envInt("RACCOON_UPSTREAM_POOL_IDLE_SECONDS", 60))
	t.DisableKeepAlives = os.Getenv("RACCOON_UPSTREAM_POOL") == "0"
	t.DialContext = (&net.Dialer{Timeout: seconds(g.cfg.Config.Timeout), KeepAlive: 30 * time.Second}).DialContext
	c := &http.Client{Transport: t, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	g.clients[key] = c
	return c, nil
}
func (g *gateway) route(a *account) (route, *problem) { return g.routeFor(context.Background(), a) }
func (g *gateway) routeFor(ctx context.Context, a *account) (route, *problem) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if p := a.outboundBlock(ctx, g.cfg.Config, time.Now().Unix(), ""); p != nil {
		return route{}, p
	}
	if g.accounts[a.UID] != a {
		return route{}, fail(503, "unavailable", "account paused")
	}
	c, e := g.clientLocked(a.Slot, a.UID)
	if e != nil {
		return route{}, fail(503, "proxy", "assigned proxy unavailable")
	}
	return route{owner: a, client: c, slot: a.Slot, ua: a.UA, access: a.Access, office: a.Office, version: a.version}, nil
}
func (g *gateway) send(ctx context.Context, rt route, path, ct string, body []byte, h http.Header) (*http.Response, *problem) {
	method := "GET"
	if body != nil {
		method = "POST"
	}
	req, e := http.NewRequestWithContext(ctx, method, path, bytes.NewReader(body))
	if e != nil {
		return nil, fail(500, "config", "invalid upstream")
	}
	if h != nil {
		req.Header = h.Clone()
	}
	applyOfficialHeaders(req, rt)
	if rt.office != "" && rt.office != "personal" && req.Header.Get("X-Org-Code") == "" {
		req.Header.Set("X-Org-Code", rt.office)
	}
	if rt.access != "" {
		req.Header.Set("Authorization", "Bearer "+rt.access)
	}
	if ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "application/json")
	}
	var reused, connected, written atomic.Bool
	started := time.Now()
	var dns, connect, handshake, ttfb atomic.Int64
	start := func(n *atomic.Int64) { n.Store(-time.Since(started).Nanoseconds()) }
	end := func(n *atomic.Int64) { n.Add(time.Since(started).Nanoseconds()) }
	trace := &httptrace.ClientTrace{
		GotConn: func(i httptrace.GotConnInfo) { connected.Store(true); reused.Store(i.Reused) },
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				written.Store(true)
			}
		},
		DNSStart: func(httptrace.DNSStartInfo) { start(&dns) }, DNSDone: func(httptrace.DNSDoneInfo) { end(&dns) },
		ConnectStart: func(string, string) { start(&connect) }, ConnectDone: func(string, string, error) { end(&connect) },
		TLSHandshakeStart: func() { start(&handshake) }, TLSHandshakeDone: func(tls.ConnectionState, error) { end(&handshake) },
		GotFirstResponseByte: func() { end(&ttfb) },
	}
	child, ticket, p := g.begin(ctx, rt, category(path))
	if p != nil {
		// No request was submitted. Do not count admission failures as an
		// ambiguous image charge or an upstream account failure.
		p.Local = true
		return nil, p
	}
	if attempt := rt.inference; attempt != nil && len(attempt.excluded) > 0 && !attempt.canFailover(g.config()) {
		ticket.finish(0)
		return nil, localFailure(409, "failover_stopped", "failover stopped before submission")
	}
	resp, e := rt.client.Do(req.WithContext(httptrace.WithClientTrace(child, trace)))
	if tr, ok := ctx.Value(traceKey{}).(*requestTrace); ok {
		tr.outbound++
		if resp != nil && resp.StatusCode == http.StatusTooManyRequests {
			tr.rateLimits++
		}
		if ticket.kind == "inference" || ticket.kind == "image" {
			if written.Load() || resp != nil {
				tr.posts++
			}
			tr.upstream = 0
			if resp != nil {
				tr.upstream = resp.StatusCode
			}
		}
	}
	if e == nil {
		resp.Body = &accountedBody{resp.Body, ticket, resp.StatusCode}
	} else {
		ticket.finish(0)
	}
	g.mu.Lock()
	m := g.stats[rt.slot]
	if m == nil {
		m = &metric{}
		g.stats[rt.slot] = m
	}
	m.Requests++
	m.LastMS = time.Since(started).Milliseconds()
	ms := func(n *atomic.Int64) int64 { return max(0, time.Duration(n.Load()).Milliseconds()) }
	m.DNS, m.Connect, m.TLS, m.TTFB = ms(&dns), ms(&connect), ms(&handshake), ms(&ttfb)
	if reused.Load() {
		m.Reused++
	}
	m.LastStatus = 0
	if resp != nil {
		m.LastStatus = resp.StatusCode
	}
	if e != nil || m.LastStatus >= 400 {
		m.Errors++
	}
	g.mu.Unlock()
	if e != nil {
		p := netProblem(e)
		var op *net.OpError
		p.unsent = !connected.Load() && !written.Load() && errors.As(e, &op) && op.Op == "dial"
		return nil, p
	}
	return resp, nil
}
func readJSON(resp *http.Response, limit int64) (raw []byte, decoded obj, problemOut *problem) {
	defer resp.Body.Close()
	// Close releases the network permit. Apply a refusal before another
	// request can take its place, even for optional metadata calls.
	defer func() {
		applyRetryAfter(resp, problemOut)
		if b, ok := resp.Body.(*accountedBody); ok {
			b.ticket.observe(problemOut)
		}
	}()
	b, e := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if e != nil {
		return nil, nil, netProblem(e)
	}
	if int64(len(b)) > limit {
		return nil, nil, fail(502, "response_limit", "upstream response too large")
	}
	// Empty-body or edge-header 403 is an edge WAF block on the egress IP, not a user auth error.
	if resp.StatusCode == 403 && (len(bytes.TrimSpace(b)) == 0 || strings.TrimSpace(resp.Header.Get("X-TT-System-Error")) != "") {
		return nil, nil, fail(503, "edge_denied", "上游边缘节点拦截了当前出口请求，请稍后重试")
	}
	var m obj
	if decode(b, &m) != nil || m == nil {
		if resp.StatusCode >= 400 || restrictedMessage(string(b)) {
			return nil, nil, classifyText(resp.StatusCode, string(b))
		}
		return nil, nil, fail(502, "invalid_response", "expected an upstream JSON object")
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, nil, fail(502, "redirect", "unexpected upstream redirect")
	}
	return b, m, classify(resp.StatusCode, m)
}
func (g *gateway) jsonCall(ctx context.Context, rt route, path string, in obj) (out obj, issue *problem) {
	defer func() {
		if rt.owner != nil && issue != nil && issue.Status != 401 {
			g.penalize(rt.owner, issue)
		}
	}()
	return g.jsonOnce(ctx, rt, path, in)
}

func (g *gateway) jsonOnce(ctx context.Context, rt route, path string, in obj) (obj, *problem) {
	ctx, cancel := context.WithTimeout(ctx, seconds(g.config().Timeout))
	defer cancel()
	var b []byte
	if in != nil {
		b = encode(in)
	}
	resp, p := g.send(ctx, rt, path, "application/json", b, nil)
	if p != nil {
		return nil, p
	}
	_, m, p := readJSON(resp, 8<<20)
	if p != nil {
		return nil, p
	}
	if data := object(m["data"]); data != nil {
		return data, nil
	}
	return m, nil
}

// Serialize rotating refresh credentials and ignore late results after an account edit.
func (g *gateway) token(ctx context.Context, a *account, failed string) (issue *problem) {
	at := time.Now()
	a.refreshMu.Lock()
	defer a.refreshMu.Unlock()
	defer func() {
		if issue != nil {
			g.penalize(a, issue)
		}
	}()
	if p := g.refreshLocked(ctx, a, failed, at); p != nil {
		return p
	}
	// Imported credentials and newly rotated IAM tokens need the same handshake as login.
	g.mu.Lock()
	access, confirmed := a.Access, a.confirmed
	g.mu.Unlock()
	if !isIAM(access) || confirmed == digest(access) {
		return nil
	}
	rt, p := g.routeFor(ctx, a)
	if p != nil {
		return p
	}
	return g.confirmAccountIAM(ctx, rt)
}

func (g *gateway) reconfirmIAM(ctx context.Context, rt route) *problem {
	rt.owner.refreshMu.Lock()
	defer rt.owner.refreshMu.Unlock()
	return g.confirmAccountIAM(ctx, rt)
}

func (g *gateway) confirmAccountIAM(ctx context.Context, rt route) *problem {
	a := rt.owner
	if p := g.confirmIAM(ctx, rt); p != nil {
		return p
	}
	g.mu.Lock()
	if g.accounts[a.UID] != a || a.version != rt.version || a.Access != rt.access {
		g.mu.Unlock()
		return localFailure(409, "changed", "account changed")
	}
	a.confirmed = digest(rt.access)
	g.mu.Unlock()
	return nil
}

// Only a definite rejection or local failure clears the rotation marker.
// Validate both envelopes before unwrapping, including conflicting UID fields.
func (g *gateway) rotate(ctx context.Context, rt route, refresh string) (obj, *problem, bool) {
	ctx, cancel := context.WithTimeout(ctx, seconds(g.config().Timeout))
	defer cancel()
	resp, p := g.send(ctx, rt, g.auth+"/refresh", "application/json", encode(obj{"refresh_token": refresh}), nil)
	if run := recoveryFrom(ctx); run != nil {
		run.authAttempted = p == nil || !p.Local
	}
	if p != nil {
		return nil, p, p.Local || p.unsent
	}
	_, outer, p := readJSON(resp, 8<<20)
	if p != nil {
		refused := resp.StatusCode >= 400 && resp.StatusCode < 499 && resp.StatusCode != 408 ||
			resp.StatusCode >= 200 && resp.StatusCode < 300 && (p.Status == 401 || p.Status == 429 || restricted(p.Code))
		return nil, p, refused
	}
	m := object(outer["data"])
	if m == nil {
		m = outer
	}
	for _, key := range []string{"access_token", "accessToken", "token", "refresh_token", "refreshToken"} {
		if v := m[key]; v != nil {
			if _, ok := v.(string); !ok {
				return nil, fail(502, "refresh", "invalid credential response"), false
			}
		}
	}
	access := first(m, "access_token", "accessToken", "token")
	replacement := first(m, "refresh_token", "refreshToken")
	if access == "" || len(access) > 16384 || strings.ContainsAny(access, " \t\r\n") || len(replacement) > 16384 || strings.ContainsAny(replacement, "\r\n") {
		return nil, fail(502, "refresh", "invalid credential response"), false
	}
	if !consistentIdentity(rt.owner.UID, outer, access) || !consistentIdentity(rt.owner.UID, m, access) {
		return nil, fail(401, "refresh", "account mismatch"), false
	}
	return m, nil, false
}

// Caller holds the account's refreshMu.
func (g *gateway) refreshLocked(ctx context.Context, a *account, failed string, at time.Time) *problem {
	rt, p := g.routeFor(ctx, a)
	if p != nil {
		return p
	}
	g.mu.Lock()
	exp, refresh, skew, updated := a.Exp, a.Refresh, g.cfg.Config.Skew, a.refreshed
	rejected := a.rejected != ""
	g.mu.Unlock()
	if failed != "" && failed != rt.access {
		return nil
	}
	if rejected {
		return localFailure(403, "refresh_uncertain", "旧凭据已被拒绝，续期结果未知，请重新授权")
	}
	// A legacy six-hour window would rotate an ordinary two-hour token on every busy minute.
	skew = min(skew, 300)
	if failed == "" && (exp == 0 || exp > time.Now().Unix()+int64(skew) || updated.After(at) || time.Since(updated) < time.Minute && exp > time.Now().Unix()) {
		return nil
	}
	if failed != "" && !updated.IsZero() && time.Since(updated) < time.Minute {
		return fail(401, "auth", "refreshed token was rejected")
	}
	if refresh == "" {
		if failed == "" && (exp == 0 || exp > time.Now().Unix()) {
			return nil
		}
		return fail(401, "auth", "login required")
	}
	// Persist intent before a single-use credential can leave the process.
	// A crash after dispatch must never cause an automatic resubmission.
	if p := g.beginRotation(a, rt, refresh, failed != ""); p != nil {
		if p.Code == "refresh_uncertain" && failed == "" && exp > time.Now().Unix() {
			return nil
		}
		return p
	}
	m, p, refused := g.rotate(ctx, rt, refresh)
	if p != nil {
		if refused {
			g.clearRotation(a, refresh)
		} else {
			g.audit(obj{"event": "refresh_uncertain", "account": a.UID, "code": p.Code})
		}
		g.mu.Lock()
		changed := g.accounts[a.UID] != a || a.version != rt.version || a.Access != rt.access || a.Refresh != refresh
		g.mu.Unlock()
		if changed && !p.Handled {
			return localFailure(409, "changed", "账号已更新")
		}
		if p.Status == 401 {
			p.authVersion = rt.version
		}
		if !p.Local && p.Status >= 500 && failed == "" && exp > time.Now().Unix() && ctx.Err() == nil {
			return nil
		}
		return p
	}
	access := first(m, "access_token", "accessToken", "token")
	g.mu.Lock()
	defer g.mu.Unlock()
	if a.version != rt.version || a.Access != rt.access || a.Refresh != refresh || g.accounts[a.UID] != a {
		return fail(409, "changed", "account changed")
	}
	d := a.Account
	d.pending, d.pendingAt, d.rejected = "", 0, ""
	d.Access = access
	if t := first(m, "refresh_token", "refreshToken"); t != "" {
		d.Refresh = t
	}
	d.Exp = expiry(int64(number(first(m, "expires_at", "expiresAt", "expire_time", "expireTime"))), access)
	expired := d.Exp != 0 && d.Exp <= time.Now().Unix()
	if err := g.saveLocked(a, d); err != nil {
		a.Account = d
		log.Print(err)
		return fail(500, "storage", "credential persistence failed")
	}
	a.refreshed = time.Now()
	if expired {
		return fail(401, "auth", "login required")
	}
	return nil
}
func (g *gateway) control(ctx context.Context, a *account, path string, in obj) (out obj, issue *problem) {
	defer func() {
		if issue != nil {
			g.penalize(a, issue)
		}
	}()
	if p := g.token(ctx, a, ""); p != nil {
		return nil, p
	}
	rt, p := g.routeFor(ctx, a)
	if p != nil {
		return nil, p
	}
	m, p := g.jsonOnce(ctx, rt, path, in)
	if p != nil && p.Status == 401 && !p.Handled && recoveryFrom(ctx) == nil {
		if p = g.token(ctx, a, rt.access); p != nil {
			return nil, p
		}
		rt, p = g.routeFor(ctx, a)
		if p != nil {
			return nil, p
		}
		m, p = g.jsonOnce(ctx, rt, path, in)
	}
	if p != nil && p.Code == "200901" && isIAM(rt.access) {
		if issue := g.reconfirmIAM(ctx, rt); issue != nil {
			return nil, issue
		}
		return g.jsonOnce(ctx, rt, path, in)
	}
	return m, p
}
func (g *gateway) balance(ctx context.Context, a *account) (obj, *problem) {
	return g.balanceForce(ctx, a, false)
}
func cloneProblem(p *problem) *problem {
	if p == nil {
		return nil
	}
	x := *p
	return &x
}
func (g *gateway) balanceForce(ctx context.Context, a *account, force bool) (obj, *problem) {
	a.balanceMu.Lock()
	defer a.balanceMu.Unlock()
	g.mu.Lock()
	version := a.imageVersion
	pending := a.imageReservations
	cfg := g.cfg.Config
	if !force {
		if cfg.BalanceCacheTTLSeconds > 0 && a.Balance != nil && a.CreditAt > 0 && time.Since(time.Unix(a.CreditAt, 0)) < seconds(cfg.BalanceCacheTTLSeconds) {
			m := maps.Clone(a.Balance)
			g.mu.Unlock()
			return m, nil
		}
		if !a.balanceBackoff.IsZero() && time.Now().Before(a.balanceBackoff) {
			p := cloneProblem(a.balanceFailure)
			m := maps.Clone(a.Balance)
			g.mu.Unlock()
			if m != nil {
				return m, nil
			}
			return nil, p
		}
	}
	g.mu.Unlock()
	if pending > 0 {
		return nil, localFailure(409, "image_pending", "图片结算中，请稍后刷新余额")
	}
	ctx = context.WithValue(ctx, creditCheckKey{}, true)
	m, p := g.control(ctx, a, g.points+"/balance", nil)
	if p != nil {
		if p.Status >= 500 {
			g.mu.Lock()
			a.balanceBackoff = time.Now().Add(60 * time.Second)
			a.balanceFailure = cloneProblem(p)
			cached := maps.Clone(a.Balance)
			g.mu.Unlock()
			if !force && cached != nil {
				return cached, nil
			}
		}
		return nil, p
	}
	if m["available_points"] == nil {
		return nil, fail(502, "balance", "available_points missing")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if version != a.imageVersion {
		return nil, localFailure(409, "image_pending", "图片结算已变更，请重新刷新余额")
	}
	if g.accounts[a.UID] != a {
		return nil, fail(409, "deleted", "account removed")
	}
	m["wallet"] = walletSummary(m)
	a.balanceBackoff = time.Time{}
	a.balanceFailure = nil
	d := a.Account
	recovered := ""
	if run := recoveryFrom(ctx); run != nil {
		if issue := a.recoveryBlock(g.cfg.Config, time.Now().Unix(), run, false); issue != nil {
			return nil, issue
		}
		if run.hold == "login" {
			recovered = "auto_refresh"
		} else if run.hold == "" {
			recovered = "auto_probe"
		}
	}
	if d.Hold == "credits" && number(m["available_points"]) > d.Reserve {
		recovered = "balance"
	}
	if recovered != "" {
		d.Hold, d.HeldAt, d.Reason, d.Until, d.Failures = "", 0, "", 0, 0
	}
	d.Balance = m
	d.CreditAt = time.Now().Unix()
	if err := g.saveLocked(a, d); err != nil {
		return nil, fail(500, "storage", err.Error())
	}
	if recovered != "" {
		g.recoveredLocked(a, recovered)
	} else if d.Hold == "credits" {
		a.recoveryFailed(g.cfg.Config, time.Now(), "credits")
	}
	return maps.Clone(m), nil
}
func (g *gateway) alert(c Config, id, code string) {
	m := obj{"uid": id, "code": code}
	msg := fmt.Sprintf("raccoon2api-go %s · %s", id, code)
	if c.HookKind == "feishu" {
		m = obj{"msg_type": "text", "content": obj{"text": msg}}
	} else if c.HookKind == "wecom" {
		m = obj{"msgtype": "text", "text": obj{"content": msg}}
	}
	client := http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	ctx, t, p := g.begin(context.Background(), route{}, "alert")
	if p != nil {
		return
	}
	status := 0
	defer func() { t.finish(status) }()
	req, err := http.NewRequestWithContext(ctx, "POST", c.Webhook, bytes.NewReader(encode(m)))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	r, err := client.Do(req)
	if err == nil {
		status = r.StatusCode
		r.Body.Close()
	} else {
		log.Print("alert delivery failed")
	}
}

// Unverified claims may conflict with an established UID. They can veto a
// rotation but cannot assign an identity. IAM subject IDs use a separate namespace.
func consistentIdentity(uid string, data obj, access string) bool {
	claims := jwt(access)
	if strings.HasPrefix(uid, "pu-") && len(uid) == 19 {
		// A locally generated ID is not a provider UID. Still reject any
		// conflict between two explicit identifiers supplied by upstream.
		uid = ""
	}
	for _, m := range []obj{data, claims} {
		for _, k := range []string{"uid", "user_id", "userId"} {
			if v := str(m[k]); v != "" {
				if uid != "" && uid != v {
					return false
				}
				uid = v
			}
		}
	}
	if uid != "" && !isIAM(access) && first(claims, "uid", "user_id", "userId") == "" {
		if sub := str(claims["sub"]); sub != "" && sub != uid {
			return false
		}
	}
	return true
}

func (g *gateway) beginRotation(a *account, rt route, refresh string, rejected bool) *problem {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.accounts[a.UID] != a || a.version != rt.version || a.Access != rt.access || a.Refresh != refresh {
		return localFailure(409, "changed", "账号已更新")
	}
	d := a.Account
	if rejected {
		d.rejected = digest(rt.access)
	}
	if a.pending == digest(refresh) {
		if rejected && a.rejected == "" {
			if err := g.saveLocked(a, d); err != nil {
				return localFailure(503, "account_storage", "无法保存凭据状态")
			}
		}
		return localFailure(403, "refresh_uncertain", "上次续期结果未知，请重新授权")
	}
	d.pending, d.pendingAt = digest(refresh), time.Now().Unix()
	if err := g.saveLocked(a, d); err != nil {
		return localFailure(503, "account_storage", "无法保存续期状态，已停止续期")
	}
	return nil
}

func (g *gateway) clearRotation(a *account, refresh string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.accounts[a.UID] == a && a.Refresh == refresh && a.pending == digest(refresh) {
		d := a.Account
		d.pending, d.pendingAt = "", 0
		_ = g.saveLocked(a, d)
	}
}
