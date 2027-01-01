package gateway

import (
	"context"
	"crypto/subtle"
	"log"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"raccoon2api-go/web"
)

var validCSPHost = regexp.MustCompile(`^[A-Za-z0-9.\-:\[\]]+$`)

func dailyClaimCSP() string {
	return "default-src 'none'; script-src 'unsafe-inline' https://*.alicdn.com https://*.aliyuncs.com; style-src 'unsafe-inline' https://*.alicdn.com https://*.aliyuncs.com; font-src data: https://*.alicdn.com https://*.aliyuncs.com; img-src data: blob: https://*.alicdn.com https://*.aliyuncs.com; connect-src 'self' https://*.alicdn.com https://*.aliyuncs.com; form-action 'none'; frame-src 'none'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'"
}

func smsLoginCSP(host string) (string, bool) {
	host = strings.TrimSpace(host)
	if host == "" || !validCSPHost.MatchString(host) {
		return "", false
	}
	return "default-src 'none'; script-src 'unsafe-inline' https://*.alicdn.com https://*.aliyuncs.com; style-src 'unsafe-inline' https://*.alicdn.com https://*.aliyuncs.com; font-src data: https://*.alicdn.com https://*.aliyuncs.com; img-src data: blob: https://*.alicdn.com https://*.aliyuncs.com; connect-src http://" + host + "/sms-login/ https://" + host + "/sms-login/ https://*.alicdn.com https://*.aliyuncs.com; form-action 'none'; frame-src 'none'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'", true
}

func base(k, d string) string {
	if s := strings.TrimSpace(os.Getenv(k)); s != "" {
		return strings.TrimRight(s, "/")
	}
	return d
}
func envInt(k string, d int) int {
	if n, e := strconv.Atoi(os.Getenv(k)); e == nil && n > 0 {
		return n
	}
	return d
}
func equal(a, b string) bool { return b != "" && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1 }
func bearer(r *http.Request) string {
	scheme, key, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if ok && strings.EqualFold(scheme, "Bearer") {
		return strings.TrimSpace(key)
	}
	return ""
}
func remoteHost(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
func trustedProxies() []netip.Prefix {
	var trusted []netip.Prefix
	for _, raw := range strings.Split(os.Getenv("RACCOON_TRUSTED_PROXIES"), ",") {
		if p, e := netip.ParsePrefix(strings.TrimSpace(raw)); e == nil {
			trusted = append(trusted, p)
		}
	}
	return trusted
}
func trustedProxy(ip netip.Addr, trusted []netip.Prefix) bool {
	for _, prefix := range trusted {
		if prefix.Contains(ip.Unmap()) {
			return true
		}
	}
	return false
}
func adminIP(r *http.Request) string {
	host := remoteHost(r)
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}
	ip = ip.Unmap()
	if trusted := trustedProxies(); len(trusted) > 0 {
		hops := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
		for i := len(hops) - 1; i >= 0; i-- {
			if !trustedProxy(ip, trusted) {
				break
			}
			addr, e := netip.ParseAddr(strings.TrimSpace(hops[i]))
			if e != nil {
				break
			}
			ip = addr.Unmap()
		}
	}
	return ip.String()
}

// Both admin credential paths share a rolling one-minute failure window.
// Missing credentials (such as the first visit to the panel) are not guesses.
func (g *gateway) checkAdminLocked(ip, password string) *problem {
	now := time.Now()
	for k, v := range g.attempts {
		for len(v) > 0 && now.Sub(v[0]) >= time.Minute {
			v = v[1:]
		}
		if len(v) == 0 {
			delete(g.attempts, k)
		} else {
			g.attempts[k] = v
		}
	}
	if v := g.attempts[ip]; len(v) >= 8 {
		return rateError("admin_rate_limit", 1+int64(time.Until(v[0].Add(time.Minute))/time.Second))
	}
	if !equal(password, g.password) {
		g.attempts[ip] = append(g.attempts[ip], now)
		return fail(401, "invalid_api_key", "invalid admin credential")
	}
	delete(g.attempts, ip)
	return nil
}

const adminSessionTTL = 30 * 24 * time.Hour
const maxAdminSessions = 64

var adminSessionFileMu sync.Mutex
var adminHandlers = make(chan struct{}, 32)

type adminSessionDisk struct {
	PasswordDigest string           `json:"password_digest"`
	Sessions       map[string]int64 `json:"sessions"`
}

func requestIsHTTPS(r *http.Request) bool {
	if r.TLS != nil {
		return true
	}
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https") {
		return false
	}
	ip, err := netip.ParseAddr(remoteHost(r))
	return err == nil && trustedProxy(ip, trustedProxies())
}

func (g *gateway) adminSessionsPath() string {
	return filepath.Join(g.dir, "admin-sessions.json")
}

func (g *gateway) loadAdminSessions() {
	g.mu.Lock()
	clear(g.sessions)
	password := g.password
	g.mu.Unlock()
	if password == "" {
		return
	}
	b, err := os.ReadFile(g.adminSessionsPath())
	if err != nil {
		return
	}
	var disk adminSessionDisk
	if decode(b, &disk) != nil || !equal(disk.PasswordDigest, digest(password)) {
		return
	}
	now := time.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	for id, exp := range disk.Sessions {
		if id != "" && exp > now.Unix() {
			g.addAdminSessionLocked(id, time.Unix(exp, 0))
		}
	}
}

func (g *gateway) addAdminSessionLocked(id string, expires time.Time) {
	g.sessions[id] = expires
	if len(g.sessions) > maxAdminSessions {
		oldest := id
		for key, exp := range g.sessions {
			if exp.Before(g.sessions[oldest]) {
				oldest = key
			}
		}
		delete(g.sessions, oldest)
	}
}

func (g *gateway) saveAdminSessions() {
	if g.dir == "" {
		return
	}
	adminSessionFileMu.Lock()
	defer adminSessionFileMu.Unlock()
	g.mu.Lock()
	now := time.Now()
	disk := adminSessionDisk{PasswordDigest: digest(g.password), Sessions: make(map[string]int64, len(g.sessions))}
	for id, exp := range g.sessions {
		if exp.After(now) {
			disk.Sessions[id] = exp.Unix()
		} else {
			delete(g.sessions, id)
		}
	}
	g.mu.Unlock()
	if err := atomicSave(g.adminSessionsPath(), disk); err != nil {
		log.Printf("admin session persistence failed: %v", err)
	}
}

func adminCookie(r *http.Request, value string) *http.Cookie {
	maxAge := int(adminSessionTTL / time.Second)
	if value == "" {
		maxAge = -1
	}
	return &http.Cookie{Name: "raccoon_admin", Value: value, Path: "/admin", HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: requestIsHTTPS(r), MaxAge: maxAge}
}

func (g *gateway) authorizeAdmin(w http.ResponseWriter, r *http.Request) *problem {
	if key := bearer(r); key != "" {
		ip := adminIP(r)
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.checkAdminLocked(ip, key)
	}
	cookie, err := r.Cookie("raccoon_admin")
	if err == nil && (r.Method == "GET" || r.Header.Get("X-Raccoon-Admin") == "1") {
		now := time.Now()
		key := digest(cookie.Value)
		g.mu.Lock()
		exp := g.sessions[key]
		renew := exp.After(now) && exp.Sub(now) < adminSessionTTL/2
		if renew {
			g.sessions[key] = now.Add(adminSessionTTL)
		}
		g.mu.Unlock()
		if renew {
			g.saveAdminSessions()
			http.SetCookie(w, adminCookie(r, cookie.Value))
		}
		if exp.After(now) {
			return nil
		}
	}
	return fail(401, "invalid_api_key", "admin authorization required")
}
func requireJSON(w http.ResponseWriter, r *http.Request) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeProblem(w, fail(403, "csrf", "JSON required"), false)
		return false
	}
	return true
}
func (g *gateway) login(w http.ResponseWriter, r *http.Request, logout bool) {
	if !requireJSON(w, r) {
		return
	}
	m, p := readObj(w, r, 8192)
	if p != nil {
		writeProblem(w, p, false)
		return
	}
	old, _ := r.Cookie("raccoon_admin")
	var value string
	changed := false
	g.mu.Lock()
	if !logout {
		if p := g.checkAdminLocked(adminIP(r), str(m["password"])); p != nil {
			g.mu.Unlock()
			writeProblem(w, p, false)
			return
		}
	}
	if old != nil {
		key := digest(old.Value)
		_, changed = g.sessions[key]
		delete(g.sessions, key)
	}
	if !logout {
		value = nonce(32)
		g.addAdminSessionLocked(digest(value), time.Now().Add(adminSessionTTL))
		changed = true
	}
	g.mu.Unlock()
	if changed {
		g.saveAdminSessions()
	}
	http.SetCookie(w, adminCookie(r, value))
	writeJSON(w, 200, obj{"ok": true})
}
func apiPath(path string) string {
	// Some clients append /v1 even if it is in their configured base URL.
	for i := 0; i < 2 && strings.HasPrefix(path, "/v1/"); i++ {
		path = strings.TrimPrefix(path, "/v1")
	}
	return strings.TrimSuffix(path, "/")
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Cache-Control", "no-store")
	path := r.URL.Path
	if path == "/health" && r.Method == http.MethodGet {
		cfg := g.config()
		writeJSON(w, 200, obj{"ok": true, "enabled": cfg.Enabled, "outbound_stopped": cfg.Stop})
		return
	}
	handlers := g.handlers
	if strings.HasPrefix(path, "/admin/") {
		handlers = adminHandlers
	}
	select {
	case handlers <- struct{}{}:
		defer func() { <-handlers }()
	default:
		// The handler gate runs before normal API dispatch. Only record
		// authenticated inference calls, never guesses or arbitrary paths.
		if r.Method == "POST" && (equal(bearer(r), g.key) || equal(r.Header.Get("X-Api-Key"), g.key)) {
			path := apiPath(r.URL.Path)
			switch path {
			case "/messages", "/responses", "/chat/completions", "/images/generations", "/images/edits":
				id := nonce(12)
				w.Header().Set("X-Request-ID", id)
				g.record(obj{"ts": time.Now().Unix(), "request_id": id, "kind": strings.TrimPrefix(path, "/"),
					"http_status": 503, "status": 503, "local": true, "error": "busy", "alias_type": "unresolved", "attempts": 0, "upstream_posts": 0, "outbound_count": 0})
			}
		}
		anth := strings.HasPrefix(apiPath(path), "/messages")
		writeProblem(w, fail(503, "busy", "too many requests"), anth)
		return
	}
	switch {
	case strings.HasPrefix(path, "/claim/bm/"):
		g.claimBM(w, r, strings.TrimPrefix(path, "/claim/bm/"))
		return
	case path == "/daily-claim" && r.Method == http.MethodGet:
		if g.config().Stop {
			http.Error(w, "Outbound stopped", http.StatusServiceUnavailable)
			return
		}
		if !g.claimPageTicketValid(r.URL.Query().Get("t")) {
			w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'")
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>领取会话已过期</title><body style="font:14px/1.6 system-ui,-apple-system,sans-serif;padding:48px 20px;text-align:center;color:#15262e;background:#f5f7f9"><div style="max-width:400px;margin:0 auto;background:#fff;border:1px solid #e5eaee;border-radius:14px;padding:28px 24px"><h2 style="margin:0 0 8px;font-size:18px">领取会话已过期或无效</h2><p style="margin:0;color:#4f636e">请返回管理面板重新打开每日积分领取页。</p></div></body></html>`))
			return
		}
		w.Header().Set("Content-Security-Policy", dailyClaimCSP())
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(web.DailyClaimPage)
		return
	case (path == "/daily-claim/start" || path == "/daily-claim/submit") && r.Method == http.MethodPost:
		if !requireJSON(w, r) {
			return
		}
		m, p := readObj(w, r, 1<<20)
		if p != nil {
			writeProblem(w, p, false)
			return
		}
		if str(m["ticket"]) == "" {
			writeProblem(w, fail(400, "ticket_required", "缺少领取票据"), false)
			return
		}
		var out obj
		if path == "/daily-claim/start" {
			out, p = g.claimPageStart(r, str(m["ticket"]))
		} else {
			out, p = g.claimPageSubmit(r, str(m["ticket"]), m)
		}
		if p != nil {
			writeProblem(w, p, false)
			return
		}
		writeJSON(w, 200, out)
		return
	case path == "/claim/stay.user.js" && r.Method == http.MethodGet:
		g.serveStayScriptForOrigin(w, requestOriginOf(r))
		return
	case path == "/" && r.Method == "GET":
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self' 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-src 'self'; frame-ancestors 'none'; base-uri 'none'")
		_, _ = w.Write(web.Panel)
		return
	case (path == "/qr.js" || path == "/accounts.js") && r.Method == "GET":
		w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
		if path == "/qr.js" {
			_, _ = w.Write(web.QRLib)
		} else {
			_, _ = w.Write(web.AccountsJS)
		}
		return
	case path == "/captcha.html" && r.Method == "GET":
		if g.config().Stop {
			http.Error(w, "Outbound stopped", 503)
			return
		}
		// The verification widget must never execute in the admin document.
		w.Header().Set("X-Frame-Options", "SAMEORIGIN")
		w.Header().Set("Content-Security-Policy", "sandbox allow-scripts; default-src 'none'; script-src 'unsafe-inline' https://*.alicdn.com https://*.aliyuncs.com; style-src 'unsafe-inline' https://*.alicdn.com https://*.aliyuncs.com; font-src data: https://*.alicdn.com https://*.aliyuncs.com; img-src data: blob: https://*.alicdn.com https://*.aliyuncs.com; connect-src https://*.alicdn.com https://*.aliyuncs.com; frame-ancestors 'self'; base-uri 'none'")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(web.CaptchaPage)
		return
	case path == "/sms-login" && r.Method == "GET":
		if g.config().Stop {
			http.Error(w, "Outbound stopped", 503)
			return
		}
		csp, ok := smsLoginCSP(r.Host)
		if !ok {
			http.Error(w, "Invalid Host header", 400)
			return
		}
		w.Header().Set("Cross-Origin-Opener-Policy", "same-origin")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if !g.hasActiveSMSPage(r.URL.Query().Get("t")) {
			w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'")
			w.WriteHeader(400)
			_, _ = w.Write([]byte(`<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>登录会话已过期</title><body style="font:14px/1.6 system-ui,-apple-system,sans-serif;padding:48px 20px;text-align:center;color:#15262e;background:#f5f7f9"><div style="max-width:400px;margin:0 auto;background:#fff;border:1px solid #e5eaee;border-radius:14px;padding:28px 24px"><h2 style="margin:0 0 8px;font-size:18px">登录会话已过期或无效</h2><p style="margin:0;color:#4f636e">请返回管理面板重新打开独立短信登录页。</p></div></body></html>`))
			return
		}
		w.Header().Set("Content-Security-Policy", csp)
		_, _ = w.Write(web.SMSLoginPage)
		return
	case (path == "/sms-login/send" || path == "/sms-login/verify") && r.Method == "POST":
		if !requireJSON(w, r) {
			return
		}
		m, p := readObj(w, r, 1<<20)
		if p != nil {
			writeProblem(w, p, false)
			return
		}
		var (
			v   obj
			err error
		)
		if path == "/sms-login/send" {
			v, err = g.smsPageSend(r.Context(), m)
		} else {
			v, err = g.smsPageVerify(r.Context(), m)
		}
		if err != nil {
			if prob, ok := err.(*problem); ok {
				writeProblem(w, prob, false)
			} else {
				writeProblem(w, fail(400, "sms_login", err.Error()), false)
			}
			return
		}
		writeJSON(w, 200, v)
		return
	case path == "/auth/callback" && r.Method == "GET":
		g.callback(w, r)
		return
	case strings.HasPrefix(path, "/admin/"):
		if (path == "/admin/login" || path == "/admin/logout") && r.Method == "POST" {
			g.login(w, r, path == "/admin/logout")
			return
		}
		if p := g.authorizeAdmin(w, r); p != nil {
			writeProblem(w, p, false)
			return
		}
		g.admin(w, r)
		return
	}
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-API-Key, Anthropic-Version, Anthropic-Beta, X-Session-ID, X-Conversation-ID, X-Claude-Code-Session-ID, OpenAI-Session-ID, X-Client-ID, X-Raccoon-Client-ID")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
	w.Header().Set("Access-Control-Expose-Headers", "X-Request-ID, Retry-After")
	if r.Method == "OPTIONS" {
		w.WriteHeader(204)
		return
	}
	path = apiPath(path)
	anth := strings.HasPrefix(path, "/messages") || (strings.HasPrefix(path, "/models/") && r.Header.Get("Anthropic-Version") != "")
	if !equal(bearer(r), g.key) && !equal(r.Header.Get("X-Api-Key"), g.key) {
		writeProblem(w, fail(401, "invalid_api_key", "invalid gateway key"), anth)
		return
	}
	if g.config().Stop && r.Method != "POST" {
		writeProblem(w, localFailure(503, "outbound_stopped", "所有出站请求已停止"), anth)
		return
	}
	switch r.Method + " " + path {
	case "GET /models":
		if !g.config().Enabled {
			writeProblem(w, fail(503, "disabled", "gateway disabled"), false)
			return
		}
		models, p := g.models(r.Context(), false)
		if p != nil {
			writeProblem(w, p, false)
			return
		}
		writeJSON(w, 200, obj{"object": "list", "data": models})
	case "POST /messages", "POST /messages/count_tokens", "POST /responses", "POST /chat/completions", "POST /images/generations", "POST /images/edits":
		g.infer(w, r, path)
	default:
		if (r.Method == "GET" || r.Method == "DELETE") && strings.HasPrefix(path, "/responses/") {
			if !g.config().Enabled {
				writeProblem(w, fail(503, "disabled", "gateway disabled"), false)
				return
			}
			g.responses.serve(w, strings.TrimPrefix(path, "/responses/"), r.Method == "DELETE")
			return
		}
		if r.Method == "GET" && strings.HasPrefix(path, "/models/") {
			if !g.config().Enabled {
				writeProblem(w, fail(503, "disabled", "gateway disabled"), anth)
				return
			}
			// net/http already decoded URL.Path once.
			model, p := g.model(r.Context(), strings.TrimPrefix(path, "/models/"))
			if p != nil {
				writeProblem(w, p, anth)
				return
			}
			writeJSON(w, 200, model)
			return
		}
		writeProblem(w, fail(404, "not_found", "unknown endpoint"), anth)
	}
}

// Run starts the gateway HTTP server on addr and drains connections when ctx is cancelled.
func Run(ctx context.Context, addr string, g *gateway) error {
	if _, port, err := net.SplitHostPort(addr); err == nil {
		g.callbackPort, _ = strconv.Atoi(port)
	}
	srv := http.Server{Addr: addr, Handler: g, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 90 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 64 << 10}
	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()
	var workers sync.WaitGroup
	for _, loop := range []func(context.Context){g.scheduler, g.activityLoop, g.feihuSchedulerLoop} {
		workers.Add(1)
		go func() {
			defer workers.Done()
			loop(runCtx)
		}()
	}
	done := make(chan struct{})
	go func() {
		<-runCtx.Done()
		g.jobs.stop("", true)
		drain, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = srv.Shutdown(drain)
		stopped := make(chan struct{})
		go func() {
			workers.Wait()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-drain.Done():
		}
		close(done)
	}()
	log.Printf("raccoon2api-go listening on http://%s/", srv.Addr)
	err := srv.ListenAndServe()
	runCancel()
	<-done
	if err != http.ErrServerClosed {
		return err
	}
	return nil
}

func requestOriginOf(r *http.Request) string {
	scheme := "http"
	if requestIsHTTPS(r) {
		scheme = "https"
	}
	return scheme + "://" + r.Host
}
