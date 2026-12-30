package gateway

import (
	"context"
	"crypto/subtle"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"

	"raccoon2api-go/web"
)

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
func adminIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}
	ip = ip.Unmap()
	var trusted []netip.Prefix
	for _, raw := range strings.Split(os.Getenv("RACCOON_TRUSTED_PROXIES"), ",") {
		if p, e := netip.ParsePrefix(strings.TrimSpace(raw)); e == nil {
			trusted = append(trusted, p)
		}
	}
	if len(trusted) > 0 {
		hops := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
		for i := len(hops) - 1; i >= 0; i-- {
			ok := false
			for _, p := range trusted {
				if p.Contains(ip) {
					ok = true
					break
				}
			}
			if !ok {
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
func (g *gateway) authorizeAdmin(r *http.Request) *problem {
	ip := adminIP(r)
	g.mu.Lock()
	defer g.mu.Unlock()
	if key := bearer(r); key != "" {
		return g.checkAdminLocked(ip, key)
	}
	cookie, err := r.Cookie("raccoon_admin")
	if err == nil && (r.Method == "GET" || r.Header.Get("X-Raccoon-Admin") == "1") && g.sessions[cookie.Value].After(time.Now()) {
		return nil
	}
	return fail(401, "invalid_api_key", "admin authorization required")
}
func (g *gateway) login(w http.ResponseWriter, r *http.Request, logout bool) {
	m, p := readObj(w, r, 8192)
	if p != nil {
		writeProblem(w, p, false)
		return
	}
	if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		writeProblem(w, fail(403, "csrf", "JSON required"), false)
		return
	}
	cookie := &http.Cookie{Name: "raccoon_admin", Path: "/admin", HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: r.TLS != nil || strings.HasPrefix(os.Getenv("RACCOON_PUBLIC_ORIGIN"), "https://"), MaxAge: -1}
	g.mu.Lock()
	defer g.mu.Unlock()
	if old, e := r.Cookie(cookie.Name); e == nil {
		delete(g.sessions, old.Value)
	}
	if !logout {
		ip := adminIP(r)
		now := time.Now()
		for id, exp := range g.sessions {
			if exp.Before(now) {
				delete(g.sessions, id)
			}
		}
		if p := g.checkAdminLocked(ip, str(m["password"])); p != nil {
			writeProblem(w, p, false)
			return
		}
		cookie.Value = nonce(32)
		cookie.MaxAge = 43200
		g.sessions[cookie.Value] = now.Add(12 * time.Hour)
	}
	http.SetCookie(w, cookie)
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
	select {
	case g.handlers <- struct{}{}:
		defer func() { <-g.handlers }()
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
		writeProblem(w, fail(503, "busy", "too many requests"), false)
		return
	}
	path := r.URL.Path
	switch {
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
		w.Header().Set("Content-Security-Policy", "sandbox allow-scripts; default-src 'none'; script-src 'unsafe-inline' https://*.alicdn.com https://*.aliyuncs.com; style-src 'unsafe-inline' https://*.alicdn.com; img-src data: blob: https://*.alicdn.com https://*.aliyuncs.com; connect-src https://*.alicdn.com https://*.aliyuncs.com; frame-ancestors 'self'; base-uri 'none'")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(web.CaptchaPage)
		return
	case path == "/health" && r.Method == "GET":
		writeJSON(w, 200, obj{"ok": true, "enabled": g.config().Enabled, "outbound_stopped": g.config().Stop})
		return
	case path == "/auth/callback" && r.Method == "GET":
		g.callback(w, r)
		return
	case strings.HasPrefix(path, "/admin/"):
		if (path == "/admin/login" || path == "/admin/logout") && r.Method == "POST" {
			g.login(w, r, path == "/admin/logout")
			return
		}
		if p := g.authorizeAdmin(r); p != nil {
			writeProblem(w, p, false)
			return
		}
		g.admin(w, r)
		return
	}
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-API-Key, Anthropic-Version, Anthropic-Beta, X-Session-ID, X-Conversation-ID, X-Claude-Code-Session-ID, OpenAI-Session-ID")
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
	go g.scheduler(ctx)
	go g.activityLoop(ctx)
	go g.feihuSchedulerLoop(ctx)
	done := make(chan struct{})
	go func() {
		<-ctx.Done()
		g.jobs.stop("", true)
		drain, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = srv.Shutdown(drain)
		close(done)
	}()
	log.Printf("raccoon2api-go listening on http://%s/", srv.Addr)
	if e := srv.ListenAndServe(); e != http.ErrServerClosed {
		return e
	}
	<-done
	return nil
}
