package gateway

import (
	"context"
	"crypto/subtle"
	"log"
	"net"
	"net/http"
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
func (g *gateway) authorized(r *http.Request) bool {
	if equal(bearer(r), g.password) {
		return true
	}
	cookie, e := r.Cookie("raccoon_admin")
	if e != nil {
		return false
	}
	if r.Method != "GET" && r.Header.Get("X-Raccoon-Admin") != "1" {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.sessions[cookie.Value].After(time.Now())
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
		ip, _, _ := net.SplitHostPort(r.RemoteAddr)
		now := time.Now()
		for id, exp := range g.sessions {
			if exp.Before(now) {
				delete(g.sessions, id)
			}
		}
		for k, v := range g.attempts {
			if len(v) == 0 || now.Sub(v[len(v)-1]) >= time.Minute {
				delete(g.attempts, k)
			}
		}
		if len(g.attempts[ip]) >= 8 {
			writeProblem(w, fail(429, "rate_limit", "try again later"), false)
			return
		}
		if !equal(str(m["password"]), g.password) {
			g.attempts[ip] = append(g.attempts[ip], now)
			writeProblem(w, fail(401, "invalid_api_key", "invalid password"), false)
			return
		}
		delete(g.attempts, ip)
		cookie.Value = nonce(32)
		cookie.MaxAge = 43200
		g.sessions[cookie.Value] = now.Add(12 * time.Hour)
	}
	http.SetCookie(w, cookie)
	writeJSON(w, 200, obj{"ok": true})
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
		if !g.authorized(r) {
			writeProblem(w, fail(401, "invalid_api_key", "admin authorization required"), false)
			return
		}
		g.admin(w, r)
		return
	}
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-API-Key, Anthropic-Version, Anthropic-Beta, X-Session-ID")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	if r.Method == "OPTIONS" {
		w.WriteHeader(204)
		return
	}
	path = strings.TrimPrefix(path, "/v1")
	anth := strings.HasPrefix(path, "/messages")
	if !equal(bearer(r), g.key) && !equal(r.Header.Get("X-Api-Key"), g.key) {
		writeProblem(w, fail(401, "invalid_api_key", "invalid gateway key"), anth)
		return
	}
	if g.config().Stop && path != "/messages/count_tokens" {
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
	case "POST /messages", "POST /messages/count_tokens", "POST /chat/completions", "POST /images/generations", "POST /images/edits":
		g.infer(w, r, path)
	default:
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
	go g.feihuSchedulerLoop(ctx)
	done := make(chan struct{})
	go func() {
		<-ctx.Done()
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
