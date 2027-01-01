package gateway

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type login struct {
	kind, slot, ua, uid, status string
	expires, next               time.Time
	interval                    time.Duration
	ticket, phone, redirect     string
	attempts                    int
}

func (g *gateway) loginRoute(s *login) (route, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if s.ua == "" {
		d := Account{Slot: s.slot}
		if e := g.assignLocked(&d); e != nil {
			return route{}, e
		}
		s.slot = d.Slot
		s.ua = randomElectronUA()
	}
	client, e := g.clientLocked(s.slot)
	return route{client: client, slot: s.slot, ua: s.ua}, e
}
func isIAM(token string) bool {
	return strings.HasSuffix(str(jwt(token)["iss"]), "/iam")
}

func (g *gateway) confirmIAM(ctx context.Context, rt route) *problem {
	u, _ := url.Parse(g.origin)
	if str(jwt(rt.access)["iss"]) != u.Host+"/iam" || expiry(0, rt.access) <= time.Now().Unix() {
		return fail(401, "iam", "登录凭据来源或有效期异常")
	}
	ctx, cancel := context.WithTimeout(ctx, seconds(g.config().Timeout))
	defer cancel()
	resp, p := g.send(ctx, rt, g.auth+"/iam/confirm", "application/json", []byte("{}"), nil)
	if p != nil {
		return p
	}
	_, body, p := readJSON(resp, 1<<20)
	if p != nil {
		return p
	}
	if body["code"] != json.Number("0") {
		return fail(502, "iam", "登录会话确认失败，请重新授权")
	}
	return nil
}
func (g *gateway) saveLogin(ctx context.Context, rt route, m obj) (string, error) {
	token := str(m["access_token"])
	if token == "" {
		return "", errors.New("登录响应缺少凭据")
	}
	rt.access = token
	rt.office = str(m["office_identity"])
	known := first(m, "uid", "user_id")
	if known == "" {
		known = first(jwt(token), "user_id", "uid", "sub")
	}
	g.mu.Lock()
	if a := g.accounts[known]; a != nil {
		if a.Hold == "review" {
			g.mu.Unlock()
			return "", localFailure(403, "review_required", "受限账号需要先人工确认恢复")
		}
		client, err := g.clientLocked(a.Slot, a.UID)
		if err != nil {
			g.mu.Unlock()
			return "", err
		}
		rt.owner, rt.version, rt.reauth = a, a.version, true
		rt.ua, rt.slot, rt.client = a.UA, a.Slot, client
	}
	g.mu.Unlock()
	iam := isIAM(token)
	if iam {
		if p := g.confirmIAM(ctx, rt); p != nil {
			return "", p
		}
	}
	// Keep the credential and profile boundary explicit. Never accept scheduling fields from upstream.
	data := obj{"access_token": token, "refresh_token": str(m["refresh_token"]), "office_identity": rt.office, "uid": first(m, "uid", "user_id"), "nickname": first(m, "name", "nickname"), "expires_at": m["expires_at"]}
	if data["uid"] == "" {
		if profile, p := g.jsonCall(ctx, rt, g.auth+"/user_info", nil); p != nil {
			return "", p
		} else {
			data["uid"] = first(profile, "id", "user_id", "uid")
			if name := first(profile, "name", "nickname"); name != "" {
				data["nickname"] = name
			}
			if org := str(profile["office_identity"]); org != "" {
				data["office_identity"] = org
			}
		}
	}
	id, access, e := accountIdentity(data)
	if e != nil {
		return "", e
	}
	g.mu.Lock()
	if old := g.accounts[id]; old != nil && old.Hold == "review" {
		g.mu.Unlock()
		return "", localFailure(403, "review_required", "受限账号需要先人工确认恢复")
	}
	if rt.owner != nil && (rt.owner.UID != id || g.accounts[id] != rt.owner || rt.owner.version != rt.version) {
		g.mu.Unlock()
		return "", errors.New("登录账号与返回的身份不一致")
	}
	if old := g.accounts[id]; old == nil {
		data["user_agent"] = rt.ua
		data["proxy_slot"] = rt.slot
	} else if data["nickname"] == "" {
		delete(data, "nickname")
	}
	d, e := g.prepareAccountLocked(data, id, access)
	if e != nil {
		g.mu.Unlock()
		return "", e
	}
	if e := g.commitAccountLocked(d); e != nil {
		g.mu.Unlock()
		return "", e
	}
	g.revokeClaimTicketsLocked(id)
	if iam {
		g.accounts[id].confirmed = digest(token)
	}
	g.mu.Unlock()

	// Desktop login reward (3000 points): grant automatically right after login.
	// Idempotent server-side, so also safe when refreshing an existing account.
	g.grantDesktopLoginBonusAfterLogin(ctx, id)
	return id, nil
}
func (g *gateway) exchange(ctx context.Context, code, slot string) (string, error) {
	rt, e := g.loginRoute(&login{slot: slot})
	if e != nil {
		return "", e
	}
	m, p := g.jsonCall(ctx, rt, g.auth+"/login_with_authorization_code", obj{"authorization_code": code})
	if p != nil {
		if p.Status == 429 || p.Local {
			return "", p
		}
		if p.Code == "200035" {
			return "", fail(400, "200035", "授权码已失效，请重新发起登录")
		}
		if p.Status >= 500 {
			return "", errors.New("登录服务暂时不可用，请稍后重试")
		}
		return "", errors.New("授权失败或授权码已过期")
	}
	return g.saveLogin(ctx, rt, m)
}
func (g *gateway) gcLoginLocked() {
	now := time.Now()
	for k, s := range g.oauth {
		if !s.expires.After(now) {
			delete(g.oauth, k)
		}
	}
	for k, t := range g.smsSent {
		if now.Sub(t) >= time.Minute {
			delete(g.smsSent, k)
		}
	}
}

// parseOAuthCallbackCode accepts custom-scheme desktop callbacks, the session's
// exact HTTP redirect (allowing loopback host aliases on the same port), and raw codes.
func parseOAuthCallbackCode(raw, id, redirect string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" || id == "" {
		return "", false
	}
	if strings.HasPrefix(raw, "ac_") && !strings.Contains(raw, "://") && !strings.Contains(raw, "?") {
		return raw, true
	}
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Fragment != "" || u.Query().Get("state") != id {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "office-raccoon":
		if !strings.EqualFold(u.Host, "auth") || u.Path != "/callback" {
			return "", false
		}
	case "http", "https":
		ok := u.Scheme+"://"+u.Host+u.EscapedPath() == redirect
		if !ok && u.Path == "/auth/callback" {
			if r, err := url.Parse(redirect); err == nil && u.Scheme == r.Scheme && u.Port() == r.Port() {
				isLoop := func(h string) bool { return h == "localhost" || h == "::1" || strings.HasPrefix(h, "127.") }
				ok = isLoop(u.Hostname()) && isLoop(r.Hostname())
			}
		}
		if !ok {
			return "", false
		}
	default:
		return "", false
	}
	code := u.Query().Get("code")
	if code == "" {
		code = u.Query().Get("authorization_code")
	}
	return code, code != ""
}

func (g *gateway) authorization(ctx context.Context, path string, m obj) (obj, error) {
	g.mu.Lock()
	g.gcLoginLocked()
	if strings.HasSuffix(path, "/start") {
		defer g.mu.Unlock()
		baseURL := strings.TrimRight(g.cfg.Config.Callback, "/")
		if baseURL == "" {
			port := g.callbackPort
			if port < 1024 || port > 65535 {
				port = 8788
			}
			baseURL = "http://127.0.0.1:" + strconv.Itoa(port)
		}
		id := nonce(32)
		redirect := baseURL + "/auth/callback"
		q := url.Values{"state": {id}, "redirect": {redirect}, "appname": {"raccoon2api-go"}}
		// The provider names its loopback grant "desktop"; no desktop app is launched.
		if strings.HasPrefix(redirect, "http://127.0.0.1:") || strings.HasPrefix(redirect, "http://localhost:") {
			q.Set("login_source", "desktop")
			q.Set("desktop_callback", "loopback")
		}
		g.oauth[id] = &login{kind: "browser", redirect: redirect, slot: str(m["slot_id"]), status: "pending", expires: time.Now().Add(10 * time.Minute)}
		return obj{"ok": true, "session_id": id, "auth_url": g.origin + "/code/authorize?" + q.Encode(), "expires_in": 600, "redirect": redirect}, nil
	}
	id := str(m["session_id"])
	s := g.oauth[id]
	if s == nil {
		g.mu.Unlock()
		return nil, errors.New("登录已过期，请重试")
	}
	if strings.HasSuffix(path, "/cancel") {
		defer g.mu.Unlock()
		if s.status == "working" {
			return nil, errors.New("正在处理登录，请稍候")
		}
		delete(g.oauth, id)
		return obj{"ok": true}, nil
	}
	if s.kind != "browser" {
		g.mu.Unlock()
		return nil, errors.New("登录类型不匹配")
	}
	if strings.HasSuffix(path, "/poll") {
		defer g.mu.Unlock()
		return obj{"ok": true, "uid": s.uid, "status": s.status}, nil
	}
	code := str(m["code"])
	if v := str(m["callback_url"]); v != "" {
		parsed, ok := parseOAuthCallbackCode(v, id, s.redirect)
		if !ok {
			g.mu.Unlock()
			return nil, errors.New("回调地址与当前登录会话不匹配")
		}
		code = parsed
	}
	if code == "" || len(code) > 4096 || s.status != "pending" {
		g.mu.Unlock()
		return nil, errors.New("缺少授权码或会话已使用")
	}
	s.status = "working"
	g.mu.Unlock()
	uid, e := g.exchange(ctx, code, s.slot)
	g.mu.Lock()
	defer g.mu.Unlock()
	if e != nil {
		s.status = "failed"
		return nil, e
	}
	s.uid = uid
	s.status = "complete"
	return obj{"ok": true, "status": "complete", "uid": uid}, nil
}

var mobile = regexp.MustCompile(`^1[0-9]{10}$`)
var smsCode = regexp.MustCompile(`^[0-9]{6}$`)

// The provider's SMS API expects base64(IV || AES-128-CFB(phone)) over TLS.
// The protocol constant is public, not a storage encryption key.
func phoneField(phone string) string {
	block, _ := aes.NewCipher([]byte("senseraccoon2023"))
	b := make([]byte, aes.BlockSize+len(phone))
	iv := b[:aes.BlockSize]
	rand.Read(iv)
	cipher.NewCFBEncrypter(block, iv).XORKeyStream(b[aes.BlockSize:], []byte(phone))
	return base64.StdEncoding.EncodeToString(b)
}
func (g *gateway) iam(ctx context.Context, rt route, path string, in obj) (obj, error) {
	ctx, cancel := context.WithTimeout(ctx, seconds(g.config().Timeout))
	defer cancel()
	resp, p := g.send(ctx, rt, g.origin+"/api/iam/v1/auth/mp/qrcode"+path, "application/json", encode(in), nil)
	if p != nil {
		return nil, p
	}
	defer resp.Body.Close()
	if resp.StatusCode == 429 {
		p := fail(429, "rate_limit", "扫码服务限流")
		applyRetryAfter(resp, p)
		return nil, p
	}
	// IAM has its own "OK" envelope, unlike the web API's numeric code.
	var envelope obj
	b, e := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if e != nil || decode(b, &envelope) != nil {
		return nil, errors.New("无效的扫码服务响应")
	}
	code := str(envelope["code"])
	if code == "AUTH_QRCODE_EXPIRED" || code == "AUTH_QRCODE_INVALID" || resp.StatusCode == 401 || resp.StatusCode == 410 {
		return obj{"status": "expired"}, nil
	}
	if resp.StatusCode != 200 || code != "OK" || object(envelope["data"]) == nil {
		return nil, errors.New("扫码暂不可用，请改用浏览器登录")
	}
	return object(envelope["data"]), nil
}
func (g *gateway) startInteractive(ctx context.Context, qr bool, m obj) (obj, error) {
	s := &login{kind: "sms", slot: str(m["slot_id"]), expires: time.Now().Add(5 * time.Minute), status: "pending"}
	rt, e := g.loginRoute(s)
	if e != nil {
		return nil, e
	}
	id := nonce(32)
	reply := obj{"ok": true, "session_id": id, "expires_in": 300}
	if qr {
		s.kind = "qr"
		data, e := g.iam(ctx, rt, "", obj{})
		if e != nil {
			return nil, e
		}
		s.ticket = str(data["qrcode_code"])
		path := str(data["scan_path"])
		if s.ticket == "" || !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") || strings.ContainsAny(path, "\\\r\n") {
			return nil, errors.New("无效的扫码地址")
		}
		u, _ := url.Parse(g.origin)
		u.Path = strings.SplitN(path, "?", 2)[0]
		u.RawQuery = url.Values{"code": {s.ticket}, "appname": {"商汤小浣熊官网"}, "source": {"platform"}}.Encode()
		ttl := int(number(data["expires_in"]))
		if ttl <= 0 {
			ttl = 300
		}
		interval := int(number(data["poll_interval"]))
		if interval <= 0 {
			interval = 2
		}
		s.expires = time.Now().Add(seconds(min(3600, ttl)))
		s.interval = seconds(min(60, interval))
		s.next = time.Now().Add(s.interval)
		reply["scan_url"] = u.String()
		reply["expires_in"] = min(3600, ttl)
		reply["interval"] = min(60, interval)
	} else {
		s.phone = str(m["phone"])
		captcha := str(m["captcha_param"])
		if !mobile.MatchString(s.phone) || captcha == "" || len(captcha) > 65536 {
			return nil, errors.New("请填写 11 位手机号并完成图形验证")
		}
		key := digest(s.phone)
		g.mu.Lock()
		g.gcLoginLocked()
		if _, ok := g.smsSent[key]; ok {
			g.mu.Unlock()
			return nil, errors.New("请等待 60 秒再发送")
		}
		g.smsSent[key] = time.Now()
		g.mu.Unlock()
		_, p := g.jsonCall(ctx, rt, g.auth+"/send_sms", obj{"phone": phoneField(s.phone), "nation_code": "86", "captcha_param": captcha})
		if p != nil {
			if p.Status == 429 || p.Local {
				return nil, p
			}
			return nil, errors.New("短信发送失败，请稍后重新完成图形验证")
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gcLoginLocked()
	g.oauth[id] = s
	return reply, nil
}

func (g *gateway) interactive(ctx context.Context, path string, m obj) (obj, error) {
	switch path {
	case "accounts/qr/start":
		return g.startInteractive(ctx, true, m)
	case "accounts/sms/send":
		return g.startInteractive(ctx, false, m)
	}
	qr := path == "accounts/qr/poll"
	id := str(m["session_id"])
	code := str(m["sms_code"])
	g.mu.Lock()
	g.gcLoginLocked()
	s := g.oauth[id]
	if s == nil || qr && s.kind != "qr" || !qr && s.kind != "sms" {
		g.mu.Unlock()
		return nil, errors.New("登录已过期，请重试")
	}
	if !qr && !smsCode.MatchString(code) {
		g.mu.Unlock()
		return nil, errors.New("请填写 6 位验证码")
	}
	if s.status == "working" || time.Now().Before(s.next) {
		g.mu.Unlock()
		return obj{"ok": true, "status": "pending"}, nil
	}
	s.status = "working"
	s.next = time.Now().Add(s.interval)
	s.attempts++
	g.mu.Unlock()
	rt, err := g.loginRoute(s)
	var data obj
	if err == nil {
		if qr {
			data, err = g.iam(ctx, rt, "/login", obj{"qrcode_code": s.ticket})
		} else {
			var p *problem
			data, p = g.jsonCall(ctx, rt, g.auth+"/login_with_sms", obj{"phone": phoneField(s.phone), "nation_code": "86", "sms_code": code})
			if p != nil {
				if p.Status == 429 || p.Local {
					err = p
				} else {
					err = errors.New("短信登录失败，请核对验证码或重新发送")
				}
			}
		}
	}
	status := "success"
	if err == nil && qr {
		status = str(data["status"])
		if status == "" {
			status = "pending"
		}
	}
	uid := ""
	if err == nil && status == "success" {
		uid, err = g.saveLogin(ctx, rt, data)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	s.status = "pending"
	if err != nil {
		if qr || s.attempts >= 5 {
			delete(g.oauth, id)
		}
		return nil, err
	}
	switch status {
	case "success":
		status = "complete"
		delete(g.oauth, id)
	case "expired", "canceled":
		delete(g.oauth, id)
	case "logging":
	default:
		status = "pending"
	}
	return obj{"ok": true, "status": status, "uid": uid}, nil
}

func (g *gateway) smsPageAdmin(path string, m obj) (obj, error) {
	if strings.HasSuffix(path, "/start") {
		if g.config().Stop {
			return nil, localFailure(503, "outbound_stopped", "所有出站请求已停止")
		}
		s := &login{kind: "sms_page", slot: str(m["slot_id"]), status: "pending", expires: time.Now().Add(10 * time.Minute)}
		if _, err := g.loginRoute(s); err != nil {
			return nil, err
		}
		id := nonce(32)
		g.mu.Lock()
		g.gcLoginLocked()
		g.oauth[id] = s
		g.mu.Unlock()
		return obj{"ok": true, "session_id": id, "login_url": "/sms-login?t=" + id, "expires_in": 600}, nil
	}
	id := str(m["session_id"])
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gcLoginLocked()
	s := g.oauth[id]
	if s == nil || s.kind != "sms_page" {
		return nil, errors.New("登录已过期，请重试")
	}
	out := obj{"ok": true, "status": s.status, "uid": s.uid}
	if s.status == "complete" {
		delete(g.oauth, id)
	}
	return out, nil
}

func (g *gateway) hasActiveSMSPage(ticket string) bool {
	if ticket == "" {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gcLoginLocked()
	s := g.oauth[ticket]
	return s != nil && s.kind == "sms_page" && s.status != "complete"
}

func (g *gateway) smsPageSend(ctx context.Context, m obj) (obj, error) {
	if g.config().Stop {
		return nil, localFailure(503, "outbound_stopped", "所有出站请求已停止")
	}
	id := str(m["ticket"])
	phone := str(m["phone"])
	captcha := str(m["captcha_param"])
	if !mobile.MatchString(phone) || captcha == "" || len(captcha) > 65536 {
		return nil, errors.New("请填写 11 位手机号并完成安全验证")
	}
	g.mu.Lock()
	g.gcLoginLocked()
	s := g.oauth[id]
	if s == nil || s.kind != "sms_page" || s.status == "complete" {
		g.mu.Unlock()
		return nil, errors.New("登录会话已过期或已完成，请返回管理面板重新发起")
	}
	if s.status == "working" {
		g.mu.Unlock()
		return nil, errors.New("正在处理请求，请稍候")
	}
	key := digest(phone)
	if _, ok := g.smsSent[key]; ok {
		g.mu.Unlock()
		return nil, errors.New("请等待 60 秒再发送")
	}
	g.smsSent[key] = time.Now()
	s.status = "working"
	g.mu.Unlock()

	rt, err := g.loginRoute(s)
	if err == nil {
		_, p := g.jsonCall(ctx, rt, g.auth+"/send_sms", obj{"phone": phoneField(phone), "nation_code": "86", "captcha_param": captcha})
		if p != nil {
			if p.Status == 429 || p.Local {
				err = p
			} else {
				err = errors.New("短信发送失败，请稍后重试")
			}
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err != nil {
		if s.phone != "" {
			s.status = "sent"
		} else {
			s.status = "pending"
		}
		return nil, err
	}
	s.phone = phone
	s.status = "sent"
	return obj{"ok": true}, nil
}

func (g *gateway) smsPageVerify(ctx context.Context, m obj) (obj, error) {
	if g.config().Stop {
		return nil, localFailure(503, "outbound_stopped", "所有出站请求已停止")
	}
	id := str(m["ticket"])
	code := str(m["sms_code"])
	if !smsCode.MatchString(code) {
		return nil, errors.New("请填写 6 位验证码")
	}
	g.mu.Lock()
	g.gcLoginLocked()
	s := g.oauth[id]
	if s == nil || s.kind != "sms_page" || s.status == "complete" {
		g.mu.Unlock()
		return nil, errors.New("登录会话已过期或已完成，请返回管理面板重新发起")
	}
	if s.phone == "" {
		g.mu.Unlock()
		return nil, errors.New("请先获取短信验证码")
	}
	if s.status == "working" {
		g.mu.Unlock()
		return nil, errors.New("正在登录，请稍候")
	}
	s.status = "working"
	s.attempts++
	phone := s.phone
	g.mu.Unlock()

	rt, err := g.loginRoute(s)
	var data obj
	if err == nil {
		var p *problem
		data, p = g.jsonCall(ctx, rt, g.auth+"/login_with_sms", obj{"phone": phoneField(phone), "nation_code": "86", "sms_code": code})
		if p != nil {
			if p.Status == 429 || p.Local {
				err = p
			} else {
				err = errors.New("短信登录失败，请核对验证码或重新发送")
			}
		}
	}
	uid := ""
	if err == nil {
		uid, err = g.saveLogin(ctx, rt, data)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err != nil {
		s.status = "sent"
		if s.attempts >= 5 {
			delete(g.oauth, id)
		}
		return nil, err
	}
	s.uid = uid
	s.status = "complete"
	return obj{"ok": true, "status": "complete", "uid": uid}, nil
}
