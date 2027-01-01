package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type claimTicket struct {
	UID       string
	ExpiresAt time.Time
}

func walletSummary(balance obj) obj {
	if balance == nil {
		return nil
	}
	value := func(keys ...string) float64 {
		for _, key := range keys {
			if balance[key] != nil {
				return number(balance[key])
			}
		}
		return 0
	}
	daily, monthly := value("daily_points"), value("monthly_points")
	reward, topup := value("reward_points"), value("topup_points")
	dailyFrozen := value("daily_frozen", "daily_points_frozen", "frozen_daily_points", "daily_frozen_points")
	monthlyFrozen := value("monthly_frozen", "monthly_points_frozen", "frozen_monthly_points", "monthly_frozen_points")
	rewardFrozen := value("reward_frozen", "reward_points_frozen", "frozen_reward_points", "reward_frozen_points")
	topupFrozen := value("topup_frozen", "topup_points_frozen", "frozen_topup_points", "topup_frozen_points")
	return obj{"daily": daily, "monthly": monthly, "reward": reward, "topup": topup, "daily_points": daily, "monthly_points": monthly, "reward_points": reward, "topup_points": topup, "daily_frozen": dailyFrozen, "monthly_frozen": monthlyFrozen, "reward_frozen": rewardFrozen, "topup_frozen": topupFrozen, "frozen": obj{
		"daily": dailyFrozen, "monthly": monthlyFrozen, "reward": rewardFrozen, "topup": topupFrozen,
	}}
}
func expiryUnix(v any) int64 {
	raw := strings.TrimSpace(str(v))
	if raw == "" {
		return 0
	}
	if n := int64(number(raw)); n > 0 {
		if n > 1e11 {
			n /= 1000
		}
		return n
	}
	for _, layout := range []string{time.RFC3339Nano, time.DateTime, time.DateOnly} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t.Unix()
		}
	}
	return 0
}
func dailyGrantRow(row obj) bool {
	return str(row["biz_type"]) == "daily_grant" || str(row["biz_type"]) == "" && str(row["event_name"]) == "每日积分发放"
}
func earliestDailyExpiry(items []any) obj {
	var earliest int64
	var points float64
	now := time.Now().Unix()
	for _, raw := range items {
		row := object(raw)
		if !dailyGrantRow(row) || number(row["points"]) <= 0 {
			continue
		}
		exp := expiryUnix(first(row, "expire_at", "expired_at"))
		if exp <= now || earliest != 0 && exp > earliest {
			continue
		}
		if earliest == exp {
			points += number(row["points"])
		} else {
			earliest, points = exp, number(row["points"])
		}
	}
	if earliest == 0 {
		return nil
	}
	return obj{"expire_at": earliest, "points": points}
}

func (g *gateway) deviceDiagnosis(ctx context.Context, a *account) (string, obj) {
	info, p := g.control(ctx, a, g.auth+"/user_info", nil)
	if p != nil {
		return "", nil
	}
	td := object(info["trusted_device"])
	state := first(td, "device_bind_state", "device_state")
	if state == "" {
		state = str(info["device_state"])
	}
	if state == "" {
		if bound, ok := td["bound"].(bool); ok {
			if bound {
				state = "bound"
			} else {
				state = "unbound"
			}
		}
	}
	if state == "" {
		if bound, ok := info["device_bound"].(bool); ok {
			if bound {
				state = "bound"
			} else {
				state = "unbound"
			}
		}
	}
	if state == "" {
		return "", nil
	}
	switch strings.ToLower(state) {
	case "not_bound", "not-bound", "notbound", "unbound", "未绑定":
		state = "unbound"
	case "bound", "已绑定":
		state = "bound"
	}
	g.mu.Lock()
	if g.accounts[a.UID] == a {
		d := a.Account
		d.DeviceState = state
		_ = g.saveLocked(a, d)
	}
	g.mu.Unlock()
	message := ""
	if state == "unbound" {
		message = "未绑定可信设备，无法领取每日积分"
	}
	return state, obj{"device_state": state, "device_reason": str(td["reason"]), "message": message}
}
func deviceUUID() string {
	h := nonce(16)
	return fmt.Sprintf("%s-%s-4%s-%s-%s", h[:8], h[8:12], h[13:16], h[16:20], h[20:32])
}
func (g *gateway) bindDevice(ctx context.Context, uid string) (obj, error) {
	if g.config().Stop {
		return nil, localFailure(503, "outbound_stopped", "所有出站请求已停止")
	}
	uid = strings.TrimSpace(uid)
	if uid == "" {
		return nil, fmt.Errorf("uid required")
	}
	g.mu.Lock()
	a := g.accounts[uid]
	if a == nil {
		g.mu.Unlock()
		return nil, fmt.Errorf("unknown uid")
	}
	if a.Disabled {
		g.mu.Unlock()
		return nil, localFailure(503, "disabled", "账号已停用")
	}
	deviceID := a.DeviceID
	g.mu.Unlock()
	if deviceID == "" {
		deviceID = deviceUUID()
	}
	if p := g.token(ctx, a, ""); p != nil {
		return nil, p
	}
	rt, p := g.routeFor(ctx, a)
	if p != nil {
		return nil, p
	}
	// Matches DesktopTrustedDeviceApi.bindCurrentDevice in @raccoon/office-desktop v1.4.0.
	// client_version comes from app.getVersion() ("1.4.0", no leading "v") and the
	// official headers only carry platform / device ID / version / request ID.
	platform := desktopPlatform()
	version := desktopClientVersion
	payload := obj{"client_device_id_source": "unknown", "client_device_id": deviceID, "client_platform": platform, "client_version": version, "device_name": "DESKTOP-" + strings.ToUpper(digest("device-name|" + uid)[:7]), "os": platformOS(platform), "os_version": "10.0.19045", "application": "desktop", "push_permission": "unknown"}
	headers := http.Header{}
	headers.Set("X-Client-Platform", platform)
	headers.Set("X-Client-Device-ID", deviceID)
	headers.Set("X-Client-Version", version)
	headers.Set("X-Request-Id", nonce(12))
	resp, p := g.send(ctx, rt, g.auth+"/devices_current_bind", "application/json", encode(payload), headers)
	if p != nil {
		return nil, p
	}
	raw, data, p := readJSON(resp, 8<<20)
	if p != nil {
		lower := strings.ToLower(string(raw))
		if strings.Contains(lower, "100002") && (strings.Contains(lower, "already") || strings.Contains(lower, "exist") || strings.Contains(lower, "bound") || strings.Contains(lower, "mismatch") || strings.Contains(lower, "已绑定")) {
			if err := g.saveDeviceBinding(a, uid, deviceID); err != nil {
				return nil, localFailure(500, "storage", err.Error())
			}
			g.audit(obj{"event": "device_bind", "account": uid, "already_bound": true})
			return obj{"ok": true, "uid": uid, "device_bound": "bound", "message": "该会话已绑定可信设备"}, nil
		}
		return nil, p
	}
	if code := envelopeCode(raw); code != 0 {
		if code == 100002 {
			if err := g.saveDeviceBinding(a, uid, deviceID); err != nil {
				return nil, localFailure(500, "storage", err.Error())
			}
			return obj{"ok": true, "uid": uid, "device_bound": "bound", "message": "该会话已绑定可信设备"}, nil
		}
		return nil, localFailure(502, fmt.Sprintf("bind_%d", code), "可信设备绑定返回业务码 "+fmt.Sprint(code))
	}
	if nested := object(data["data"]); nested != nil {
		data = nested
	}
	boundID := first(data, "device_id", "client_device_id")
	if err := g.saveDeviceBinding(a, uid, deviceID); err != nil {
		return nil, localFailure(500, "storage", err.Error())
	}
	g.audit(obj{"event": "device_bind", "account": uid})
	return obj{"ok": true, "uid": uid, "device_id": boundID, "device_bound": "bound", "message": "可信设备绑定成功"}, nil
}

func platformOS(platform string) string {
	switch platform {
	case "desktop-windows":
		return "windows"
	case "desktop-macos":
		return "darwin"
	default:
		return "linux"
	}
}

func (g *gateway) saveDeviceBinding(a *account, uid, deviceID string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.accounts[uid] == a {
		d := a.Account
		d.DeviceID, d.DeviceState = deviceID, "bound"
		return g.saveLocked(a, d)
	}
	return errors.New("账号已变更")
}

func (g *gateway) pruneClaimTicketsLocked(now time.Time) {
	for ticket, item := range g.claimTickets {
		if !item.ExpiresAt.After(now) {
			delete(g.claimTickets, ticket)
		}
	}
}

// claimTicketLinks returns both the gateway-hosted captcha claim page (works in
// any browser with no extension or xiaohuanxiong.com cookies needed) and the
// official-page + Stay script fallback link.
func (g *gateway) claimTicketLinks(uid string) (obj, error) {
	if g.config().Stop {
		return nil, localFailure(503, "outbound_stopped", "所有出站请求已停止")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	a := g.accounts[strings.TrimSpace(uid)]
	if a == nil {
		return nil, errors.New("unknown uid")
	}
	if a.Disabled {
		return nil, localFailure(503, "disabled", "账号已停用")
	}
	if strings.TrimSpace(a.Access) == "" {
		return nil, localFailure(401, "auth", "账号缺少 access token")
	}
	now := time.Now()
	g.pruneClaimTicketsLocked(now)
	if len(g.claimTickets) >= 64 {
		return nil, localFailure(429, "claim_ticket_limit", "领取会话过多，请稍后重试")
	}
	pageTicket := nonce(24)
	g.claimTickets[pageTicket] = claimTicket{UID: a.UID, ExpiresAt: now.Add(10 * time.Minute)}
	webTicket := nonce(24)
	g.claimTickets[webTicket] = claimTicket{UID: a.UID, ExpiresAt: now.Add(10 * time.Minute)}
	g.audit(obj{"event": "claim_ticket", "account": a.UID, "mode": "page"})
	return obj{
		"ok":          true,
		"ticket":      webTicket,
		"mode":        "page",
		"expires_in":  600,
		"claim_url":   g.origin + "/work/home#rc_ticket=" + webTicket,
		"page_ticket": pageTicket,
		"page_url":    "/daily-claim?t=" + pageTicket,
		"page_path":   "/daily-claim?t=" + pageTicket,
		"script_url":  "/claim/stay.user.js",
	}, nil
}

func (g *gateway) claimAccountForTicket(ticket string) (*account, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.pruneClaimTicketsLocked(time.Now())
	item, ok := g.claimTickets[ticket]
	if !ok {
		return nil, false
	}
	a := g.accounts[item.UID]
	if a == nil || a.Disabled || a.Access == "" {
		return nil, false
	}
	return a, true
}

// --- Interactive page endpoints (ticket-authenticated, strict Origin) ---

// claimTicketOriginOK enforces strict same-origin POSTs for the public claim page.
func (g *gateway) claimTicketOriginOK(r *http.Request) (string, bool) {
	origin := r.Header.Get("Origin")
	if origin == "" || (origin != g.origin && origin != requestOriginOf(r)) {
		return "", false
	}
	return origin, true
}

func (g *gateway) claimPageStart(r *http.Request, ticket string) (obj, *problem) {
	if _, ok := g.claimTicketOriginOK(r); !ok {
		return nil, fail(403, "csrf", "Origin 校验失败")
	}
	a, ok := g.claimAccountForTicket(ticket)
	if !ok {
		return nil, fail(404, "claim_ticket_expired", "领取会话已过期或无效，请从管理面板重新打开")
	}
	ctx, cancel := context.WithTimeout(r.Context(), 40*time.Second)
	defer cancel()
	status, m, p := g.dailyStatus(ctx, a)
	if p != nil {
		return nil, p
	}
	out := obj{"ok": true, "status": status, "uid": a.UID, "business_date": m["business_date"], "points": m["points"]}
	if status == "manual_required" {
		if token := str(m["claim_token"]); token != "" {
			out["claim_token"] = token
			out["grant_points"] = number(m["points"])
		}
	}
	return out, nil
}

func (g *gateway) claimPageSubmit(r *http.Request, ticket string, m obj) (obj, *problem) {
	if _, ok := g.claimTicketOriginOK(r); !ok {
		return nil, fail(403, "csrf", "Origin 校验失败")
	}
	a, ok := g.claimAccountForTicket(ticket)
	if !ok {
		return nil, fail(404, "claim_ticket_expired", "领取会话已过期或无效，请从管理面板重新打开")
	}
	token := strings.TrimSpace(str(m["claim_token"]))
	param := strings.TrimSpace(str(m["captcha_param"]))
	if len(token) > 4096 || len(param) > 65536 || token == "" || param == "" {
		return nil, fail(400, "claim_param_required", "缺少有效的 claim_token 或 captcha_param")
	}
	ctx, cancel := context.WithTimeout(r.Context(), 40*time.Second)
	defer cancel()
	return g.executeClaimAttempt(ctx, a, token, param), nil
}

// executeClaimAttempt submits one /daily-claim call and applies the official
// 1000201-1000207 state machine without losing token semantics.
func (g *gateway) executeClaimAttempt(ctx context.Context, a *account, claimToken, captchaParam string) obj {
	data, code, prob := g.claimDailyPoints(ctx, a, claimToken, captchaParam)
	if prob != nil {
		if code == 0 {
			return obj{"ok": false, "kind": "transport", "message": prob.Message, "keep_token": true}
		}
	}
	if code == 0 {
		g.finishClaimSuccess(ctx, a)
		return obj{"ok": true, "status": "claimed", "captchaResult": true, "bizResult": true, "granted_points": data["granted_points"], "available_points": data["available_points"], "data": data}
	}
	action, clearToken := dailyClaimErrorAction(code)
	out := obj{"ok": false, "code": code, "action": action, "kind": action, "clear_token": clearToken, "keep_token": !clearToken, "captchaResult": false, "bizResult": false}
	switch action {
	case "already_claimed":
		g.finishClaimSuccess(ctx, a)
		out["ok"] = true
		out["status"] = "claimed"
		out["message"] = "今日积分已领取"
	case "reprepare":
		// Official client clears the token and prepares again immediately.
		fresh, prepCode, prepProb := g.prepareDailyRaw(ctx, a)
		if prepProb == nil && prepCode == 0 && str(fresh["claim_token"]) != "" {
			out["claim_token"] = fresh["claim_token"]
			out["grant_points"] = number(fresh["points"])
			out["reprepared"] = true
		} else if prepCode == 1000204 {
			g.finishClaimSuccess(ctx, a)
			out["ok"] = true
			out["status"] = "claimed"
		}
		out["message"] = "领取令牌已刷新，请重新完成滑块验证"
	case "retry_captcha":
		out["message"] = "验证参数校验未通过，请重新完成滑块验证"
	case "captcha_unavailable":
		out["message"] = "验证码服务暂时不可用，请稍后重试"
	case "confirming":
		out["message"] = "领取结果确认中，请稍后确认或重试"
	case "biz_failed":
		out["message"] = "领取未成功（业务处理失败），令牌已保留，可重新验证重试"
	default:
		out["message"] = fmt.Sprintf("领取失败（业务码 %d）", code)
	}
	return out
}

func (g *gateway) finishClaimSuccess(ctx context.Context, a *account) {
	_, _ = g.balanceForce(ctx, a, true)
	_, _ = g.control(ctx, a, g.origin+"/api/web/office/v3/setting_info", nil)
	now := time.Now()
	g.mu.Lock()
	if g.accounts[a.UID] == a {
		d := a.Account
		d.Claim = "claimed"
		if err := g.saveLocked(a, d); err != nil {
			_ = err
		}
	}
	g.mu.Unlock()
	g.recordCheckin(now, checkinAccountSummary{UID: a.UID, Status: "claimed", Attempts: 1}, ctx.Value(backgroundKey{}) == true)
}

// --- Automated CDP browser claim (page-driven state machine) ---

// browserClaimPage opens our /daily-claim page in the gateway's Chromium session
// and clicks the verify button so a human only needs to complete the slider.
// The page itself runs prepare -> captcha -> /daily-claim and all 100020x states.
func (g *gateway) browserClaimPage(ctx context.Context, a *account, timeout time.Duration, onPhase func(string)) (obj, error) {
	if timeout <= 0 {
		timeout = 45 * time.Second
	}
	if onPhase == nil {
		onPhase = func(string) {}
	}
	ticket, err := g.newPageClaimTicket(a.UID)
	if err != nil {
		return nil, err
	}
	defer func() {
		g.mu.Lock()
		delete(g.claimTickets, ticket)
		g.mu.Unlock()
	}()
	pageURL := g.localOrigin() + "/daily-claim?t=" + ticket + "&mode=cdp"

	g.mu.Lock()
	slot := a.Slot
	g.mu.Unlock()
	var proxyURL string
	if slot != "" {
		g.mu.Lock()
		for _, s := range g.cfg.Slots {
			if s.ID == slot && s.Enabled {
				if u, uerr := parseExpandedProxyURL(s.URL, s.ID); uerr == nil {
					proxyURL = u.String()
				}
				break
			}
		}
		g.mu.Unlock()
		if proxyURL == "" {
			return nil, errors.New("账号绑定代理不可用")
		}
	}

	rs := g.feihuState()
	rs.mu.Lock()
	runBrowser := rs.browserRunner
	rs.mu.Unlock()
	if runBrowser == nil {
		runBrowser = g.runBrowserSession
	}

	var result obj
	err = runBrowser(ctx, proxyURL, func(bd browserDriver) error {
		driver, ok := bd.(*replenishBrowserDriver)
		if !ok {
			// Test / custom driver hook: allow direct CDP-capable mock via interface.
			if pg, ok2 := bd.(interface {
				runClaimPage(ctx context.Context, pageURL string, timeout time.Duration, onPhase func(string)) (obj, error)
			}); ok2 {
				res, rerr := pg.runClaimPage(ctx, pageURL, timeout, onPhase)
				result = res
				return rerr
			}
			return errors.New("当前浏览器驱动不支持领取页会话")
		}
		res, rerr := driver.runClaimPage(ctx, pageURL, timeout, onPhase)
		result = res
		return rerr
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (g *gateway) newPageClaimTicket(uid string) (string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	a := g.accounts[uid]
	if a == nil || a.Disabled {
		return "", errors.New("账号不可用")
	}
	now := time.Now()
	g.pruneClaimTicketsLocked(now)
	ticket := nonce(24)
	g.claimTickets[ticket] = claimTicket{UID: uid, ExpiresAt: now.Add(10 * time.Minute)}
	return ticket, nil
}

func (d *replenishBrowserDriver) runClaimPage(ctx context.Context, pageURL string, timeout time.Duration, onPhase func(string)) (obj, error) {
	cdpCtx, cancel := context.WithTimeout(ctx, timeout+10*time.Second)
	defer cancel()
	if _, err := d.cdp.call(cdpCtx, "Page.navigate", map[string]any{"url": pageURL}); err != nil {
		return nil, err
	}
	deadline := time.Now().Add(timeout)
	lastClick := time.Time{}
	prompted := false
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return nil, errors.New("领取任务已取消")
		}
		if cdpCtx.Err() != nil {
			return nil, errors.New("浏览器领取超时，未完成滑块验证")
		}
		stateRaw, err := d.cdp.evaluate(cdpCtx, `(function(){return JSON.stringify(window.__raccoonClaimState||{})})()`)
		if err == nil && stateRaw != "" {
			var st obj
			if decode([]byte(stateRaw), &st) == nil {
				status := str(st["status"])
				if status == "claimed" {
					return obj{"status": "claimed", "message": first(st, "message")}, nil
				}
				if st["done"] == true {
					if status == "" {
						status = "manual_required"
					}
					return obj{"status": status, "message": first(st, "message")}, nil
				}
				if msg := str(st["phase"]); msg != "" {
					onPhase(msg)
				}
			}
		}
		enabledStr, _ := d.cdp.evaluate(cdpCtx, `(function(){var b=document.getElementById('verify');return b&&!b.disabled?'1':'0'})()`)
		if enabledStr == "1" && time.Since(lastClick) > 25*time.Second {
			if !prompted {
				onPhase("请在打开的浏览器窗口中完成滑块验证，验证通过后自动领取积分…")
				prompted = true
			} else {
				onPhase("等待滑块验证完成（可重复拖动滑块）…")
			}
			rectRaw, err := d.cdp.evaluate(cdpCtx, `(function(){var r=document.getElementById('verify').getBoundingClientRect();return JSON.stringify({x:r.x+r.width/2,y:r.y+r.height/2})})()`)
			if err == nil && rectRaw != "" {
				var pos struct{ X, Y float64 }
				if json.Unmarshal([]byte(rectRaw), &pos) == nil {
					_ = d.cdp.clickAt(cdpCtx, pos.X, pos.Y)
					lastClick = time.Now()
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil, errors.New("领取任务已取消")
		case <-time.After(800 * time.Millisecond):
		}
	}
	return nil, errors.New(fmt.Sprintf("浏览器领取超时（%d 秒内未确认领取完成）", int(timeout.Seconds())))
}

func (g *gateway) claimAutoAdmin(ctx context.Context, uid string) (obj, error) {
	uid = strings.TrimSpace(uid)
	g.mu.Lock()
	a := g.accounts[uid]
	g.mu.Unlock()
	if a == nil {
		return nil, errors.New("unknown uid")
	}
	if g.config().Stop {
		return nil, localFailure(503, "outbound_stopped", "所有出站请求已停止")
	}
	ctx, cancel := context.WithTimeout(ctx, 95*time.Second)
	defer cancel()
	res, err := g.browserClaimPage(ctx, a, 75*time.Second, func(string) {})
	if err != nil {
		return nil, err
	}
	if str(res["status"]) == "claimed" {
		_, _ = g.balanceForce(ctx, a, true)
		g.mu.Lock()
		if g.accounts[a.UID] == a {
			d := a.Account
			d.Claim = "claimed"
			_ = g.saveLocked(a, d)
		}
		g.mu.Unlock()
	} else {
		g.mu.Lock()
		if g.accounts[a.UID] == a && a.Claim == "claimed" {
			d := a.Account
			d.Claim = "manual_required"
			_ = g.saveLocked(a, d)
		}
		g.mu.Unlock()
	}
	return res, nil
}

func (g *gateway) alertManualRequired(a *account) {
	c := g.config()
	if c.Webhook == "" {
		return
	}
	now := time.Now()
	g.mu.Lock()
	if c.Dedup > 0 && now.Sub(a.alertAt) <= seconds(c.Dedup) {
		g.mu.Unlock()
		return
	}
	a.alertAt = now
	g.mu.Unlock()
	go g.alert(c, a.UID, "manual_required")
}

const stayUserScript = `// ==UserScript==
// @name         Raccoon human claim helper
// @namespace    https://xiaohuanxiong.com/
// @version      1.0.0
// @description  Opens the official claim page; CAPTCHA remains human-interactive.
// @match        https://xiaohuanxiong.com/work/home*
// @run-at       document-start
// @grant        none
// @noframes
// ==/UserScript==
(function () {
  'use strict';
  if (window.top !== window.self) return;
  var gateway = '__GATEWAY_ORIGIN__';
  var match = /(?:#|&)rc_ticket=([A-Za-z0-9_-]+)/.exec(location.hash || '');
  if (!match) return;
  fetch(gateway + '/claim/bm/' + encodeURIComponent(match[1]), { credentials: 'omit', cache: 'no-store' })
    .then(function (response) { return response.ok ? response.json() : Promise.reject(new Error('ticket rejected')); })
    .then(function (data) {
      if (!data || !data.access_token) throw new Error('missing access token');
      var attrs = '; path=/; domain=.xiaohuanxiong.com; secure; samesite=lax';
      document.cookie = 'xhx_token=' + encodeURIComponent(data.access_token) + attrs;
      document.cookie = 'raccoon_token=' + encodeURIComponent(data.access_token) + attrs;
      history.replaceState(null, '', location.pathname + location.search);
      location.replace('https://xiaohuanxiong.com/work/home');
    })
    .catch(function (error) { console.warn('[raccoon-claim] ticket exchange failed', error); });
}());
`

func (g *gateway) serveStayScript(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	w.Header().Set("Content-Disposition", "attachment; filename=\"raccoon-stay.user.js\"")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write([]byte(strings.ReplaceAll(stayUserScript, "__GATEWAY_ORIGIN__", g.origin)))
}

func (g *gateway) claimBM(w http.ResponseWriter, r *http.Request, ticket string) {
	if r.Header.Get("Origin") != g.origin {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	w.Header().Set("Access-Control-Allow-Origin", g.origin)
	w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	g.mu.Lock()
	g.pruneClaimTicketsLocked(time.Now())
	item, ok := g.claimTickets[ticket]
	if ok {
		delete(g.claimTickets, ticket)
	}
	a := g.accounts[item.UID]
	var access string
	if a != nil {
		access = a.Access
	}
	g.mu.Unlock()
	if !ok || a == nil || access == "" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, obj{"ok": true, "uid": item.UID, "access_token": access})
}
