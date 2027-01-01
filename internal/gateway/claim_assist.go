package gateway

import (
	"context"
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
	version := "v1.3.2"
	payload := obj{"client_device_id_source": "unknown", "client_device_id": deviceID, "client_platform": "desktop-windows", "client_version": version, "device_name": "DESKTOP-" + strings.ToUpper(digest("device-name|" + uid)[:7]), "os": "windows", "os_version": "10.0.19045", "application": "desktop", "push_permission": "unknown"}
	headers := http.Header{}
	headers.Set("x-client-name", "@raccoon/office-desktop")
	headers.Set("x-client-channel", "official")
	headers.Set("X-Client-Platform", "desktop-windows")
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
			g.mu.Lock()
			if g.accounts[uid] == a {
				d := a.Account
				d.DeviceID, d.DeviceState = deviceID, "bound"
				if err := g.saveLocked(a, d); err != nil {
					g.mu.Unlock()
					return nil, localFailure(500, "storage", err.Error())
				}
			}
			g.mu.Unlock()
			g.audit(obj{"event": "device_bind", "account": uid, "already_bound": true})
			return obj{"ok": true, "uid": uid, "device_bound": "bound", "message": "该会话已绑定可信设备"}, nil
		}
		return nil, p
	}
	if nested := object(data["data"]); nested != nil {
		data = nested
	}
	boundID := first(data, "device_id", "client_device_id")
	g.mu.Lock()
	if g.accounts[uid] == a {
		d := a.Account
		d.DeviceID, d.DeviceState = deviceID, "bound"
		if err := g.saveLocked(a, d); err != nil {
			g.mu.Unlock()
			return nil, localFailure(500, "storage", err.Error())
		}
	}
	g.mu.Unlock()
	g.audit(obj{"event": "device_bind", "account": uid})
	return obj{"ok": true, "uid": uid, "device_id": boundID, "device_bound": "bound", "message": "可信设备绑定成功"}, nil
}
func (g *gateway) pruneClaimTicketsLocked(now time.Time) {
	for ticket, item := range g.claimTickets {
		if !item.ExpiresAt.After(now) {
			delete(g.claimTickets, ticket)
		}
	}
}
func (g *gateway) issueClaimTicket(uid string) (obj, error) {
	if g.config().Stop {
		return nil, localFailure(503, "outbound_stopped", "所有出站请求已停止")
	}
	uid = strings.TrimSpace(uid)
	g.mu.Lock()
	defer g.mu.Unlock()
	a := g.accounts[uid]
	if a == nil {
		return nil, fmt.Errorf("unknown uid")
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
		return nil, localFailure(429, "claim_ticket_limit", "人工领取票据过多，请稍后重试")
	}
	ticket := nonce(24)
	g.claimTickets[ticket] = claimTicket{UID: uid, ExpiresAt: now.Add(5 * time.Minute)}
	g.audit(obj{"event": "claim_ticket", "account": uid})
	return obj{"ok": true, "ticket": ticket, "expires_in": 300, "claim_url": g.origin + "/work/home#rc_ticket=" + ticket, "script_url": "/claim/stay.user.js"}, nil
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
