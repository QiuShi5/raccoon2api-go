package gateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type claimTicket struct {
	UID       string
	Kind      string
	Version   uint64
	owner     *account
	ExpiresAt time.Time
}

type claimRun struct {
	account   *account
	done      chan struct{}
	ticket    string
	automatic bool
	result    obj
	issue     *problem
}

func (g *gateway) activeClaimRun(uid string) *claimRun {
	value, _ := g.feihuState().claimRuns.Load(uid)
	run, _ := value.(*claimRun)
	return run
}

func (g *gateway) beginClaimRun(ctx context.Context, a *account) (*claimRun, *problem) {
	runs := &g.feihuState().claimRuns
	run := &claimRun{account: a, done: make(chan struct{}), automatic: ctx.Value(backgroundKey{}) == true}
	for {
		if ctx.Err() != nil {
			return nil, netProblem(ctx.Err())
		}
		a.claimMu.Lock()
		previous, loaded := runs.LoadOrStore(a.UID, run)
		a.claimMu.Unlock()
		if !loaded {
			return run, nil
		}
		select {
		case <-ctx.Done():
			return nil, netProblem(ctx.Err())
		case <-previous.(*claimRun).done:
		}
	}
}

func (g *gateway) endClaimRun(a *account, run *claimRun) {
	a.claimMu.Lock()
	defer a.claimMu.Unlock()
	g.feihuState().claimRuns.Delete(a.UID)
	close(run.done)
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
	ctx = context.WithValue(ctx, creditCheckKey{}, true)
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

func (g *gateway) revokeClaimTicketsLocked(uid string) {
	for ticket, item := range g.claimTickets {
		if item.UID == uid {
			delete(g.claimTickets, ticket)
		}
	}
}

func (g *gateway) pruneClaimTicketsLocked(now time.Time) {
	for ticket, item := range g.claimTickets {
		acct := g.accounts[item.UID]
		if !item.ExpiresAt.After(now) || acct == nil || acct != item.owner || acct.Disabled || acct.Access == "" || acct.version != item.Version {
			delete(g.claimTickets, ticket)
		}
	}
}

func (g *gateway) mintClaimTicketLocked(acct *account, kind string, now time.Time) string {
	ticket := nonce(24)
	g.claimTickets[ticket] = claimTicket{UID: acct.UID, Kind: kind, Version: acct.version, owner: acct, ExpiresAt: now.Add(10 * time.Minute)}
	return ticket
}

// claimTicketLinks returns both the gateway-hosted captcha claim page (works in
// any browser with no extension or xiaohuanxiong.com cookies needed) and the
// official-page + Stay script fallback link.
func (g *gateway) claimTicketLinks(uid string) (obj, error) {
	g.mu.Lock()
	if g.cfg.Config.Stop {
		g.mu.Unlock()
		return nil, localFailure(503, "outbound_stopped", "所有出站请求已停止")
	}
	a := g.accounts[strings.TrimSpace(uid)]
	if a == nil {
		g.mu.Unlock()
		return nil, errors.New("unknown uid")
	}
	if a.Disabled {
		g.mu.Unlock()
		return nil, localFailure(503, "disabled", "账号已停用")
	}
	if strings.TrimSpace(a.Access) == "" {
		g.mu.Unlock()
		return nil, localFailure(401, "auth", "账号缺少 access token")
	}
	now := time.Now()
	g.pruneClaimTicketsLocked(now)
	if len(g.claimTickets)+2 > 64 {
		g.mu.Unlock()
		return nil, localFailure(429, "claim_ticket_limit", "领取会话过多，请稍后重试")
	}
	pageTicket := g.mintClaimTicketLocked(a, "page", now)
	webTicket := g.mintClaimTicketLocked(a, "bm", now)
	g.mu.Unlock()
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
	if !ok || item.Kind != "page" {
		return nil, false
	}
	return item.owner, true
}

func (g *gateway) claimPageTicketValid(ticket string) bool {
	_, ok := g.claimAccountForTicket(ticket)
	return ok
}

func (g *gateway) deleteClaimTicket(ticket string) {
	g.mu.Lock()
	delete(g.claimTickets, ticket)
	g.mu.Unlock()
}

// --- Interactive page endpoints (ticket-authenticated, strict Origin) ---

// claimTicketOriginOK enforces strict same-origin POSTs for the public claim page.
func (g *gateway) claimTicketOriginOK(r *http.Request) (string, bool) {
	origin := r.Header.Get("Origin")
	if len(r.Header.Values("Origin")) != 1 || origin != requestOriginOf(r) || !g.validGatewayOrigin(origin) {
		return "", false
	}
	return origin, true
}

func (g *gateway) lockClaimPage(r *http.Request, ticket string) (*account, *problem) {
	if _, ok := g.claimTicketOriginOK(r); !ok {
		return nil, fail(403, "csrf", "Origin 校验失败")
	}
	a, ok := g.claimAccountForTicket(ticket)
	if ok {
		a.claimMu.Lock()
		if current, valid := g.claimAccountForTicket(ticket); valid && current == a {
			if run := g.activeClaimRun(a.UID); run != nil && (run.account != a || run.ticket != ticket) {
				a.claimMu.Unlock()
				return nil, localFailure(409, "claim_busy", "该账号正在领取积分")
			}
			return a, nil
		}
		a.claimMu.Unlock()
	}
	return nil, fail(404, "claim_ticket_expired", "领取会话已过期或无效，请从管理面板重新打开")
}

func (g *gateway) claimPageStart(r *http.Request, ticket string) (obj, *problem) {
	a, p := g.lockClaimPage(r, ticket)
	if p != nil {
		return nil, p
	}
	defer a.claimMu.Unlock()
	ctx, cancel := context.WithTimeout(r.Context(), 40*time.Second)
	defer cancel()
	ctx = context.WithValue(ctx, creditCheckKey{}, true)
	status, m, p := g.dailyStatus(ctx, a)
	if p != nil {
		return nil, p
	}
	out := obj{"ok": true, "status": status, "uid": a.UID, "business_date": m["business_date"], "points": m["points"]}
	switch status {
	case "claimed", "pending", "unbound", "no_pending_claim":
		g.deleteClaimTicket(ticket)
		if status == "claimed" && g.activeClaimRun(a.UID) != nil {
			g.finishClaimSuccess(ctx, a, number(first(m, "granted_points", "points")))
		}
	case "manual_required":
		if token := str(m["claim_token"]); token != "" {
			out["claim_token"] = token
			out["grant_points"] = number(m["points"])
		}
	}
	return out, nil
}

func (g *gateway) claimPageSubmit(r *http.Request, ticket string, m obj) (obj, *problem) {
	a, p := g.lockClaimPage(r, ticket)
	if p != nil {
		return nil, p
	}
	defer a.claimMu.Unlock()
	token := strings.TrimSpace(str(m["claim_token"]))
	param := strings.TrimSpace(str(m["captcha_param"]))
	if len(token) > 4096 || len(param) > 65536 || token == "" || param == "" {
		return nil, fail(400, "claim_param_required", "缺少有效的 claim_token 或 captcha_param")
	}
	ctx, cancel := context.WithTimeout(r.Context(), 40*time.Second)
	defer cancel()
	ctx = context.WithValue(ctx, creditCheckKey{}, true)
	out := g.executeClaimAttempt(ctx, a, token, param)
	if out["status"] == "claimed" {
		g.deleteClaimTicket(ticket)
	}
	return out, nil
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
		g.finishClaimSuccess(ctx, a, number(data["granted_points"]))
		return obj{"ok": true, "status": "claimed", "captchaResult": true, "bizResult": true, "granted_points": data["granted_points"], "available_points": data["available_points"], "data": data}
	}
	action, clearToken := dailyClaimErrorAction(code)
	out := obj{"ok": false, "code": code, "action": action, "kind": action, "clear_token": clearToken, "keep_token": !clearToken, "captchaResult": false, "bizResult": false}
	switch action {
	case "already_claimed":
		g.finishClaimSuccess(ctx, a, 0)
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
			g.finishClaimSuccess(ctx, a, 0)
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

func (g *gateway) finishClaimSuccess(ctx context.Context, a *account, grantedPoints float64) {
	now := time.Now()
	g.saveClaimStatus(a, "claimed")
	automatic := ctx.Value(backgroundKey{}) == true
	run := g.activeClaimRun(a.UID)
	if run != nil {
		automatic = run.automatic
	}
	g.recordCheckin(now, checkinAccountSummary{UID: a.UID, Status: "claimed", Points: grantedPoints, Attempts: 1}, automatic)
	balance, issue := g.balanceForce(ctx, a, true)
	_, _ = g.control(ctx, a, g.origin+"/api/web/office/v3/setting_info", nil)
	if run != nil {
		run.result = obj{"status": "claimed", "points": grantedPoints, "balance": balance, "business_date": now.In(beijing).Format(time.DateOnly), "claim_url": g.origin + "/work/home"}
		run.issue = issue
	}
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
	a.claimMu.Lock()
	ticket, err := g.newPageClaimTicket(a.UID)
	if run := g.activeClaimRun(a.UID); run != nil {
		run.ticket = ticket
	}
	a.claimMu.Unlock()
	if err != nil {
		return nil, err
	}
	defer g.deleteClaimTicket(ticket)
	pageURL := g.localOrigin() + "/daily-claim?t=" + ticket + "&mode=cdp"

	g.mu.Lock()
	slot := a.Slot
	g.mu.Unlock()
	var proxyURL string
	if slot != "" {
		g.mu.Lock()
		for _, s := range g.cfg.Slots {
			if s.ID == slot && s.Enabled {
				if u, uerr := parseExpandedProxyURL(s.URL, a.UID); uerr == nil {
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
	if a == nil || a.Disabled || strings.TrimSpace(a.Access) == "" {
		return "", errors.New("账号不可用")
	}
	now := time.Now()
	g.pruneClaimTicketsLocked(now)
	if len(g.claimTickets) >= 64 {
		return "", localFailure(429, "claim_ticket_limit", "领取会话过多，请稍后重试")
	}
	return g.mintClaimTicketLocked(a, "page", now), nil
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
				if status == "claimed" || st["done"] == true {
					msg := first(st, "message", "phase")
					if status == "error" {
						if msg == "" {
							msg = "浏览器领取失败"
						}
						return nil, errors.New(msg)
					}
					if status == "" {
						status = "manual_required"
					}
					return obj{"status": status, "message": msg, "granted_points": number(first(st, "granted_points", "points"))}, nil
				}
				if msg := str(st["phase"]); msg != "" {
					onPhase(msg)
				}
			}
		}
		if time.Since(lastClick) > 25*time.Second && d.clickVerify(cdpCtx, "/daily-claim") {
			lastClick = time.Now()
			if !prompted {
				onPhase("请在打开的浏览器窗口中完成滑块验证，验证通过后自动领取积分…")
				prompted = true
			} else {
				onPhase("等待滑块验证完成（可重复拖动滑块）…")
			}
		}
		select {
		case <-ctx.Done():
			return nil, errors.New("领取任务已取消")
		case <-time.After(800 * time.Millisecond):
		}
	}
	return nil, fmt.Errorf("浏览器领取超时（%d 秒内未确认领取完成）", int(timeout.Seconds()))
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
	ctx = context.WithValue(ctx, creditCheckKey{}, true)
	run, issue := g.beginClaimRun(ctx, a)
	if issue != nil {
		return nil, issue
	}
	defer g.endClaimRun(a, run)
	res, err := g.browserClaimPage(ctx, a, 75*time.Second, func(string) {})
	a.claimMu.Lock()
	defer a.claimMu.Unlock()
	if run.result != nil {
		return obj{"status": "claimed", "granted_points": run.result["points"], "message": res["message"]}, nil
	}
	if err != nil {
		return nil, err
	}
	if str(res["status"]) == "claimed" {
		g.finishClaimSuccess(ctx, a, number(first(res, "granted_points", "points")))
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
  var gateway = __GATEWAY_ORIGIN__;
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
	g.serveStayScriptForOrigin(w, g.gatewayPublicOrigin())
}

func (g *gateway) gatewayPublicOrigin() string {
	if callback, err := url.Parse(g.config().Callback); err == nil && callback.Hostname() != "" && callback.User == nil && (callback.Scheme == "http" || callback.Scheme == "https") {
		origin := callback.Scheme + "://" + callback.Host
		if g.validGatewayOrigin(origin) {
			return origin
		}
	}
	return g.localOrigin()
}

func (g *gateway) validGatewayOrigin(gatewayOrigin string) bool {
	origin, err := url.Parse(gatewayOrigin)
	if err != nil || origin.Hostname() == "" || origin.User != nil || (origin.Scheme != "http" && origin.Scheme != "https") ||
		gatewayOrigin != origin.Scheme+"://"+origin.Host || strings.HasSuffix(origin.Host, ":") || strings.EqualFold(gatewayOrigin, g.origin) ||
		strings.EqualFold(strings.TrimSuffix(origin.Hostname(), "."), "xiaohuanxiong.com") {
		return false
	}
	if port := origin.Port(); port != "" {
		number, err := strconv.ParseUint(port, 10, 16)
		return err == nil && number > 0
	}
	return true
}

func (g *gateway) serveStayScriptForOrigin(w http.ResponseWriter, gatewayOrigin string) {
	if !g.validGatewayOrigin(gatewayOrigin) {
		http.Error(w, "invalid gateway origin", http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	w.Header().Set("Content-Disposition", "attachment; filename=\"raccoon-stay.user.js\"")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write([]byte(strings.ReplaceAll(stayUserScript, "__GATEWAY_ORIGIN__", string(encode(gatewayOrigin)))))
}

func (g *gateway) claimBM(w http.ResponseWriter, r *http.Request, ticket string) {
	if len(r.Header.Values("Origin")) != 1 || r.Header.Get("Origin") != g.origin {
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
	if !ok || item.Kind != "bm" {
		g.mu.Unlock()
		http.NotFound(w, r)
		return
	}
	delete(g.claimTickets, ticket)
	access := item.owner.Access
	g.mu.Unlock()
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, obj{"ok": true, "uid": item.UID, "access_token": access})
}
