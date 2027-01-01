package gateway

import (
	"context"
	"net/http"
	"strconv"
	"time"
)

// Official desktop client component gA (module 70626) claims the 3000-point
// first desktop login reward via POST /api/web/desktop/v1/login/points/grant.
// Unlike /points/v2/daily-claim, this endpoint is frictionless (no captcha) and
// idempotent on the server. Its X-Client-Version carries a "v" prefix ("v1.4.0"),
// and X-Client-Platform is the desktop platform ("desktop-windows" on Windows).
func (g *gateway) desktopLoginBonusCall(ctx context.Context, a *account) (obj, int, *problem) {
	if p := g.token(ctx, a, ""); p != nil {
		return nil, 0, p
	}
	callOnce := func() (obj, int, *problem) {
		rt, p := g.routeFor(ctx, a)
		if p != nil {
			return nil, 0, p
		}
		ctxCall, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		h := http.Header{}
		h.Set("X-Client-Platform", desktopPlatform())
		h.Set("X-Client-Version", "v"+desktopClientVersion)
		// g.send (applyOfficialHeaders) sets X-Raccoon-Language: zh and the
		// official Electron UA; X-Org-Code comes from rt.office.
		resp, p := g.send(ctxCall, rt, g.origin+"/api/web/desktop/v1/login/points/grant", "application/json", []byte("{}"), h)
		if p != nil {
			return nil, 0, p
		}
		raw, m, p := readJSON(resp, 8<<20)
		if p != nil {
			if c := envelopeCode(raw); c != 0 {
				return nil, c, nil
			}
			return nil, 0, p
		}
		if c := envelopeCode(raw); c != 0 {
			return nil, c, nil
		}
		if data := object(m["data"]); data != nil {
			return data, 0, nil
		}
		return m, 0, nil
	}
	data, code, p := callOnce()
	if p != nil && p.Status == 401 && !p.Handled {
		g.mu.Lock()
		failed := a.Access
		g.mu.Unlock()
		if tp := g.token(ctx, a, failed); tp == nil {
			data, code, p = callOnce()
		}
	}
	return data, code, p
}

func (g *gateway) saveAccountLoginBonus(a *account, status string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.accounts[a.UID] == a {
		d := a.Account
		d.LoginBonus = status
		_ = g.saveLocked(a, d)
	}
}

// claimDesktopLoginBonus attempts one frictionless grant and refreshes balance
// when points were newly granted. Returns (granted, status, error).
func (g *gateway) claimDesktopLoginBonus(ctx context.Context, a *account) (bool, string, *problem) {
	if g.config().Stop {
		return false, "", localFailure(503, "outbound_stopped", "所有出站请求已停止")
	}
	a.claimMu.Lock()
	defer a.claimMu.Unlock()
	data, code, p := g.desktopLoginBonusCall(ctx, a)
	if p != nil {
		g.saveAccountLoginBonus(a, "failed")
		return false, "failed", p
	}
	if code != 0 {
		g.saveAccountLoginBonus(a, "failed")
		return false, "failed", fail(502, "bonus_biz_code", "桌面端登录奖励接口返回业务码 "+strconv.Itoa(code))
	}
	granted, _ := data["granted"].(bool)
	if granted {
		g.saveAccountLoginBonus(a, "granted")
		_, _ = g.balanceForce(ctx, a, true)
		g.audit(obj{"event": "desktop_login_bonus", "account": a.UID, "granted": true})
		return true, "granted", nil
	}
	// Server accepted the call with granted=false: already claimed earlier or
	// not eligible. Server-side idempotent.
	g.saveAccountLoginBonus(a, "already")
	return false, "already", nil
}

// grantDesktopLoginBonusAfterLogin runs right after saveLogin persists an
// account. Errors never fail the login itself; users can retry via 补领 button.
func (g *gateway) grantDesktopLoginBonusAfterLogin(ctx context.Context, uid string) {
	if g.config().Stop {
		return
	}
	g.mu.Lock()
	a := g.accounts[uid]
	g.mu.Unlock()
	if a == nil || a.Disabled {
		return
	}
	// Never block login completion behind an in-flight token rotation.
	if !a.refreshMu.TryLock() {
		return
	}
	a.refreshMu.Unlock()
	bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
	defer cancel()
	_, _, _ = g.claimDesktopLoginBonus(bctx, a)
}
