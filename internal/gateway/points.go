package gateway

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

var beijing = time.FixedZone("UTC+8", 8*3600)

func businessDay(m obj) string {
	ts := int64(number(m["business_date_timestamp"]))
	if ts > 1e11 {
		ts /= 1000
	}
	if ts > 0 {
		return time.Unix(ts, 0).In(beijing).Format(time.DateOnly)
	}
	if day := str(m["business_date"]); len(day) >= 10 {
		return day[:10]
	}
	return ""
}
func billBeijingDate(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 {
		if n > 1e11 {
			n /= 1000
		}
		return time.Unix(n, 0).In(beijing).Format(time.DateOnly)
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.In(beijing).Format(time.DateOnly)
	}
	if len(raw) >= 10 {
		return raw[:10]
	}
	return ""
}
func granted(items []any, today string) bool {
	return grantPoints(items, today) > 0
}
func grantPoints(items []any, today string) float64 {
	for _, raw := range items {
		row := object(raw)
		kind := str(row["biz_type"])
		if kind == "" && str(row["event_name"]) == "每日积分发放" {
			kind = "daily_grant"
		}
		if kind == "daily_grant" && number(row["points"]) > 0 && billBeijingDate(first(row, "created_at", "grant_at")) == today {
			return number(row["points"])
		}
	}
	return 0
}
func (g *gateway) incomeBills(ctx context.Context, a *account) ([]any, *problem) {
	m, p := g.control(ctx, a, g.points+"/bills?paging.limit=100&type=income", nil)
	if p == nil {
		return list(m["items"]), nil
	}
	if p.Status != 403 && p.Status != 404 && p.Status < 500 {
		return nil, p
	}
	items := []any{}
	cursor := ""
	for page := 0; page < 5; page++ {
		q := url.Values{"paging.limit": {"100"}, "type": {"income"}}
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		m, p = g.control(ctx, a, g.points2+"/bills?"+q.Encode(), nil)
		if p != nil {
			return nil, p
		}
		pageItems := list(m["items"])
		items = append(items, pageItems...)
		next := str(m["next_cursor"])
		if next == "" {
			next = str(object(m["paging"])["next_cursor"])
		}
		if next == "" || next == cursor || len(pageItems) == 0 {
			break
		}
		cursor = next
	}
	return items, nil
}
func (g *gateway) grantPosted(ctx context.Context, a *account, today string) (float64, *problem) {
	items, p := g.incomeBills(ctx, a)
	if p != nil {
		return 0, p
	}
	return grantPoints(items, today), nil
}

// Official desktop client (@raccoon/office-desktop) daily point claim contract.
const desktopClientVersion = "1.4.0"

// Official business codes for /api/web/points/v2/daily-claim (module 39459):
//
//	1000201 captchaInvalid      -> keep token, retry captcha
//	1000202 captchaUnavailable  -> captcha service unavailable, retry later
//	1000203 expired             -> clear token, prepare again
//	1000204 alreadyClaimed      -> clear token, refresh setting_info and balance
//	1000205 processing          -> outcome unknown, keep token and confirm again
//	1000206 failed              -> business failure, keep token, retry captcha
//	1000207 expired             -> clear token, prepare again
func dailyClaimErrorAction(code int) (action string, clearToken bool) {
	switch code {
	case 1000201:
		return "retry_captcha", false
	case 1000202:
		return "captcha_unavailable", false
	case 1000203, 1000207:
		return "reprepare", true
	case 1000204:
		return "already_claimed", true
	case 1000205:
		return "confirming", false
	case 1000206:
		return "biz_failed", false
	default:
		return "error", false
	}
}

func desktopPlatform() string {
	switch goos() {
	case "windows":
		return "desktop-windows"
	case "darwin":
		return "desktop-macos"
	default:
		return "desktop-linux"
	}
}

// dailyCall sends a points request with the desktop client headers used by
// @raccoon/office-desktop v1.4.0 (fetchWithAuth/createHeaders). It returns the
// unwrapped data object (or the envelope if data is not an object), the non-zero
// business code if the envelope rejected the call, or a transport/HTTP problem.
func (g *gateway) dailyCall(ctx context.Context, a *account, path string, body obj) (out obj, code int, issue *problem) {
	defer func() { g.penalize(a, issue) }()
	if p := g.token(ctx, a, ""); p != nil {
		return nil, 0, p
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var payload []byte
	if body != nil {
		payload = encode(body)
	}
	prepare := path == g.points2+"/daily-claim/prepare"
	for attempt := 0; ; attempt++ {
		rt, p := g.routeFor(ctx, a)
		if p != nil {
			return nil, 0, p
		}
		resp, p := g.send(ctx, rt, path, "application/json", payload, nil)
		if p != nil {
			return nil, 0, p
		}
		raw, m, p := readJSON(resp, 8<<20)
		v := envelopeCode(raw)
		if v >= 1000201 && v <= 1000207 && resp.StatusCode < 500 && (p == nil || !p.Handled && p.Status != 401 && p.Status != 429 && !restricted(p.Code)) {
			return nil, v, nil
		}
		if p == nil && v != 0 {
			p = classify(resp.StatusCode, obj{"code": v})
		}
		if p == nil {
			if data := object(m["data"]); data != nil {
				m = data
			}
			return m, 0, nil
		}
		if attempt != 0 || p.Handled || recoveryFrom(ctx) != nil || !prepare && resp.StatusCode != http.StatusUnauthorized {
			return nil, 0, p
		}
		switch {
		case p.Status == http.StatusUnauthorized:
			p = g.token(ctx, a, rt.access)
		case p.Code == "200901" && isIAM(rt.access):
			p = g.reconfirmIAM(ctx, rt)
		}
		if p != nil {
			return nil, 0, p
		}
	}
}

func envelopeCode(raw []byte) int {
	var m map[string]any
	if decode(raw, &m) != nil || m == nil {
		return 0
	}
	v := m["code"]
	if v == nil {
		v = m["biz_code"]
	}
	if n := number(v); n != 0 {
		return int(n)
	}
	if s := strings.TrimSpace(str(v)); s != "" && s != "0" && s != "success" {
		if parsed, err := strconv.Atoi(s); err == nil {
			return parsed
		}
	}
	return 0
}

func (g *gateway) prepareDailyRaw(ctx context.Context, a *account) (obj, int, *problem) {
	return g.dailyCall(ctx, a, g.points2+"/daily-claim/prepare", obj{})
}

// claimDailyPoints posts claim_token + captcha_param to /points/v2/daily-claim.
// data["status"] == "claimed" with numeric granted_points and available_points
// confirms a successful grant, matching the official client check.
func (g *gateway) claimDailyPoints(ctx context.Context, a *account, claimToken, captchaParam string) (obj, int, *problem) {
	if strings.TrimSpace(claimToken) == "" || strings.TrimSpace(captchaParam) == "" {
		return nil, 0, localFailure(400, "claim_param_required", "缺少 claim_token 或 captcha_param")
	}
	m, code, p := g.dailyCall(ctx, a, g.points2+"/daily-claim", obj{"claim_token": claimToken, "captcha_param": captchaParam})
	if p != nil || code != 0 {
		return nil, code, p
	}
	if str(m["status"]) == "claimed" && m["granted_points"] != nil && m["available_points"] != nil {
		return m, 0, nil
	}
	// 200 envelope with code 0 but unconfirmed status is treated like processing (1000205).
	return nil, 1000205, nil
}

func (g *gateway) ensureAccountDeviceID(a *account) string {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.accounts[a.UID] != a {
		return deviceUUID()
	}
	if a.DeviceID != "" {
		return a.DeviceID
	}
	d := a.Account
	d.DeviceID = deviceUUID()
	if err := g.saveLocked(a, d); err != nil {
		return d.DeviceID
	}
	return d.DeviceID
}

// dailyStatus observes the daily grant and prepares a claim. Interactive captcha
// verification happens in the browser claim page (/daily-claim?t=...) or through
// the gateway's CDP browser flow; prepare alone never extends the points.
func (g *gateway) dailyStatus(ctx context.Context, a *account) (string, obj, *problem) {
	today := time.Now().In(beijing).Format(time.DateOnly)
	posted, p := g.grantPosted(ctx, a, today)
	if p != nil && p.Status != 404 {
		return "", nil, p
	}
	if posted > 0 {
		return "claimed", obj{"points": posted, "business_date": today}, nil
	}
	info, p := g.control(ctx, a, g.origin+"/api/web/office/v3/setting_info", nil)
	if p != nil && p.Status != 404 {
		return "", nil, p
	}
	claim := object(info["daily_point_claim"])
	if claim["enabled"] == true {
		day := businessDay(claim)
		if day != "" && day != today {
			return "pending", claim, nil
		}
		if day == today && str(claim["status"]) == "claimed" {
			return "claimed", claim, nil
		}
	}
	m, code, p := g.prepareDailyRaw(ctx, a)
	if p != nil {
		return "", nil, p
	}
	if code == 1000204 {
		return "claimed", obj{"business_date": today}, nil
	}
	if code != 0 {
		if state, info := g.deviceDiagnosis(ctx, a); state == "unbound" {
			return state, info, nil
		}
		return "no_pending_claim", obj{"biz_code": code}, nil
	}
	if day := businessDay(m); day != "" && day != today {
		return "pending", m, nil
	}
	if str(m["claim_token"]) == "" {
		if state, info := g.deviceDiagnosis(ctx, a); state == "unbound" {
			return state, info, nil
		}
		return "no_pending_claim", m, nil
	}
	return "manual_required", m, nil
}
