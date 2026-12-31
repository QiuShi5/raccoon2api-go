package gateway

import (
	"context"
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
	for _, raw := range items {
		row := object(raw)
		if row["biz_type"] == "daily_grant" && number(row["points"]) > 0 && billBeijingDate(first(row, "created_at", "grant_at")) == today {
			return true
		}
	}
	return false
}
func (g *gateway) grantPosted(ctx context.Context, a *account, today string) (bool, *problem) {
	m, p := g.control(ctx, a, g.points+"/bills?paging.limit=100&type=income", nil)
	if p == nil {
		return granted(list(m["items"]), today), nil
	}
	if p.Status != 404 {
		return false, p
	}
	cursor := ""
	for page := 0; page < 5; page++ {
		q := url.Values{"type": {"income"}, "limit": {"100"}}
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		m, p = g.control(ctx, a, g.points2+"/bills?"+q.Encode(), nil)
		if p != nil {
			return false, p
		}
		if granted(list(m["items"]), today) {
			return true, nil
		}
		next := str(m["next_cursor"])
		if next == "" {
			next = str(object(m["paging"])["next_cursor"])
		}
		if next == "" || next == cursor || len(list(m["items"])) == 0 {
			break
		}
		cursor = next
	}
	return false, nil
}

// Only observe grants and prepare status. Interactive verification stays on the provider's site.
func (g *gateway) dailyStatus(ctx context.Context, a *account) (string, obj, *problem) {
	today := time.Now().In(beijing).Format(time.DateOnly)
	posted, p := g.grantPosted(ctx, a, today)
	if p != nil && p.Status != 404 {
		return "", nil, p
	}
	if posted {
		return "claimed", nil, nil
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
		if day == today {
			switch claim["status"] {
			case "claimed":
				return "claimed", claim, nil
			case "claimable":
				return "manual_required", claim, nil
			}
		}
	}
	m, p := g.control(ctx, a, g.points2+"/daily-claim/prepare", obj{})
	if p != nil {
		return "", nil, p
	}
	if day := businessDay(m); day != "" && day != today {
		return "pending", m, nil
	}
	if str(m["claim_token"]) == "" {
		return "no_pending_claim", m, nil
	}
	select {
	case <-ctx.Done():
		return "", nil, netProblem(ctx.Err())
	case <-time.After(5 * time.Second):
	}
	posted, p = g.grantPosted(ctx, a, today)
	if p != nil && p.Status != 404 {
		return "", nil, p
	}
	if posted {
		return "claimed", m, nil
	}
	return "manual_required", m, nil
}
