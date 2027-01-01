package gateway

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"time"
)

// Snapshots are for display only. Neither authorization nor image settlement
// consults a disk snapshot. A different route or credential invalidates it.
type snapshot struct {
	Key    string         `json:"key"`
	At     int64          `json:"fetched_at"`
	Models map[string]obj `json:"models,omitempty"`
	Bills  obj            `json:"bills,omitempty"`
}
type catalogViewKey struct{}

func (g *gateway) cacheKeyLocked(a *account) string {
	proxy := ""
	for _, v := range g.cfg.Slots {
		if v.ID == a.Slot {
			proxy = v.URL
			break
		}
	}
	return digest(string(encode([]string{a.UID, a.Access, a.Office, a.UA, a.Slot, proxy, g.llm, g.points})))
}
func (g *gateway) cachePath(uid, kind string) string {
	return filepath.Join(g.dir, "cache", digest(uid)+"."+kind+".json")
}
func (g *gateway) saveSnapshot(uid, kind string, s snapshot) {
	path := g.cachePath(uid, kind)
	if os.MkdirAll(filepath.Dir(path), 0700) != nil || atomicSave(path, s) != nil {
		log.Printf("cannot save %s cache for %s", kind, uid)
	}
}
func (g *gateway) snapshot(uid, kind, key string) snapshot {
	var s snapshot
	b, err := os.ReadFile(g.cachePath(uid, kind))
	if err != nil || decode(b, &s) != nil || key != s.Key || s.At <= 0 || s.At > time.Now().Unix() {
		return snapshot{}
	}
	return s
}
func catalogSource(ctx context.Context, uid, source string, at time.Time, ttl int, reason ...string) {
	if view, ok := ctx.Value(catalogViewKey{}).(obj); ok {
		row := obj{"source": source, "stale": at.IsZero() || time.Since(at) > seconds(ttl)}
		if !at.IsZero() {
			row["fetched_at"] = at.Unix()
		}
		if len(reason) > 0 && reason[0] != "" {
			row["reason"] = reason[0]
		}
		view[uid] = row
	}
}
func billSummary(data obj) obj {
	var income, expense float64
	items := list(data["items"])
	for _, raw := range items {
		item := object(raw)
		n := number(item["points"])
		if n < 0 {
			expense -= n
		} else if item["type"] == "expense" || item["type"] == "expend" || item["type"] == "outcome" {
			expense += n
		} else {
			income += n
		}
	}
	return obj{"count": len(items), "income": income, "expense": expense, "net": income - expense}
}

func (g *gateway) recentBills(ctx context.Context, a *account, row obj) *problem {
	a.billMu.Lock()
	defer a.billMu.Unlock()
	g.mu.Lock()
	key := g.cacheKeyLocked(a)
	version := a.version
	g.mu.Unlock()
	s := g.snapshot(a.UID, "bills", key)
	cached := true
	var p *problem
	if s.Bills == nil || time.Since(time.Unix(s.At, 0)) >= 10*time.Minute {
		var b obj
		b, p = g.control(ctx, a, g.points+"/bills?paging.limit=30&type=all&paging.offset=0", nil)
		if p == nil && list(b["items"]) == nil {
			p = fail(502, "invalid_bills", "invalid bill list")
		}
		g.mu.Lock()
		valid := g.accounts[a.UID] == a && a.version == version && g.cacheKeyLocked(a) == key
		g.mu.Unlock()
		if !valid {
			return localFailure(409, "changed", "账号已变更")
		}
		if p == nil {
			s = snapshot{Key: key, At: time.Now().Unix(), Bills: b}
			g.saveSnapshot(a.UID, "bills", s)
			cached = false
		}
	}
	if s.Bills != nil {
		g.mu.Lock()
		valid := g.accounts[a.UID] == a && a.version == version && g.cacheKeyLocked(a) == key
		g.mu.Unlock()
		if !valid {
			return localFailure(409, "changed", "账号已变更")
		}
		row["bills"] = s.Bills
		row["bills_summary"] = billSummary(s.Bills)
		row["bills_cached"], row["bills_stale"], row["bills_at"] = cached, p != nil, s.At
		g.mu.Lock()
		row["wallet"] = walletSummary(a.Balance)
		g.mu.Unlock()
		row["earliest_expiry"] = earliestDailyExpiry(list(s.Bills["items"]))
		if expiry := object(row["earliest_expiry"]); expiry != nil {
			g.mu.Lock()
			if g.accounts[a.UID] == a && a.Balance != nil {
				a.Balance["earliest_expiry"] = expiry
			}
			g.mu.Unlock()
		}
	}
	if p != nil {
		row["bills_error"] = p.Code
		if p.Status == 404 || s.Bills != nil && p.Status >= 500 && !p.Local {
			return nil
		}
	}
	return p
}
