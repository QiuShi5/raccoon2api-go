package gateway

import (
	"context"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"
)

func parseCatalog(data obj) map[string]obj {
	out := map[string]obj{}
	for _, cat := range append(slices.Clone(list(data["categories"])), data) {
		for _, raw := range list(object(cat)["models"]) {
			m := object(raw)
			id := first(m, "model_name", "name", "id")
			if id == "" {
				continue
			}
			x := maps.Clone(m)
			x["id"] = id
			x["object"] = "model"
			x["owned_by"] = "raccoon"
			for _, k := range []string{"context_window", "max_tokens"} {
				if x[k] == nil {
					if v := object(m["params"])[k]; v != nil {
						x[k] = v
					}
				}
			}
			out[strings.ToLower(id)] = x
		}
	}
	return out
}
func (g *gateway) catalog(ctx context.Context, a *account, force bool) (map[string]obj, *problem) {
	started := time.Now()
	a.catalogMu.Lock()
	defer a.catalogMu.Unlock()
	g.mu.Lock()
	if g.cfg.Config.Stop {
		m, at, ttl, key := a.models, a.fetched, g.cfg.Config.TTL, g.cacheKeyLocked(a)
		g.mu.Unlock()
		if !force && len(m) > 0 {
			catalogSource(ctx, a.UID, "memory", at, ttl)
			return m, nil
		}
		if _, admin := ctx.Value(catalogViewKey{}).(obj); admin && !force {
			s := g.snapshot(a.UID, "catalog", key)
			g.mu.Lock()
			valid := g.accounts[a.UID] == a && g.cfg.Config.Stop && g.cacheKeyLocked(a) == key
			g.mu.Unlock()
			if valid && len(s.Models) > 0 {
				catalogSource(ctx, a.UID, "disk", time.Unix(s.At, 0), ttl)
				return s.Models, nil
			}
			catalogSource(ctx, a.UID, "missing", time.Time{}, ttl)
		}
		return nil, localFailure(503, "outbound_stopped", "出站已停止，无可用缓存")
	}
	if p := a.blocked(time.Now().Unix(), false); p != nil {
		g.mu.Unlock()
		return nil, p
	}
	if a.catalogFinished.After(started) && a.catalogErr != nil {
		copy := *a.catalogErr
		copy.Handled = true
		g.mu.Unlock()
		return nil, &copy
	}
	if len(a.models) > 0 && (a.fetched.After(started) || !force && time.Since(a.fetched) < seconds(g.cfg.Config.TTL)) {
		m := a.models
		catalogSource(ctx, a.UID, "memory", a.fetched, g.cfg.Config.TTL)
		g.mu.Unlock()
		return m, nil
	}
	version := a.version
	g.mu.Unlock()
	data, p := g.control(ctx, a, g.llm+"/model_catalog", nil)
	m := parseCatalog(data)
	if p == nil && len(m) == 0 {
		p = fail(503, "catalog_unavailable", "empty model catalog")
	}
	if p != nil {
		g.penalize(a, p)
		g.mu.Lock()
		if a.version == version {
			copy := *p
			a.catalogFinished = time.Now()
			a.catalogErr = &copy
		}
		g.mu.Unlock()
		return nil, p
	}
	g.mu.Lock()
	if a.version != version || g.accounts[a.UID] != a {
		g.mu.Unlock()
		return nil, fail(409, "changed", "account changed")
	}
	a.models = m
	a.fetched = time.Now()
	a.catalogFinished = a.fetched
	a.catalogErr = nil
	s := snapshot{Key: g.cacheKeyLocked(a), At: a.fetched.Unix(), Models: m}
	catalogSource(ctx, a.UID, "upstream", a.fetched, g.cfg.Config.TTL)
	g.mu.Unlock()
	g.saveSnapshot(a.UID, "catalog", s)
	return m, nil
}
func alias(id string, aliases map[string]string) string {
	if id == "" || id == defaultAlias {
		return defaultModel
	}
	if v := aliases[id]; v != "" {
		id = v
	} else {
		best := -1
		match := id
		for k, v := range aliases {
			prefix, wild := strings.CutSuffix(k, "*")
			if wild && len(prefix) > best && strings.HasPrefix(strings.ToLower(id), strings.ToLower(prefix)) {
				match = v
				best = len(prefix)
			}
		}
		id = match
	}
	if id == defaultAlias {
		return defaultModel
	}
	return id
}
func resolve(id string, m map[string]obj) string {
	k := strings.ToLower(id)
	if x := m[k]; x != nil {
		return str(x["id"])
	}
	if k == defaultModel {
		return defaultModel
	}
	if !strings.HasSuffix(k, "-p") {
		k += "-p"
	} else {
		k = strings.TrimSuffix(k, "-p")
	}
	return str(m[k]["id"])
}
func (g *gateway) models(ctx context.Context, force bool) ([]obj, *problem) {
	c := g.config()
	all := map[string]obj{}
	available := false
	var last *problem
	for _, a := range g.all() {
		if _, p := g.route(a); p != nil {
			if p.Status == 429 {
				last = p
			}
			continue
		}
		cat, p := g.catalog(ctx, a, force)
		if p != nil {
			g.penalize(a, p)
			if !force && p.Code == "outbound_stopped" {
				last = p
				continue
			}
			if restricted(p.Code) || p.Status == 429 || p.Status == 403 || p.Local {
				return nil, p
			}
			continue
		}
		available = true
		for k, m := range cat {
			if c.Hidden || m["visible"] != false {
				all[k] = m
			}
		}
	}
	if !available {
		if last != nil {
			return nil, last
		}
		return nil, fail(503, "catalog_unavailable", "no account with a usable catalog")
	}
	if all[defaultModel] == nil && c.Hidden {
		all[defaultModel] = obj{"object": "model", "id": defaultModel, "owned_by": "raccoon", "context_window": 180000, "max_tokens": 80000, "fallback": true}
	}
	for id, target := range c.Aliases {
		if !strings.Contains(id, "*") && resolve(target, all) != "" {
			all[id] = obj{"id": id, "object": "model", "owned_by": "raccoon", "alias_of": target}
		}
	}
	if c.Images {
		for _, id := range images {
			all[id] = obj{"id": id, "object": "model", "owned_by": "raccoon", "is_image": true}
		}
	}
	out := []obj{}
	for _, id := range slices.Sorted(maps.Keys(all)) {
		out = append(out, all[id])
	}
	return out, nil
}

// model returns the OpenAI-compatible representation for one model ID. The
// list endpoint and this endpoint deliberately share the same catalog and
// alias resolution, so clients that probe /models/{id} see the same answer as
// a subsequent chat request.
func (g *gateway) model(ctx context.Context, requested string) (obj, *problem) {
	requested = strings.TrimSpace(requested)
	if requested == "" || strings.Contains(requested, "/") {
		return nil, fail(404, "model_not_found", "model not found")
	}
	all, p := g.models(ctx, false)
	if p != nil {
		return nil, p
	}
	byID := make(map[string]obj, len(all))
	for _, m := range all {
		if id := str(m["id"]); id != "" {
			byID[strings.ToLower(id)] = m
		}
	}
	if m := byID[strings.ToLower(requested)]; m != nil {
		return modelDetails(m, requested, ""), nil
	}
	resolved := alias(requested, g.config().Aliases)
	actual := resolve(resolved, byID)
	if actual == "" {
		return nil, fail(404, "model_not_found", "model not found")
	}
	m := byID[strings.ToLower(actual)]
	if m == nil {
		return nil, fail(404, "model_not_found", "model not found")
	}
	if strings.EqualFold(requested, actual) {
		return modelDetails(m, requested, ""), nil
	}
	return modelDetails(m, requested, str(m["id"])), nil
}

// modelDetails includes the fields expected by both OpenAI-compatible clients
// and Anthropic clients probing GET /v1/models/{id}. Extra fields are harmless
// for OpenAI clients, while type/display_name keep the Anthropic response
// compatible with its model schema.
func modelDetails(m obj, requested, aliasOf string) obj {
	out := maps.Clone(m)
	if requested != "" {
		out["id"] = requested
	}
	out["object"] = "model"
	out["type"] = "model"
	if out["display_name"] == nil || str(out["display_name"]) == "" {
		out["display_name"] = out["id"]
	}
	if aliasOf != "" {
		out["alias_of"] = aliasOf
	}
	return out
}

func (g *gateway) candidates(session string) []*account {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	pref := g.sticky[session]
	var out []*account
	for _, a := range g.accounts {
		if a.Disabled {
			continue
		}
		if _, err := g.clientLocked(a.Slot); err != nil {
			continue
		}
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if pref.until.After(now) && (a.UID == pref.uid || b.UID == pref.uid) {
			return a.UID == pref.uid
		}
		if a.busy != b.busy {
			return a.busy < b.busy
		}
		x, y := a.picks*int64(b.Weight), b.picks*int64(a.Weight)
		if x == y {
			return a.UID < b.UID
		}
		return x < y
	})
	return out
}

// A request holds one global slot through queueing, retries and the entire response.
// Changing the limit does not replace counters or interrupt admitted requests.
func (g *gateway) enterInference() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.inflight >= g.cfg.Config.GlobalConcurrent {
		return false
	}
	g.inflight++
	return true
}

func (g *gateway) leaveInference() {
	g.mu.Lock()
	g.inflight--
	g.mu.Unlock()
}

func (a *account) concurrencyLimit(c Config) int {
	if a.Concurrent > 0 {
		return a.Concurrent
	}
	return c.Concurrent
}

func (g *gateway) acquire(ctx context.Context, x *call) (*account, string, *problem) {
	id, session, image, units := x.model, x.session, x.image, x.count
	cfg := g.config()
	stop := time.Now().Add(seconds(cfg.Busy))
	for {
		busy, unknown, missing := false, false, false
		var last *problem
		for _, a := range g.candidates(session) {
			if a.UID == x.exclude {
				continue
			}
			if ctx.Err() != nil {
				return nil, "", netProblem(ctx.Err())
			}
			g.mu.Lock()
			if g.cfg.Config.Stop {
				g.mu.Unlock()
				return nil, "", localFailure(503, "outbound_stopped", "所有出站请求已停止")
			}
			pre := a.blocked(time.Now().Unix(), false)
			if pre == nil {
				pre = g.quotaLocked(a, time.Now())
			}
			if pre == nil && (a.atCapacity(g.cfg.Config, false) || a.busy >= a.concurrencyLimit(g.cfg.Config)) {
				g.mu.Unlock()
				busy = true
				continue
			}
			g.mu.Unlock()
			if pre != nil {
				if last == nil || pre.Status == 429 {
					last = pre
				}
				continue
			}
			model := id
			if !image {
				m, p := g.catalog(ctx, a, false)
				if p != nil {
					if p.Local && p.Code == "account_busy" {
						busy = true
						continue
					}
					if p.Code != "changed" {
						g.penalize(a, p)
					}
					if restricted(p.Code) || p.Status == 429 || p.Status == 403 || p.Local {
						return nil, "", p
					}
					missing = true
					continue
				}
				model = resolve(id, m)
				if model == "" {
					unknown = true
					continue
				}
			}
			g.mu.Lock()
			if g.accounts[a.UID] != a || a.blocked(time.Now().Unix(), false) != nil || (!image && a.models == nil) {
				g.mu.Unlock()
				continue
			}
			blocked := false
			for _, b := range a.Block {
				if strings.EqualFold(strings.TrimSuffix(b, "-p"), strings.TrimSuffix(model, "-p")) {
					blocked = true
				}
			}
			if blocked {
				last = fail(403, "model_disabled", "model disabled for account")
				g.mu.Unlock()
				continue
			}
			cost := 0.0
			if image {
				cost = g.cfg.Config.ImageCost * float64(units)
			}
			available := number(a.Balance["available_points"]) - a.imagePending
			if (a.Reserve > 0 && a.Balance == nil) || (a.Reserve+cost > 0 && a.Balance != nil && (available < a.Reserve+cost || available <= a.Reserve)) {
				last = fail(402, "credits", "account credit reserve reached")
				g.mu.Unlock()
				continue
			}
			for len(a.calls) > 0 && time.Since(a.calls[0]) >= time.Hour {
				a.calls = a.calls[1:]
			}
			if cfg.Hourly > 0 && len(a.calls)+a.busy >= cfg.Hourly {
				last = rateError("hourly_budget", 1)
				if len(a.calls) > 0 {
					last.Wait = max(1, a.calls[0].Unix()+3600-time.Now().Unix())
				}
				g.mu.Unlock()
				continue
			}
			if a.busy >= a.concurrencyLimit(g.cfg.Config) || a.atCapacity(g.cfg.Config, false) {
				busy = true
				g.mu.Unlock()
				continue
			}
			if cost > 0 && a.Balance != nil {
				x.imageCharge = cost
				a.imagePending += cost
				a.imageReservations++
				a.imageVersion++
			}
			a.busy++
			a.picks++
			if session != "" {
				if len(g.sticky) >= 8192 {
					for k, t := range g.sticky {
						if time.Now().After(t.until) {
							delete(g.sticky, k)
						}
					}
				}
				if len(g.sticky) < 8192 {
					g.sticky[session] = affinity{a.UID, time.Now().Add(2 * time.Hour)}
				}
			}
			g.mu.Unlock()
			return a, model, nil
		}
		if busy {
			if time.Now().After(stop) {
				return nil, "", fail(429, "busy", "all accounts busy")
			}
			select {
			case <-ctx.Done():
				return nil, "", netProblem(ctx.Err())
			case <-time.After(75 * time.Millisecond):
			}
			continue
		}
		if last != nil {
			return nil, "", last
		}
		if missing {
			return nil, "", fail(503, "catalog_unavailable", "model catalog unavailable, inference blocked")
		}
		if unknown {
			return nil, "", fail(400, "model_not_found", "unknown model: "+id)
		}
		return nil, "", fail(503, "no_accounts", "no available account or proxy")
	}
}
func (g *gateway) release(a *account, p *problem) {
	if p != nil {
		g.penalize(a, p)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	a.busy--
	if p == nil {
		a.calls = append(a.calls, time.Now())
		if a.Hold == "" && !a.storageError && a.Until <= time.Now().Unix() && a.Failures != 0 {
			d := a.Account
			d.Failures = 0
			d.Reason = ""
			d.Until = 0
			_ = g.saveLocked(a, d)
		}
	}
}
