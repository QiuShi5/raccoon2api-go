package gateway

import (
	"cmp"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"
)

func modelKey(model string) string {
	return strings.TrimSuffix(strings.ToLower(strings.TrimSpace(model)), "-p")
}

func (a *account) modelCoolingLocked(model string, now time.Time) bool {
	return a.modelCooldowns[modelKey(model)] > now.Unix()
}

func (a *account) coolModelLocked(key string, now time.Time, wait int64) {
	if a.modelCooldowns == nil {
		a.modelCooldowns = make(map[string]int64)
	}
	for id, until := range a.modelCooldowns {
		if until <= now.Unix() {
			delete(a.modelCooldowns, id)
		}
	}
	start := now.Add(time.Second - time.Nanosecond).Unix()
	a.modelCooldowns[key] = max(a.modelCooldowns[key], start+min(wait, 253402300799-start))
	a.lastModelLimit = now
}

func (a *account) recent429Count(now time.Time) int {
	cutoff := now.Add(-10 * time.Minute)
	for len(a.recent429) > 0 && a.recent429[0].Before(cutoff) {
		a.recent429 = a.recent429[1:]
	}
	return len(a.recent429)
}

func (a *account) rateLimitModelLocked(cfg Config, key string, now time.Time, p *problem) {
	a.recent429Count(now)
	a.recent429 = append(a.recent429, now)
	a.rateErrCount++
	if p.Wait <= 0 {
		if a.rateErrCount > 1 {
			wait := int64(cfg.Soft) << min(a.rateErrCount-1, 30)
			p.Wait = max(1, min(int64(cfg.SoftMax), wait))
		} else if cooldown := cfg.ModelLimits[key].CooldownSeconds; cooldown > 0 {
			p.Wait = int64(cooldown)
		} else if cooldown := cfg.ModelLimits[modelKey(p.clientModel)].CooldownSeconds; cooldown > 0 {
			p.Wait = int64(cooldown)
		} else {
			jitter := cfg.Soft * 15 / 100
			p.Wait = int64(max(1, cfg.Soft-jitter+rand.IntN(2*jitter+1)))
		}
	}
	a.coolModelLocked(key, now, p.Wait)
}

type modelUsage struct {
	inflight int
	starts   []time.Time
}

func (g *gateway) reserveModelLocked(x *call, model string, now time.Time) *problem {
	limits := g.cfg.Config.ModelLimits
	if g.modelUsage == nil {
		g.modelUsage = make(map[string]*modelUsage)
	}
	keys := []string{modelKey(model)}
	if alias := modelKey(x.clientModel); alias != "" && alias != keys[0] {
		keys = append(keys, alias)
	}
	for _, key := range keys {
		limit := limits[key]
		usage := g.modelUsage[key]
		if usage == nil {
			continue
		}
		for len(usage.starts) > 0 && now.Sub(usage.starts[0]) >= time.Minute {
			usage.starts = usage.starts[1:]
		}
		if limit.RPM > 0 && len(usage.starts) >= limit.RPM {
			oldest := usage.starts[len(usage.starts)-limit.RPM]
			return rateError("model_rpm", int64(math.Ceil((time.Minute - now.Sub(oldest)).Seconds())))
		}
		if limit.MaxConcurrent > 0 && usage.inflight >= limit.MaxConcurrent {
			return rateError("model_busy", 1)
		}
	}
	for _, key := range keys {
		usage := g.modelUsage[key]
		if usage == nil {
			usage = &modelUsage{}
			g.modelUsage[key] = usage
		}
		usage.inflight++
		if limits[key].RPM > 0 {
			usage.starts = append(usage.starts, now)
		}
	}
	x.modelSlots, x.modelStart, x.modelSubmitted = keys, now, false
	return nil
}

func (g *gateway) releaseModelLocked(x *call, unused bool) {
	for _, key := range x.modelSlots {
		usage := g.modelUsage[key]
		usage.inflight--
		if unused {
			if index := slices.Index(usage.starts, x.modelStart); index >= 0 {
				usage.starts = slices.Delete(usage.starts, index, index+1)
			}
		}
		if usage.inflight == 0 && g.cfg.Config.ModelLimits[key].RPM == 0 {
			delete(g.modelUsage, key)
		}
	}
	x.modelSlots = nil
}

type candidateScore struct {
	account                 *account
	sticky, known, depleted bool
	load, credit, pickRate  float64
	recent                  int
}

func (g *gateway) scoreCandidatesLocked(session, model string, excluded []string, pickedOnly bool) ([]candidateScore, *problem) {
	now, cfg := time.Now(), g.cfg.Config
	pref := g.sticky[session]
	var last *problem
	var total float64
	known := 0
	var scores []candidateScore
	if !pickedOnly {
		scores = make([]candidateScore, 0, len(g.accounts))
	}
	for _, account := range g.accounts {
		if account.Disabled || pickedOnly && account.picks <= 0 || slices.Contains(excluded, account.UID) {
			continue
		}
		if !g.slotAvailableLocked(account.Slot) {
			continue
		}
		if issue := account.blocked(now.Unix(), false); issue != nil {
			if last == nil || issue.Status == 429 && (last.Status != 429 || issue.Wait < last.Wait) {
				last = issue
			}
			continue
		}
		if account.modelCoolingLocked(model, now) {
			wait := account.modelCooldowns[modelKey(model)] - now.Unix()
			if last == nil || last.Status != 429 || wait < last.Wait {
				last = rateError("model_cooldown", wait)
			}
			continue
		}
		limit := account.concurrencyLimit(cfg)
		credit, err := strconv.ParseFloat(str(account.Balance["available_points"]), 64)
		hasCredit := err == nil && !math.IsNaN(credit) && !math.IsInf(credit, 0)
		if hasCredit {
			total += max(0, credit)
			known++
		}
		scores = append(scores, candidateScore{
			account: account, load: float64(account.busy) / float64(limit),
			sticky: session != "" && pref.uid == account.UID && pref.until.After(now) && account.busy < limit && !account.atCapacity(cfg, false),
			credit: credit, known: hasCredit, depleted: hasCredit && credit <= 0,
			recent: account.recent429Count(now),
		})
	}
	average := total / float64(max(known, 1))
	for index := range scores {
		score := &scores[index]
		weight := float64(max(1, score.account.Weight))
		if score.known && average > 0 {
			weight *= max(0.5, min(2.0, score.credit/average))
		}
		score.pickRate = float64(score.account.picks) / weight
	}
	return scores, last
}

func (g *gateway) initialPicksLocked(weight int) int64 {
	scores, _ := g.scoreCandidatesLocked("", "", nil, true)
	if len(scores) == 0 {
		return 0
	}
	minimum := scores[0].pickRate
	for _, score := range scores[1:] {
		minimum = min(minimum, score.pickRate)
	}
	return int64(math.Round(minimum * float64(max(1, weight))))
}

func (g *gateway) candidatesLocked(session, model string, excluded []string) ([]*account, *problem) {
	scores, last := g.scoreCandidatesLocked(session, model, excluded, false)
	slices.SortFunc(scores, func(left, right candidateScore) int {
		if left.sticky != right.sticky {
			if left.sticky {
				return -1
			}
			return 1
		}
		if left.load != right.load {
			return cmp.Compare(left.load, right.load)
		}
		if left.depleted != right.depleted {
			if left.depleted {
				return 1
			}
			return -1
		}
		return cmp.Or(cmp.Compare(left.recent, right.recent), cmp.Compare(left.pickRate, right.pickRate),
			left.account.lastUsed.Compare(right.account.lastUsed), strings.Compare(left.account.UID, right.account.UID))
	})
	out := make([]*account, len(scores))
	for index, score := range scores {
		out[index] = score.account
	}
	return out, last
}
