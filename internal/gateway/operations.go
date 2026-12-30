package gateway

import (
	"bufio"
	"context"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

func (g *gateway) callback(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	code := q.Get("code")
	if code == "" {
		code = q.Get("authorization_code")
	}
	_, e := g.authorization(r.Context(), "accounts/oauth/callback", obj{"session_id": q.Get("state"), "code": code})
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if e != nil {
		http.Error(w, "授权失败或链接已过期", 400)
		return
	}
	_, _ = io.WriteString(w, "授权成功，可以关闭此页面。")
}
func (g *gateway) checkin(ctx context.Context, a *account) (obj, *problem) {
	a.claimMu.Lock()
	defer a.claimMu.Unlock()
	status, m, p := g.dailyStatus(ctx, a)
	if p != nil {
		return nil, p
	}
	g.mu.Lock()
	g.markCheckinDoneIfClaimedLocked(a.UID, status)
	g.mu.Unlock()
	balance, p := g.balance(ctx, a)
	if p != nil {
		return obj{"status": status}, p
	}
	g.mu.Lock()
	if g.accounts[a.UID] == a {
		d := a.Account
		d.Claim = status
		if err := g.saveLocked(a, d); err != nil {
			log.Print(err)
		}
	}
	g.mu.Unlock()
	return obj{"status": status, "points": m["points"], "business_date": m["business_date"], "balance": balance, "claim_url": g.origin + "/work/home"}, nil
}

func (g *gateway) markCheckinDoneIfClaimedLocked(uid, status string) {
	if status == "claimed" {
		g.markCheckinDoneLocked(uid, time.Now())
	}
}

// One bounded worker prevents sweeps from overlapping each other or accumulating
// a goroutine per account. Recheck all switches after the job leaves the queue.
type maintenance struct {
	account *account
	name    string
}

type checkinRecord struct {
	day   string
	tries int
	last  time.Time
	done  bool
}

func checkinPolicy() (gap time.Duration, maxTries int) {
	gap = time.Duration(envInt("RACCOON_CHECKIN_RETRY_MINUTES", 30)) * time.Minute
	maxTries = min(max(envInt("RACCOON_CHECKIN_MAX_ATTEMPTS", 5), 1), 20)
	return gap, maxTries
}

// Caller holds g.mu. Per-account daily idempotence for automatic check-ins.
func (g *gateway) checkinDueLocked(uid string, now time.Time) bool {
	gap, maxTries := checkinPolicy()
	day := now.In(beijing).Format(time.DateOnly)
	st, ok := g.checkinTrack[uid]
	if !ok || st.day != day {
		return true
	}
	if st.done || st.tries >= maxTries {
		return false
	}
	return st.last.IsZero() || now.Sub(st.last) >= gap
}

func (g *gateway) recordAutoCheckin(uid string, at time.Time, status string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.checkinTrack == nil {
		g.checkinTrack = map[string]checkinRecord{}
	}
	day := at.In(beijing).Format(time.DateOnly)
	st := g.checkinTrack[uid]
	if st.day != day {
		st = checkinRecord{day: day}
	}
	st.tries++
	st.last = at
	if status == "claimed" {
		st.done = true
	}
	g.checkinTrack[uid] = st
}

func (g *gateway) markCheckinDoneLocked(uid string, at time.Time) {
	if g.checkinTrack == nil {
		g.checkinTrack = map[string]checkinRecord{}
	}
	day := at.In(beijing).Format(time.DateOnly)
	st := g.checkinTrack[uid]
	if st.day != day {
		st = checkinRecord{day: day}
	}
	st.done = true
	if st.last.IsZero() {
		st.last = at
	}
	g.checkinTrack[uid] = st
}

func (g *gateway) maintain(ctx context.Context, job maintenance) {
	a := job.account
	if job.name == "checkin" {
		g.mu.Lock()
		c := g.cfg.Config
		due := c.Enabled && !c.Stop && c.AutoClaim && g.accounts[a.UID] == a && g.checkinDueLocked(a.UID, time.Now())
		g.mu.Unlock()
		if !due || ctx.Err() != nil {
			return
		}
		// Stagger accounts to avoid synchronized claim bursts; cancellable on shutdown.
		delay := time.Duration(3000+rand.IntN(5001)) * time.Millisecond
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
	}
	g.mu.Lock()
	c := g.cfg.Config
	blocked := !c.Enabled || c.Stop || g.accounts[a.UID] != a || a.TasksOff || a.busy > 0 || a.active > 0 || a.blocked(time.Now().Unix(), false) != nil
	if job.name == "checkin" && !g.checkinDueLocked(a.UID, time.Now()) {
		blocked = true
	}
	g.mu.Unlock()
	if blocked || ctx.Err() != nil {
		return
	}
	ctx = context.WithValue(ctx, backgroundKey{}, true)
	var p *problem
	switch job.name {
	case "keepalive":
		p = g.token(ctx, a, "")
	case "credits":
		if c.AutoClaim {
			_, p = g.balance(ctx, a)
		}
	case "checkin":
		if c.AutoClaim {
			started := time.Now()
			res, issue := g.checkin(ctx, a)
			status := ""
			if res != nil {
				status = str(res["status"])
			}
			g.recordAutoCheckin(a.UID, started, status)
			p = issue
		}
	}
	g.penalize(a, p)
}
func (g *gateway) scheduler(ctx context.Context) {
	queue := make(chan maintenance, 16)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case job := <-queue:
				g.maintain(ctx, job)
			}
		}
	}()
	next := map[string]time.Time{}
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		g.mu.Lock()
		g.gcLoginLocked()
		c := g.cfg.Config
		g.mu.Unlock()
		if c.Enabled && !c.Stop {
			for _, name := range []string{"keepalive", "credits", "checkin"} {
				interval := min(envInt("RACCOON_KEEPALIVE_INTERVAL", 1800), max(15, min(c.Skew, 300)))
				if name != "keepalive" && !c.AutoClaim {
					continue
				}
				if name == "credits" {
					interval = envInt("RACCOON_CREDITS_INTERVAL", 3600)
				}
				if name == "checkin" {
					if time.Now().In(beijing).Hour() < 8 {
						continue
					}
					// Scan cadence; per-account retry spacing is governed by checkinPolicy.
					interval = max(envInt("RACCOON_CHECKIN_INTERVAL", 60), 15)
				}
				if next[name].After(time.Now()) {
					continue
				}
				accts := g.all()
				if name == "checkin" {
					rand.Shuffle(len(accts), func(i, j int) { accts[i], accts[j] = accts[j], accts[i] })
				}
				for _, a := range accts {
					if name == "checkin" {
						g.mu.Lock()
						due := !a.Disabled && g.checkinDueLocked(a.UID, time.Now())
						g.mu.Unlock()
						if !due {
							continue
						}
					}
					select {
					case queue <- maintenance{a, name}:
					case <-ctx.Done():
						return
					}
				}
				next[name] = time.Now().Add(seconds(interval))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
func (g *gateway) record(row obj) {
	g.journal.Lock()
	defer g.journal.Unlock()
	g.rememberUsage(row)
	path := filepath.Join(g.dir, "usage.jsonl")
	if f, e := os.Stat(path); e == nil && f.Size() > 32<<20 {
		if e = os.Rename(path, path+".1"); e != nil {
			log.Print("usage rotation failed")
		}
	}
	f, e := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if e != nil {
		log.Print("usage journal unavailable")
		return
	}
	defer f.Close()
	if _, e = f.Write(append(encode(row), '\n')); e != nil {
		log.Print("usage write failed")
	}
}
func (g *gateway) usage(limit string) obj {
	n, e := strconv.Atoi(limit)
	if e != nil || n <= 0 {
		n = 200
	}
	n = min(n, 2000)
	g.journal.Lock()
	rows := append([]obj{}, g.usageRows[max(0, len(g.usageRows)-n):]...)
	g.journal.Unlock()
	var total, failed, localRejected, posts int
	var sessionsNew, sessionsReused, rateLimited, rateLimitedNew, rateLimitedReused int
	byModel, byAccount := map[string]int{}, map[string]int{}
	for _, row := range rows {
		posts += int(number(row["upstream_posts"]))
		if number(row["status"]) >= 400 {
			if row["local"] == true && number(row["outbound_count"]) == 0 {
				localRejected++
			}
			failed++
		}
		if row["session_new"] == true {
			sessionsNew++
		}
		if row["session_reused"] == true {
			sessionsReused++
		}
		if row["rate_limited"] == true {
			rateLimited++
			if row["session_reused"] == true {
				rateLimitedReused++
			} else {
				rateLimitedNew++
			}
		}
		u := object(row["usage"])
		if n, err := strconv.Atoi(str(u["total_tokens"])); err == nil && n >= 0 {
			total += n
		} else {
			total += int(number(first(u, "input_tokens", "prompt_tokens")) + number(first(u, "output_tokens", "completion_tokens")))
		}
		if model := first(row, "model", "requested_model"); model != "" {
			byModel[model]++
		}
		if uid := str(row["account"]); uid != "" {
			byAccount[uid]++
		}
	}
	reuseRate := 0.0
	if sessionsNew+sessionsReused > 0 {
		reuseRate = float64(sessionsReused) * 100 / float64(sessionsNew+sessionsReused)
	}
	return obj{"ok": true, "rows": rows, "summary": obj{"requests": len(rows), "failed": failed, "local_rejections": localRejected, "upstream_posts": posts, "total_tokens": total, "by_model": byModel, "by_account": byAccount, "sessions_new": sessionsNew, "sessions_reused": sessionsReused, "session_reuse_rate": reuseRate, "rate_limited": rateLimited, "rate_limited_new_session": rateLimitedNew, "rate_limited_reused_session": rateLimitedReused}}
}

type traceKey struct{}
type requestTrace struct {
	id, previous, reason      string
	posts, upstream, outbound int
	sessionTag, sessionSource string
	sessionReused             bool
	rateLimits                int
}

// Restrict logs to numeric counters. Upstream extensions may contain echoed text.
func usageDetails(raw obj) obj {
	out := obj{}
	for _, k := range []string{"total_tokens", "prompt_tokens", "completion_tokens", "input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens"} {
		if n, e := strconv.Atoi(str(raw[k])); e == nil && n >= 0 {
			out[k] = n
		}
	}
	for _, k := range []string{"prompt_tokens_details", "completion_tokens_details", "input_tokens_details", "output_tokens_details"} {
		d := obj{}
		for _, name := range []string{"cached_tokens", "reasoning_tokens", "audio_tokens", "accepted_prediction_tokens", "rejected_prediction_tokens"} {
			if n, e := strconv.Atoi(str(object(raw[k])[name])); e == nil && n >= 0 {
				d[name] = n
			}
		}
		if len(d) > 0 {
			out[k] = d
		}
	}
	return out
}

func (g *gateway) rememberUsage(row obj) {
	g.usageRows = append(g.usageRows, row)
	if len(g.usageRows) > 2000 {
		g.usageRows[0] = nil
		g.usageRows = g.usageRows[1:]
	}
}
func (g *gateway) loadUsage() {
	for _, suffix := range []string{".1", ""} {
		f, e := os.Open(filepath.Join(g.dir, "usage.jsonl"+suffix))
		if e != nil {
			continue
		}
		if st, e := f.Stat(); e == nil && st.Size() > 8<<20 {
			_, _ = f.Seek(-(8 << 20), io.SeekEnd)
		}
		s := bufio.NewScanner(f)
		for s.Scan() {
			var row obj
			if decode(s.Bytes(), &row) == nil && row != nil {
				g.rememberUsage(row)
			}
		}
		f.Close()
	}
}
