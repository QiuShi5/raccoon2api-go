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
	"slices"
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
	ctx = context.WithValue(ctx, creditCheckKey{}, true)
	run, p := g.beginClaimRun(ctx, a)
	if p != nil {
		return nil, p
	}
	defer g.endClaimRun(a, run)
	a.claimMu.Lock()
	status, m, p := g.dailyStatus(ctx, a)
	a.claimMu.Unlock()
	if p != nil {
		g.recordCheckin(time.Now(), checkinAccountSummary{UID: a.UID, Status: "failed", Attempts: 1, Error: p.Code}, run.automatic)
		return nil, p
	}
	if status == "manual_required" && (!run.automatic || g.config().CheckinAutoBrowser) {
		// Try direct claim via the gateway's Chromium session first (Aliyun often
		// passes with frictionless verification without any manual slider drag).
		// Only when it cannot complete do we fall back to manual_required so the
		// panel shows the manual slider claim button.
		timeout := 45 * time.Second
		if run.automatic {
			timeout = 35 * time.Second
		}
		bctx, cancel := context.WithTimeout(ctx, timeout+30*time.Second)
		res, berr := g.browserClaimPage(bctx, a, timeout, nil)
		cancel()
		a.claimMu.Lock()
		defer a.claimMu.Unlock()
		if run.result != nil {
			return run.result, run.issue
		}
		if berr == nil && str(res["status"]) == "claimed" {
			status = "claimed"
			m = obj{"points": number(first(res, "granted_points", "points")), "business_date": time.Now().In(beijing).Format(time.DateOnly)}
		} else {
			if berr != nil {
				m["browser_error"] = berr.Error()
			} else if str(res["status"]) != "" {
				m["browser_status"] = str(res["status"])
			}
			// Re-verify whether the server granted it in the meantime before asking for manual slider.
			if posted, gp := g.grantPosted(ctx, a, time.Now().In(beijing).Format(time.DateOnly)); gp == nil && posted > 0 {
				status = "claimed"
				m = obj{"points": posted, "business_date": time.Now().In(beijing).Format(time.DateOnly)}
			} else {
				status = "manual_required"
			}
		}
	}
	row := checkinAccountSummary{UID: a.UID, Status: status, Points: number(m["points"]), Attempts: 1}
	g.recordCheckin(time.Now(), row, run.automatic)
	g.saveClaimStatus(a, status)
	if status == "manual_required" {
		g.alertManualRequired(a)
	}
	balance, p := g.balanceForce(ctx, a, true)
	out := obj{"status": status, "points": m["points"], "business_date": m["business_date"], "balance": balance, "claim_url": g.origin + "/work/home"}
	for _, key := range []string{"browser_error", "browser_status"} {
		if m[key] != nil {
			out[key] = m[key]
		}
	}
	return out, p
}

func (g *gateway) saveClaimStatus(a *account, status string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.accounts[a.UID] == a {
		d := a.Account
		d.Claim = status
		if err := g.saveLocked(a, d); err != nil {
			log.Print(err)
		}
	}
}

type maintenance struct {
	account *account
	name    string
}

type checkinRecord struct {
	day    string
	tries  int
	last   time.Time
	done   bool
	status string
	points float64
	err    string
}

func (cfg Config) checkinStart(now time.Time) time.Time {
	clock := cfg.CheckinDailyTime
	if clock == "" {
		clock = "08:00"
	}
	start, _ := time.Parse("15:04", clock)
	year, month, day := now.In(beijing).Date()
	return time.Date(year, month, day, start.Hour(), start.Minute(), 0, 0, beijing)
}

func (cfg Config) checkinWindowOpen(now time.Time) bool {
	return !now.Before(cfg.checkinStart(now))
}

func (cfg Config) nextCheckinScan(now, last time.Time, interval int) time.Time {
	start := cfg.checkinStart(now)
	if last.Before(start) {
		return start
	}
	next := last.Add(seconds(interval))
	if cfg.checkinStart(next).After(start) {
		return start.AddDate(0, 0, 1)
	}
	return next
}

func (g *gateway) effectiveCreditsInterval(c Config) int {
	if c.CreditsInterval > 0 {
		return c.CreditsInterval
	}
	return envInt("RACCOON_CREDITS_INTERVAL", 3600)
}

func (g *gateway) effectiveKeepaliveInterval(c Config) int {
	if c.KeepaliveInterval > 0 {
		return c.KeepaliveInterval
	}
	return min(envInt("RACCOON_KEEPALIVE_INTERVAL", 1800), max(15, min(c.Skew, 300)))
}

func (g *gateway) effectiveCheckinInterval(c Config) int {
	if c.CheckinInterval > 0 {
		return c.CheckinInterval
	}
	return max(envInt("RACCOON_CHECKIN_INTERVAL", 60), 15)
}

func (g *gateway) checkinPolicyLocked() (gap time.Duration, maxTries int) {
	retryMin := g.cfg.Config.CheckinRetryMinutes
	if retryMin <= 0 {
		retryMin = envInt("RACCOON_CHECKIN_RETRY_MINUTES", 30)
	}
	maxTries = g.cfg.Config.CheckinMaxAttempts
	if maxTries <= 0 {
		maxTries = envInt("RACCOON_CHECKIN_MAX_ATTEMPTS", 5)
	}
	return time.Duration(retryMin) * time.Minute, min(max(maxTries, 1), 20)
}

// Caller holds g.mu. Per-account daily idempotence for automatic check-ins.
func (g *gateway) checkinDueLocked(uid string, now time.Time) bool {
	gap, maxTries := g.checkinPolicyLocked()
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

func (g *gateway) maintenanceSchedule() obj {
	g.mu.Lock()
	c := g.cfg.Config
	gap, maxTries := g.checkinPolicyLocked()
	last := map[string]int64{}
	for k, t := range g.maintLast {
		if !t.IsZero() {
			last[k] = t.Unix()
		}
	}
	g.mu.Unlock()
	creditsInt := g.effectiveCreditsInterval(c)
	keepaliveInt := g.effectiveKeepaliveInterval(c)
	checkinInt := g.effectiveCheckinInterval(c)
	recoveryInt, probeInt, authAttempts := c.recoveryPolicy()
	active := c.Enabled && !c.Stop
	now := time.Now()
	start := c.checkinStart(now)
	nextAt := func(name string, interval int, enabled bool) int64 {
		if !enabled || interval <= 0 {
			return 0
		}
		if t := last[name]; t > 0 {
			return t + int64(interval)
		}
		return 0
	}
	var checkinNext int64
	if active && c.CheckinAuto {
		next := c.nextCheckinScan(now, time.Unix(last["checkin"], 0), checkinInt)
		checkinNext = max(now.Unix(), next.Unix())
	}
	return obj{
		"credits_auto_claim":              c.AutoClaim,
		"checkin_auto":                    c.CheckinAuto,
		"checkin_auto_browser":            c.CheckinAutoBrowser,
		"credits_interval_seconds":        creditsInt,
		"credits_interval_custom":         c.CreditsInterval,
		"models_ttl_seconds":              c.TTL,
		"models_refresh_interval_seconds": c.ModelsRefreshInterval,
		"refresh_skew_seconds":            c.Skew,
		"keepalive_interval_seconds":      keepaliveInt,
		"keepalive_interval_custom":       c.KeepaliveInterval,
		"checkin_interval_seconds":        checkinInt,
		"checkin_interval_custom":         c.CheckinInterval,
		"checkin_daily_time":              c.CheckinDailyTime,
		"checkin_history_days":            c.historyDays(),
		"checkin_retry_minutes":           int(gap / time.Minute),
		"checkin_max_attempts":            maxTries,
		"auto_recovery_enabled":           c.AutoRecoveryEnabled,
		"recovery_interval_seconds":       recoveryInt,
		"credit_probe_interval_seconds":   probeInt,
		"recovery_max_auth_attempts":      authAttempts,
		"tasks": obj{
			"recovery": obj{
				"enabled":          active && c.AutoRecoveryEnabled,
				"interval_seconds": recoveryInt,
				"last_run_at":      last["recovery"],
				"next_run_at":      nextAt("recovery", recoveryInt, active && c.AutoRecoveryEnabled),
			},
			"credits": obj{
				"enabled":          active && c.AutoClaim,
				"interval_seconds": creditsInt,
				"last_run_at":      last["credits"],
				"next_run_at":      nextAt("credits", creditsInt, active && c.AutoClaim),
			},
			"models": obj{
				"enabled":          active && c.ModelsRefreshInterval > 0,
				"ttl_seconds":      c.TTL,
				"interval_seconds": c.ModelsRefreshInterval,
				"last_run_at":      last["models"],
				"next_run_at":      nextAt("models", c.ModelsRefreshInterval, active && c.ModelsRefreshInterval > 0),
			},
			"keepalive": obj{
				"enabled":          active,
				"skew_seconds":     c.Skew,
				"interval_seconds": keepaliveInt,
				"last_run_at":      last["keepalive"],
				"next_run_at":      nextAt("keepalive", keepaliveInt, active),
			},
			"checkin": obj{
				"enabled":          active && c.CheckinAuto,
				"interval_seconds": checkinInt,
				"retry_minutes":    int(gap / time.Minute),
				"max_attempts":     maxTries,
				"start_hour_cst":   start.Hour(),
				"start_minute_cst": start.Minute(),
				"last_run_at":      last["checkin"],
				"next_run_at":      checkinNext,
			},
		},
	}
}

func (g *gateway) maintenanceDueLocked(job maintenance, now time.Time) bool {
	acct, cfg := job.account, g.cfg.Config
	if g.accounts[acct.UID] != acct {
		return false
	}
	if job.name == "recovery" {
		return acct.probeIssue(cfg, now.Unix(), false) == nil
	}
	creditCheck := job.name == "credits" || job.name == "checkin"
	if !cfg.Enabled || cfg.Stop || acct.TasksOff || acct.busy > 0 || acct.active > 0 || acct.blocked(now.Unix(), creditCheck) != nil {
		return false
	}
	if job.name == "credits" && (!cfg.AutoClaim || acct.pending != "") {
		return false
	}
	if job.name == "checkin" && (!cfg.CheckinAuto || acct.pending != "") {
		return false
	}
	if job.name == "checkin" {
		return g.checkinDueLocked(acct.UID, now)
	}
	return true
}

func (g *gateway) maintain(ctx context.Context, job maintenance) {
	a := job.account
	if job.name == "checkin" || job.name == "recovery" {
		g.mu.Lock()
		due := g.maintenanceDueLocked(job, time.Now())
		g.mu.Unlock()
		if !due || ctx.Err() != nil {
			return
		}
		// Stagger accounts to avoid synchronized claim bursts; cancellable on shutdown.
		delay := time.Duration(3000+rand.IntN(5001)) * time.Millisecond
		if job.name == "recovery" {
			delay = time.Duration(150+rand.IntN(351)) * time.Millisecond
		}
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if job.name == "recovery" {
			g.recoverAccount(ctx, a, false)
			return
		}
	}
	g.mu.Lock()
	c := g.cfg.Config
	due := g.maintenanceDueLocked(job, time.Now())
	g.mu.Unlock()
	if !due || ctx.Err() != nil {
		return
	}
	ctx = context.WithValue(ctx, backgroundKey{}, true)
	var p *problem
	switch job.name {
	case "keepalive":
		p = g.token(ctx, a, "")
	case "models":
		if c.ModelsRefreshInterval > 0 {
			_, p = g.catalog(ctx, a, true)
		}
	case "credits":
		_, p = g.balance(ctx, a)
	case "checkin":
		ctx = context.WithValue(ctx, creditCheckKey{}, true)
		_, p = g.checkin(ctx, a)
	}
	g.penalize(a, p)
}
func (g *gateway) maintenanceWorker(ctx context.Context, queue <-chan maintenance) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-queue:
			g.maintain(ctx, job)
		}
	}
}

func (g *gateway) scheduler(ctx context.Context) {
	queue := make(chan maintenance, 16)
	checkins := make(chan maintenance, 16)
	go g.maintenanceWorker(ctx, queue)
	go g.maintenanceWorker(ctx, checkins)
	lastRun := map[string]time.Time{}
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		g.mu.Lock()
		g.gcLoginLocked()
		c := g.cfg.Config
		g.mu.Unlock()
		if c.Enabled && !c.Stop {
			now := time.Now()
			for _, name := range []string{"keepalive", "models", "credits", "recovery", "checkin"} {
				var interval int
				switch name {
				case "keepalive":
					interval = g.effectiveKeepaliveInterval(c)
				case "models":
					if c.ModelsRefreshInterval <= 0 {
						continue
					}
					interval = c.ModelsRefreshInterval
				case "credits":
					if !c.AutoClaim {
						continue
					}
					interval = g.effectiveCreditsInterval(c)
				case "recovery":
					if !c.AutoRecoveryEnabled {
						continue
					}
					interval, _, _ = c.recoveryPolicy()
				case "checkin":
					if !c.CheckinAuto || now.Before(c.nextCheckinScan(now, lastRun[name], g.effectiveCheckinInterval(c))) {
						continue
					}
				}
				if name != "checkin" && now.Sub(lastRun[name]) < seconds(interval) {
					continue
				}
				accts := g.all()
				if name == "checkin" || name == "recovery" {
					rand.Shuffle(len(accts), func(i, j int) { accts[i], accts[j] = accts[j], accts[i] })
				}
				for _, a := range accts {
					if name == "checkin" || name == "recovery" {
						g.mu.Lock()
						due := g.maintenanceDueLocked(maintenance{a, name}, time.Now())
						g.mu.Unlock()
						if !due {
							continue
						}
					}
					if name == "checkin" {
						select {
						case checkins <- maintenance{a, name}:
						case <-ctx.Done():
							return
						default:
						}
						continue
					}
					select {
					case queue <- maintenance{a, name}:
					case <-ctx.Done():
						return
					}
				}
				doneAt := time.Now()
				lastRun[name] = doneAt
				g.mu.Lock()
				if g.maintLast == nil {
					g.maintLast = map[string]time.Time{}
				}
				g.maintLast[name] = doneAt
				g.mu.Unlock()
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
func (g *gateway) logMaxEntries() int {
	if n := int(g.logMax.Load()); n >= 100 && n <= 100000 {
		return n
	}
	return 5000
}

func usageTokenCounts(u obj) (total, input, output, cached int64) {
	if u == nil {
		return 0, 0, 0, 0
	}
	input = int64(number(first(u, "prompt_tokens", "input_tokens")))
	output = int64(number(first(u, "completion_tokens", "output_tokens")))
	if n, err := strconv.ParseInt(str(u["total_tokens"]), 10, 64); err == nil && n >= 0 {
		total = n
	} else {
		total = input + output
	}
	for _, v := range []any{
		u["cache_read_input_tokens"],
		object(u["prompt_tokens_details"])["cached_tokens"],
		object(u["input_tokens_details"])["cached_tokens"],
	} {
		if n, err := strconv.ParseInt(str(v), 10, 64); err == nil && n > cached {
			cached = n
		}
	}
	return total, input, output, cached
}

func usageSummaryFromRows(rows []obj) obj {
	var total, inputTotal, outputTotal, cachedTotal int
	var failed, localRejected, posts int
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
		t, in, out, cached := usageTokenCounts(object(row["usage"]))
		total += int(t)
		inputTotal += int(in)
		outputTotal += int(out)
		cachedTotal += int(cached)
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
	cacheHitRate := 0.0
	if inputTotal > 0 {
		cacheHitRate = float64(cachedTotal) * 100 / float64(inputTotal)
	}
	return obj{
		"requests":                    len(rows),
		"failed":                      failed,
		"local_rejections":            localRejected,
		"upstream_posts":              posts,
		"total_tokens":                total,
		"input_tokens":                inputTotal,
		"output_tokens":               outputTotal,
		"cached_tokens":               cachedTotal,
		"cache_hit_rate":              cacheHitRate,
		"by_model":                    byModel,
		"by_account":                  byAccount,
		"sessions_new":                sessionsNew,
		"sessions_reused":             sessionsReused,
		"session_reuse_rate":          reuseRate,
		"rate_limited":                rateLimited,
		"rate_limited_new_session":    rateLimitedNew,
		"rate_limited_reused_session": rateLimitedReused,
	}
}

func writeJSONLinesAtomic(path string, lines [][]byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".log-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	w := bufio.NewWriter(f)
	for _, line := range lines {
		if _, err = w.Write(line); err != nil {
			break
		}
		if err = w.WriteByte('\n'); err != nil {
			break
		}
	}
	if err == nil {
		err = w.Flush()
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

const (
	usageJournalLimit = 32 << 20
	usageCompactLimit = 24 << 20
)

func (g *gateway) compactUsageLocked(maxEntries int) {
	lines := make([][]byte, 0, min(maxEntries, len(g.usageRows)))
	remaining := usageCompactLimit
	for index := len(g.usageRows) - 1; index >= 0 && len(lines) < maxEntries; index-- {
		line := encode(g.usageRows[index])
		remaining -= len(line) + 1
		if remaining < 0 {
			break
		}
		lines = append(lines, line)
	}
	slices.Reverse(lines)
	path := filepath.Join(g.dir, "usage.jsonl")
	if err := writeJSONLinesAtomic(path, lines); err != nil {
		log.Print("usage compaction failed")
		return
	}
	_ = os.Remove(path + ".1")
	if drop := len(g.usageRows) - len(lines); drop > 0 {
		g.usageRows = slices.Clone(g.usageRows[drop:])
	}
	g.usageDiskLines = len(lines)
}

func (g *gateway) record(row obj) {
	maxEntries := g.logMaxEntries()
	g.journal.Lock()
	defer g.journal.Unlock()
	g.rememberUsageLocked(row, maxEntries)
	g.usageDiskLines++
	if g.usageDiskLines > maxEntries+max(100, maxEntries/5) {
		g.compactUsageLocked(maxEntries)
		return
	}
	path := filepath.Join(g.dir, "usage.jsonl")
	line := append(encode(row), '\n')
	if info, err := os.Stat(path); len(line) > usageJournalLimit || err == nil && info.Size()+int64(len(line)) > usageJournalLimit {
		g.compactUsageLocked(maxEntries)
		return
	}
	f, e := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if e != nil {
		log.Print("usage journal unavailable")
		return
	}
	defer f.Close()
	if _, e = f.Write(line); e != nil {
		log.Print("usage write failed")
	}
}

func (g *gateway) clearUsage() error {
	g.journal.Lock()
	defer g.journal.Unlock()
	g.usageRows = nil
	g.usageDiskLines = 0
	path := filepath.Join(g.dir, "usage.jsonl")
	for _, name := range []string{path, path + ".1"} {
		if err := os.Remove(name); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

func (g *gateway) trimUsageToLimit() {
	maxEntries := g.logMaxEntries()
	g.journal.Lock()
	defer g.journal.Unlock()
	if len(g.usageRows) > maxEntries || g.usageDiskLines > maxEntries {
		g.compactUsageLocked(maxEntries)
	}
}

func (g *gateway) usageSummary() obj {
	maxEntries := g.logMaxEntries()
	g.journal.Lock()
	rows := append([]obj(nil), g.usageRows...)
	g.journal.Unlock()
	sum := usageSummaryFromRows(rows)
	sum["stored"] = len(rows)
	sum["max_entries"] = maxEntries
	return sum
}

func (g *gateway) usage(limit string) obj {
	maxEntries := g.logMaxEntries()
	n, e := strconv.Atoi(limit)
	if e != nil || n <= 0 {
		n = 200
	}
	n = min(n, maxEntries)
	g.journal.Lock()
	stored := len(g.usageRows)
	rows := append([]obj{}, g.usageRows[max(0, stored-n):]...)
	g.journal.Unlock()
	return obj{"ok": true, "rows": rows, "stored": stored, "max_entries": maxEntries, "summary": usageSummaryFromRows(rows)}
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

func (g *gateway) rememberUsageLocked(row obj, maxEntries int) {
	g.usageRows = append(g.usageRows, row)
	if len(g.usageRows) > maxEntries {
		drop := len(g.usageRows) - maxEntries
		clear(g.usageRows[:drop])
		g.usageRows = g.usageRows[drop:]
	}
}
func (g *gateway) loadUsage() {
	maxEntries := g.logMaxEntries()
	compact, complete := false, true
	for _, suffix := range []string{".1", ""} {
		f, e := os.Open(filepath.Join(g.dir, "usage.jsonl"+suffix))
		if e != nil {
			if !os.IsNotExist(e) {
				complete = false
			}
			continue
		}
		if suffix != "" {
			compact = true
		}
		if info, err := f.Stat(); err == nil && info.Size() > usageJournalLimit {
			compact = true
			if _, err := f.Seek(-usageJournalLimit, io.SeekEnd); err != nil {
				complete = false
			}
		}
		s := bufio.NewScanner(f)
		s.Buffer(make([]byte, 0, 64*1024), usageJournalLimit)
		for s.Scan() {
			g.usageDiskLines++
			var row obj
			if decode(s.Bytes(), &row) == nil && row != nil {
				g.rememberUsageLocked(row, maxEntries)
			}
		}
		if s.Err() != nil {
			complete = false
		}
		f.Close()
	}
	if complete && (compact || g.usageDiskLines > maxEntries) {
		g.compactUsageLocked(maxEntries)
	}
}
