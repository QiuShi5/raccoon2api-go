package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const feihuConfigFile = "feihu.json"
const replenishmentMaxPhoneSwitches = 5

// feihuConfig persists Feihu credentials, project and replenishment policy.
type feihuConfig struct {
	Enabled              bool     `json:"enabled"` // Feihu SMS client enabled
	User                 string   `json:"user"`    // Feihu API username
	Pass                 string   `json:"pass"`    // Feihu API password (stored locally in data dir)
	ProjectID            int      `json:"project_id"`
	Bases                []string `json:"bases"`
	AutoReplenish        bool     `json:"auto_replenish"`         // Auto replenish when usable accounts < min_accounts
	MinAccounts          int      `json:"min_accounts"`           // Minimum enabled, non-held accounts
	MaxAttempts          int      `json:"max_attempts"`           // Attempts per round
	RetryIntervalMinutes int      `json:"retry_interval_minutes"` // Cooldown after a failed round
	ProxySlot            string   `json:"proxy_slot"`             // Preferred proxy ID ("" = auto pick from enabled pool, "-" = direct)
}

func defaultFeihuConfig() feihuConfig {
	return feihuConfig{
		Enabled:              true,
		ProjectID:            feihuDefaultPID,
		Bases:                append([]string(nil), feihuDefaultBases...),
		MinAccounts:          5,
		MaxAttempts:          3,
		RetryIntervalMinutes: 10,
	}
}

type replenishLogEntry struct {
	Time   int64  `json:"ts"`
	OK     bool   `json:"ok"`
	Reason string `json:"reason"`
	UID    string `json:"uid,omitempty"`
	Phone  string `json:"phone,omitempty"` // masked
}

type replenishStatus struct {
	Running     bool                `json:"running"`
	Phase       string              `json:"phase"` // idle | running | ok | failed
	Message     string              `json:"message"`
	Attempt     int                 `json:"attempt"`
	MaxAttempts int                 `json:"max_attempts"`
	LastRunAt   int64               `json:"last_run_at"`
	LastResult  string              `json:"last_result"`
	LastError   string              `json:"last_error"`
	NextRetryAt int64               `json:"next_retry_at"`
	LastUID     string              `json:"last_uid"`
	Logs        []replenishLogEntry `json:"logs"`
}

type replenishState struct {
	mu          sync.Mutex
	cfg         feihuConfig
	fc          *feihuClient
	status      replenishStatus
	cancel      context.CancelFunc
	triggerOnce sync.Mutex
	// Overridable hooks for unit tests.
	smsSendOverride  func(ctx context.Context, rt route, phone, captcha string) error
	smsLoginOverride func(ctx context.Context, rt route, phone, code string) (string, error)
	browserRunner    browserRunnerFunc
}

func (g *gateway) feihuState() *replenishState {
	g.replenishOnce.Do(func() {
		rs := &replenishState{fc: newFeihuClient(), cfg: defaultFeihuConfig()}
		rs.status.MaxAttempts = rs.cfg.MaxAttempts
		g.replenish = rs
	})
	return g.replenish
}

func (rs *replenishState) path(g *gateway) string {
	return filepath.Join(g.dir, feihuConfigFile)
}

func (g *gateway) loadFeihuConfig() error {
	rs := g.feihuState()
	b, err := os.ReadFile(rs.path(g))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	rs.mu.Lock()
	defer rs.mu.Unlock()
	cfg := defaultFeihuConfig()
	_ = json.Unmarshal(b, &cfg)
	cfg, err = sanitizeFeihuConfig(cfg)
	if err != nil {
		return err
	}
	rs.cfg = cfg
	rs.applyRuntimeConfigLocked()
	rs.status.MaxAttempts = cfg.MaxAttempts
	return nil
}

func sanitizeFeihuConfig(c feihuConfig) (feihuConfig, error) {
	if c.ProjectID <= 0 {
		c.ProjectID = feihuDefaultPID
	}
	if len(c.Bases) == 0 {
		c.Bases = append([]string(nil), feihuDefaultBases...)
	}
	bases, err := validateFeihuBases(c.Bases)
	if err != nil {
		return c, err
	}
	c.Bases = bases
	if c.MinAccounts < 0 {
		c.MinAccounts = 0
	}
	if c.MinAccounts > 1000 {
		c.MinAccounts = 1000
	}
	if c.MaxAttempts < 1 {
		c.MaxAttempts = 1
	}
	if c.MaxAttempts > 10 {
		c.MaxAttempts = 10
	}
	if c.RetryIntervalMinutes < 1 {
		c.RetryIntervalMinutes = 1
	}
	if c.RetryIntervalMinutes > 1440 {
		c.RetryIntervalMinutes = 1440
	}
	c.User = strings.TrimSpace(c.User)
	c.Pass = strings.TrimSpace(c.Pass)
	return c, nil
}

func (rs *replenishState) applyRuntimeConfigLocked() {
	rs.fc.mu.Lock()
	rs.fc.bases = append([]string(nil), rs.cfg.Bases...)
	rs.fc.pid = rs.cfg.ProjectID
	rs.fc.mu.Unlock()
}

func maskPhone(p string) string {
	r := []rune(p)
	if len(r) < 7 {
		return "***"
	}
	return string(r[:3]) + "****" + string(r[len(r)-4:])
}

func (g *gateway) feihuPublicState() obj {
	rs := g.feihuState()
	rs.mu.Lock()
	cfg := rs.cfg
	st := rs.status
	rs.mu.Unlock()
	st.Logs = append([]replenishLogEntry{}, st.Logs...)
	if st.NextRetryAt > 0 && time.Now().Unix() >= st.NextRetryAt {
		st.NextRetryAt = 0
	}
	proxies := []obj{}
	g.mu.Lock()
	for _, p := range g.cfg.Slots {
		proxies = append(proxies, obj{"id": p.ID, "name": p.Name, "enabled": p.Enabled, "url": maskProxyDisplay(p.URL)})
	}
	g.mu.Unlock()
	return obj{
		"ok": true,
		"feihu": obj{
			"enabled":                cfg.Enabled,
			"configured":             cfg.User != "" && cfg.Pass != "",
			"user":                   maskFeihuSecret(cfg.User),
			"pass":                   maskFeihuSecret(cfg.Pass),
			"project_id":             cfg.ProjectID,
			"bases":                  cfg.Bases,
			"auto_replenish":         cfg.AutoReplenish,
			"min_accounts":           cfg.MinAccounts,
			"max_attempts":           cfg.MaxAttempts,
			"retry_interval_minutes": cfg.RetryIntervalMinutes,
			"proxy_slot":             cfg.ProxySlot,
		},
		"proxies":         proxies,
		"status":          st,
		"browser":         detectBrowserInfo(),
		"usable_accounts": g.usableAccountCount(),
	}
}

func maskProxyDisplay(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	if u.User != nil {
		u.User = nil
	}
	return u.String()
}

func (g *gateway) usableAccountCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now().Unix()
	n := 0
	for _, a := range g.accounts {
		if !a.Disabled && a.Hold == "" && a.Until <= now {
			n++
		}
	}
	return n
}

func (rs *replenishState) saveLocked(g *gateway) error {
	return atomicSave(rs.path(g), rs.cfg)
}

// updateFeihuSettings applies PATCH-like updates from the admin panel.
func (g *gateway) updateFeihuSettings(m obj) error {
	rs := g.feihuState()
	rs.mu.Lock()
	defer rs.mu.Unlock()
	next := rs.cfg
	if v, ok := m["enabled"].(bool); ok {
		next.Enabled = v
	}
	if v, ok := m["user"].(string); ok && strings.TrimSpace(v) != "" {
		next.User = strings.TrimSpace(v)
	}
	if v, ok := m["pass"].(string); ok && strings.TrimSpace(v) != "" {
		next.Pass = strings.TrimSpace(v)
	}
	if v, ok := m["project_id"]; ok {
		n := int(number(v))
		if n <= 0 {
			return errors.New("飞狐项目 ID 必须为正整数")
		}
		next.ProjectID = n
	}
	if raw, ok := m["bases"]; ok {
		arr := list(raw)
		bases := make([]string, 0, len(arr))
		for _, b := range arr {
			bases = append(bases, str(b))
		}
		next.Bases = bases
	}
	if v, ok := m["auto_replenish"].(bool); ok {
		next.AutoReplenish = v
	}
	if v, ok := m["min_accounts"]; ok {
		n := int(number(v))
		if n < 0 || n > 1000 {
			return errors.New("最低账号数需为 0–1000")
		}
		next.MinAccounts = n
	}
	if v, ok := m["max_attempts"]; ok {
		n := int(number(v))
		if n < 1 || n > 10 {
			return errors.New("单轮最大尝试次数需为 1–10")
		}
		next.MaxAttempts = n
	}
	if v, ok := m["retry_interval_minutes"]; ok {
		n := int(number(v))
		if n < 1 || n > 1440 {
			return errors.New("失败重试间隔需为 1–1440 分钟")
		}
		next.RetryIntervalMinutes = n
	}
	if v, ok := m["proxy_slot"].(string); ok {
		next.ProxySlot = strings.TrimSpace(v)
	}
	next, err := sanitizeFeihuConfig(next)
	if err != nil {
		return err
	}
	if next.ProxySlot != "" && next.ProxySlot != "-" {
		g.mu.Lock()
		found := false
		for _, p := range g.cfg.Slots {
			if p.ID == next.ProxySlot {
				found = true
				break
			}
		}
		g.mu.Unlock()
		if !found {
			return fmt.Errorf("指定的代理 %s 不存在", next.ProxySlot)
		}
	}
	if err := rs.saveLocked(g); err != nil {
		return errors.New("无法保存飞狐配置")
	}
	rs.cfg = next
	rs.applyRuntimeConfigLocked()
	rs.status.MaxAttempts = next.MaxAttempts
	return nil
}

func (g *gateway) feihuCredentials() (user, pass string, enabled bool) {
	rs := g.feihuState()
	rs.mu.Lock()
	defer rs.mu.Unlock()
	user, pass = rs.cfg.User, rs.cfg.Pass
	if v := strings.TrimSpace(os.Getenv("FEIHU_API_USER")); v != "" {
		user = v
	}
	if v := strings.TrimSpace(os.Getenv("FEIHU_API_PASS")); v != "" {
		pass = v
	}
	return user, pass, rs.cfg.Enabled
}

// --- Proxy selection for replenish ---

func (g *gateway) resolveReplenishProxy(override string) (slotID, proxyURL string, err error) {
	rs := g.feihuState()
	rs.mu.Lock()
	pref := rs.cfg.ProxySlot
	rs.mu.Unlock()
	if override != "" {
		pref = override
	}
	if pref == "-" {
		return "", "", nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if pref != "" {
		for _, p := range g.cfg.Slots {
			if p.ID == pref {
				if !p.Enabled {
					return "", "", fmt.Errorf("指定代理 %s 已停用", pref)
				}
				return p.ID, p.URL, nil
			}
		}
		return "", "", fmt.Errorf("指定代理 %s 不存在", pref)
	}
	// Auto pick: enabled slot with fewest active accounts (matching gateway scheduling).
	best := ""
	bestCount := 1 << 30
	counts := map[string]int{}
	for _, a := range g.accounts {
		if !a.Disabled {
			counts[a.Slot]++
		}
	}
	for _, p := range g.cfg.Slots {
		if !p.Enabled {
			continue
		}
		if p.Max > 0 && counts[p.ID] >= p.Max {
			continue
		}
		if counts[p.ID] < bestCount {
			best, bestCount = p.ID, counts[p.ID]
		}
	}
	if best == "" {
		// Fallback to direct only if there are no proxy slots configured at all.
		if len(g.cfg.Slots) == 0 {
			return "", "", nil
		}
		return "", "", errors.New("没有可用容量的已启用代理出口")
	}
	for _, p := range g.cfg.Slots {
		if p.ID == best {
			return p.ID, p.URL, nil
		}
	}
	return "", "", nil
}

// --- SMS send & login with detail (so we can distinguish daily-limit from captcha errors) ---

func (g *gateway) sendSMSDetail(ctx context.Context, rt route, phone, captcha string) error {
	body := obj{"phone": phoneField(phone), "nation_code": "86", "captcha_param": captcha}
	resp, p := g.send(ctx, rt, g.auth+"/send_sms", "application/json", encode(body), nil)
	if p != nil {
		return p
	}
	defer resp.Body.Close()
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(tmp)
		buf = append(buf, tmp[:n]...)
		if len(buf) > 1<<20 || err != nil {
			break
		}
	}
	var m obj
	_ = decode(buf, &m)
	code := str(m["code"])
	msg := first(m, "message", "msg")
	if m["error"] != nil {
		if e := object(m["error"]); e != nil {
			if c := str(e["code"]); c != "" {
				code = c
			}
			if s := first(e, "message", "msg"); s != "" {
				msg = s
			}
		}
	}
	if resp.StatusCode == 200 && (code == "0" || code == "" && m["data"] != nil) {
		return nil
	}
	if code == "" {
		code = fmt.Sprint(resp.StatusCode)
	}
	if restricted(code) {
		return fail(403, code, "上游限制："+code)
	}
	// Keep upstream message for flow-control classification, truncate to avoid bloat.
	msg = strings.TrimSpace(msg)
	if len([]rune(msg)) > 160 {
		msg = string([]rune(msg)[:160])
	}
	status := resp.StatusCode
	if status < 400 {
		status = 400
	}
	return fail(status, code, fmt.Sprintf("短信发送失败 (code=%s)：%s", code, msg))
}

func (g *gateway) loginSMSDirect(ctx context.Context, rt route, phone, code string) (string, error) {
	data, p := g.jsonCall(ctx, rt, g.auth+"/login_with_sms", obj{"phone": phoneField(phone), "nation_code": "86", "sms_code": code})
	if p != nil {
		return "", p
	}
	uid, err := g.saveLogin(ctx, rt, data)
	return uid, err
}

func isDailyLimitError(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "BUSINESS_LIMIT_CONTROL") ||
		strings.Contains(s, "触发号码天级流控") ||
		strings.Contains(s, "天级流控") ||
		regexp.MustCompile(`Permits\s*[:：]?\s*\d+`).MatchString(s)
}

// --- Single replenishment round ---

func (g *gateway) runReplenishAttempt(ctx context.Context, attemptNo, maxAttempts int, onPhase func(string)) (string, string, error) {
	rs := g.feihuState()
	user, pass, enabled := g.feihuCredentials()
	if !enabled || user == "" || pass == "" {
		return "", "", errors.New("飞狐接码未启用或未配置 API 账号密码")
	}
	slotID, proxyURL, err := g.resolveReplenishProxy("")
	if err != nil {
		return "", "", err
	}
	var client *http.Client
	if slotID == "" {
		// Explicit direct egress (independent of whether a proxy pool is configured).
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.Proxy = nil
		client = &http.Client{Transport: t, Timeout: seconds(g.config().Timeout), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		defer t.CloseIdleConnections()
	} else {
		g.mu.Lock()
		client, err = g.clientLocked(slotID)
		g.mu.Unlock()
		if err != nil {
			return "", "", err
		}
	}
	// Pin route to the exact proxy slot (same IP as the browser proxy bridge).
	rt := route{client: client, slot: slotID, ua: agentName("instance/" + nonce(10))}

	runBrowser := rs.browserRunner
	if runBrowser == nil {
		runBrowser = g.runBrowserSession
	}

	var savedUID, usedMasked string
	maxSwitch := replenishmentMaxPhoneSwitches
	err = runBrowser(ctx, proxyURL, func(bd browserDriver) error {
		var lastInner error
		for sw := 0; sw < maxSwitch; sw++ {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			onPhase(fmt.Sprintf("正在从飞狐取号（项目 %d）…", rs.pidValue()))
			order, oerr := rs.fc.startOrder(ctx, user, pass, rs.pidValue())
			if oerr != nil {
				return oerr
			}
			masked := maskPhone(order.Phone)
			release := func() {
				rs.fc.releaseOrder(user, pass, order.OrderID)
			}
			onPhase(fmt.Sprintf("已取号 %s，准备图形验证…", masked))

			serr := bd.sendWithCaptcha(ctx, func(param string) error {
				if rs.smsSendOverride != nil {
					return rs.smsSendOverride(ctx, rt, order.Phone, param)
				}
				return g.sendSMSDetail(ctx, rt, order.Phone, param)
			}, onPhase)

			if serr != nil {
				release()
				lastInner = serr
				if isDailyLimitError(serr) && sw+1 < maxSwitch {
					onPhase(fmt.Sprintf("号码 %s 触发天级流控，释放后换号重试（%d/%d）…", masked, sw+1, maxSwitch-1))
					continue
				}
				return serr
			}

			onPhase(fmt.Sprintf("短信已发送至 %s，正在轮询飞狐验证码…", masked))
			code, perr := g.waitFeihuCode(ctx, order.OrderID, onPhase)
			if perr != nil {
				release()
				return perr
			}
			onPhase("已收到验证码，正在登录并保存账号…")
			var uid string
			var lerr error
			if rs.smsLoginOverride != nil {
				uid, lerr = rs.smsLoginOverride(ctx, rt, order.Phone, code)
			} else {
				uid, lerr = g.loginSMSDirect(ctx, rt, order.Phone, code)
			}
			release()
			if lerr != nil {
				lastInner = lerr
				if sw+1 < maxSwitch {
					onPhase("短信登录失败，换号重试…")
					continue
				}
				return lerr
			}
			savedUID, usedMasked = uid, masked
			onPhase("账号已保存：" + uid)
			return nil
		}
		if lastInner != nil {
			return lastInner
		}
		return errors.New("本轮换号次数已用尽")
	})
	if err != nil {
		return "", "", err
	}
	return savedUID, usedMasked, nil
}

func (rs *replenishState) pidValue() int {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if v := strings.TrimSpace(os.Getenv("FEIHU_SMS_PROJECT_ID")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return rs.cfg.ProjectID
}

func (g *gateway) waitFeihuCode(ctx context.Context, orderID string, onPhase func(string)) (string, error) {
	rs := g.feihuState()
	user, pass, _ := g.feihuCredentials()
	deadline := time.Now().Add(130 * time.Second)
	for {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if time.Now().After(deadline) {
			return "", errors.New("等待飞狐短信超时（130 秒内未收到验证码，已释放号码）")
		}
		res, err := rs.fc.pollMessage(ctx, user, pass, orderID)
		if err != nil {
			// Transient poll error: retry after interval unless deadline exceeded.
			onPhase("查询短信暂时失败：" + err.Error() + "，稍后重试…")
		} else {
			switch res.Status {
			case 3:
				code := strings.TrimSpace(res.Code)
				if code == "" && res.Message != "" {
					code = firstMatch(`\d{4,6}`, res.Message)
				}
				if code != "" {
					return code, nil
				}
			case 4, 5, 6:
				return "", fmt.Errorf("飞狐短信状态异常（status=%d）", res.Status)
			}
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(feihuPollMinInterval):
		}
	}
}

func firstMatch(pattern, s string) string {
	return regexp.MustCompile(pattern).FindString(s)
}

// --- Round with retries & status tracking ---

func (g *gateway) startReplenish(trigger string, isAuto bool) error {
	rs := g.feihuState()
	user, pass, enabled := g.feihuCredentials()
	if !enabled || user == "" || pass == "" {
		return errors.New("请先在「自动补号」页面启用并配置飞狐 API 账号与密码")
	}
	rs.mu.Lock()
	if rs.status.Running {
		rs.mu.Unlock()
		return errors.New("已有补号任务正在进行中")
	}
	rs.status.Running = true
	rs.status.Phase = "running"
	rs.status.Message = "开始补号（" + trigger + "）"
	rs.status.Attempt = 0
	rs.status.LastError = ""
	rs.status.NextRetryAt = 0
	// Replenishment is an account-registration task: it still respects outbound_stopped
	// and request budgets, but works even while inference is paused.
	ctx, cancel := context.WithCancel(context.Background())
	_ = isAuto
	rs.cancel = cancel
	maxAttempts := rs.cfg.MaxAttempts
	retryMin := rs.cfg.RetryIntervalMinutes
	rs.mu.Unlock()

	go func() {
		defer cancel()
		var lastErr error
		uid, phone := "", ""
		for attempt := 1; attempt <= maxAttempts; attempt++ {
			if ctx.Err() != nil {
				lastErr = errors.New("任务已取消")
				break
			}
			rs.mu.Lock()
			rs.status.Attempt = attempt
			rs.status.MaxAttempts = maxAttempts
			rs.mu.Unlock()

			var err error
			uid, phone, err = g.runReplenishAttempt(ctx, attempt, maxAttempts, func(p string) {
				rs.mu.Lock()
				if rs.status.Running {
					rs.status.Message = fmt.Sprintf("[第 %d/%d 次] %s", attempt, maxAttempts, p)
				}
				rs.mu.Unlock()
			})
			if err == nil {
				lastErr = nil
				break
			}
			lastErr = err
			log.Printf("[feihu-replenish] attempt %d/%d failed: %v", attempt, maxAttempts, err)
		}

		rs.mu.Lock()
		rs.status.Running = false
		rs.status.LastRunAt = time.Now().Unix()
		if lastErr == nil {
			rs.status.Phase = "ok"
			rs.status.Message = fmt.Sprintf("补号成功，账号 %s 已加入账号池", uid)
			rs.status.LastUID = uid
			rs.status.LastResult = "ok"
			rs.status.LastError = ""
			rs.status.NextRetryAt = 0
			rs.status.Logs = append([]replenishLogEntry{{Time: time.Now().Unix(), OK: true, UID: uid, Phone: phone, Reason: "补号成功"}}, rs.status.Logs...)
		} else {
			msg := lastErr.Error()
			if ctx.Err() != nil && msg == "context canceled" {
				msg = "任务已取消"
			}
			rs.status.Phase = "failed"
			rs.status.Message = msg
			rs.status.LastResult = "failed"
			rs.status.LastError = msg
			rs.status.NextRetryAt = time.Now().Add(time.Duration(retryMin) * time.Minute).Unix()
			rs.status.Logs = append([]replenishLogEntry{{Time: time.Now().Unix(), OK: false, Phone: phone, Reason: msg}}, rs.status.Logs...)
		}
		if len(rs.status.Logs) > 50 {
			rs.status.Logs = rs.status.Logs[:50]
		}
		rs.mu.Unlock()
	}()
	return nil
}

func (g *gateway) stopReplenish() {
	rs := g.feihuState()
	rs.mu.Lock()
	if rs.cancel != nil {
		rs.cancel()
	}
	rs.mu.Unlock()
}

// feihuSchedulerLoop runs background checks (auto replenish + expired active order cleanup).
func (g *gateway) feihuSchedulerLoop(ctx context.Context) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			g.stopReplenish()
			return
		case <-t.C:
			g.checkAutoReplenish()
		}
	}
}

// checkAutoReplenish triggers a replenish round when usable accounts fall below
// the configured minimum and the task is not currently running or cooling down.
func (g *gateway) checkAutoReplenish() {
	rs := g.feihuState()
	rs.mu.Lock()
	autoOn := rs.cfg.AutoReplenish && rs.cfg.Enabled
	minAcc := rs.cfg.MinAccounts
	nextRetry := rs.status.NextRetryAt
	running := rs.status.Running
	rs.mu.Unlock()
	if !autoOn || minAcc <= 0 || running {
		return
	}
	if nextRetry > 0 && time.Now().Unix() < nextRetry {
		return
	}
	if g.usableAccountCount() < minAcc {
		if g.config().Stop {
			return
		}
		_ = g.startReplenish("自动检测可用账号不足", true)
	}
}
