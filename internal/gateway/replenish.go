package gateway

import (
	"context"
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
const replenishmentMaxOrders = 5
const replenishRoundTimeout = time.Hour
const replenishOrderRetryInterval = time.Minute

// feihuConfig persists Feihu credentials, project and replenishment policy.
type feihuConfig struct {
	Enabled                  bool     `json:"enabled"` // Feihu SMS client enabled
	User                     string   `json:"user"`    // Feihu API username
	Pass                     string   `json:"pass"`    // Feihu API password (stored locally in data dir)
	ProjectID                int      `json:"project_id"`
	Bases                    []string `json:"bases"`
	AutoReplenish            bool     `json:"auto_replenish"`             // Auto replenish when usable accounts < min_accounts
	MinAccounts              int      `json:"min_accounts"`               // Minimum enabled, non-held accounts
	MaxAttempts              int      `json:"max_attempts"`               // Attempts per round
	RetryIntervalMinutes     int      `json:"retry_interval_minutes"`     // Cooldown after a failed round
	ReplenishIntervalMinutes int      `json:"replenish_interval_minutes"` // Minimum interval after a successful round before next auto replenish
	ProxySlot                string   `json:"proxy_slot"`                 // Preferred proxy ID ("" = auto pick from enabled pool, "-" = direct)
	PhoneMode                int      `json:"phone_mode"`                 // Feihu getPhone mode: 0=account default, 1=platform, 2=connect code, 3=connect first then platform
	ConnectCode              string   `json:"connect_code"`               // Optional Feihu connect code (对接码)
	CardType                 string   `json:"card_type"`                  // Optional Feihu cardType: ""=any, "1"=physical, "2"=virtual
	ISP                      string   `json:"isp"`                        // Optional Feihu isp: ""=any, "1".."5", "hk"
	IncludeHK                bool     `json:"include_hk"`                 // Optional Feihu hk=1 (mix HK SIM cards into pool)
}

type feihuPendingOrder struct {
	Reference string `json:"reference"`
	CreatedAt int64  `json:"created_at"`
	ProjectID int    `json:"project_id"`
	OrderID   string `json:"order_id,omitempty"`
}

type feihuDiskConfig struct {
	feihuConfig
	PendingOrder *feihuPendingOrder `json:"pending_order,omitempty"`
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
	Kind   string `json:"kind,omitempty"`  // "summary" for round results, "log" (default) for step progress
}

type replenishStatus struct {
	Running      bool                `json:"running"`
	Phase        string              `json:"phase"` // idle | running | ok | failed
	Message      string              `json:"message"`
	Attempt      int                 `json:"attempt"`
	NoPhoneWaits int                 `json:"no_phone_waits"`
	PendingOrder *feihuPendingOrder  `json:"pending_order,omitempty"`
	MaxAttempts  int                 `json:"max_attempts"`
	LastRunAt    int64               `json:"last_run_at"`
	LastResult   string              `json:"last_result"`
	LastError    string              `json:"last_error"`
	NextRetryAt  int64               `json:"next_retry_at"`
	NextAutoAt   int64               `json:"next_auto_at"`
	LastUID      string              `json:"last_uid"`
	Logs         []replenishLogEntry `json:"logs"`
}

type replenishState struct {
	mu            sync.Mutex
	cfg           feihuConfig
	fc            *feihuClient
	status        replenishStatus
	cancel        context.CancelFunc
	automatic     bool
	configErr     error
	maxLogEntries int
	claimRuns     sync.Map
	// Overridable hooks for unit tests.
	smsSendOverride  func(ctx context.Context, rt route, phone, captcha string) error
	smsLoginOverride func(ctx context.Context, rt route, phone, code string) (string, error)
	browserRunner    browserRunnerFunc
	now              func() time.Time
	sleep            func(context.Context, time.Duration)
}

const (
	replenishMaxLogEntries     = 200
	replenishMaxSummaryEntries = 50
)

func (rs *replenishState) logCapLocked() int {
	if rs.maxLogEntries >= 100 {
		return rs.maxLogEntries
	}
	return replenishMaxLogEntries
}

func (rs *replenishState) summaryCapLocked() int {
	if rs.maxLogEntries >= 100 {
		return max(replenishMaxSummaryEntries, min(rs.maxLogEntries, 1000))
	}
	return replenishMaxSummaryEntries
}

// appendLogLocked prepends a live progress or summary log entry (caller holds rs.mu)
// while keeping separate retention caps so verbose progress logs never evict round summaries.
func (rs *replenishState) appendLogLocked(entry replenishLogEntry) {
	if entry.Time == 0 {
		entry.Time = time.Now().Unix()
	}
	if entry.Kind == "" {
		entry.Kind = "log"
	}
	rs.status.Logs = append([]replenishLogEntry{entry}, rs.status.Logs...)
	maxLogs := rs.logCapLocked()
	maxSummaries := rs.summaryCapLocked()
	logs, summaries := 0, 0
	kept := make([]replenishLogEntry, 0, len(rs.status.Logs))
	for _, item := range rs.status.Logs {
		if item.Kind == "summary" || item.Kind == "" {
			if summaries >= maxSummaries {
				continue
			}
			summaries++
		} else {
			if logs >= maxLogs {
				continue
			}
			logs++
		}
		kept = append(kept, item)
	}
	rs.status.Logs = kept
}

func (g *gateway) clearFeihuLogs() {
	rs := g.feihuState()
	rs.mu.Lock()
	rs.status.Logs = nil
	rs.mu.Unlock()
}

func (g *gateway) syncFeihuLogLimit() {
	maxLogs := g.logMaxEntries()
	rs := g.feihuState()
	rs.mu.Lock()
	rs.maxLogEntries = maxLogs
	maxSummaries := max(replenishMaxSummaryEntries, min(maxLogs, 1000))
	if len(rs.status.Logs) > 0 {
		logs, summaries := 0, 0
		kept := make([]replenishLogEntry, 0, len(rs.status.Logs))
		for _, item := range rs.status.Logs {
			if item.Kind == "summary" || item.Kind == "" {
				if summaries >= maxSummaries {
					continue
				}
				summaries++
			} else {
				if logs >= maxLogs {
					continue
				}
				logs++
			}
			kept = append(kept, item)
		}
		rs.status.Logs = kept
	}
	rs.mu.Unlock()
}

func sleepReplenish(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (g *gateway) feihuState() *replenishState {
	g.replenishOnce.Do(func() {
		rs := &replenishState{fc: newFeihuClient(), cfg: defaultFeihuConfig(), maxLogEntries: g.logMaxEntries(), now: time.Now, sleep: sleepReplenish}
		rs.fc.owner = g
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
	rs.mu.Lock()
	defer rs.mu.Unlock()
	disk := feihuDiskConfig{feihuConfig: defaultFeihuConfig()}
	b, err := os.ReadFile(rs.path(g))
	if err == nil {
		if decode(b, &disk) != nil || strings.TrimSpace(string(b)) == "null" {
			return errors.New("invalid feihu.json")
		}
	} else if !os.IsNotExist(err) {
		return errors.New("cannot read feihu.json")
	}
	rs.status.PendingOrder = disk.PendingOrder
	cfg, err := sanitizeFeihuConfig(disk.feihuConfig)
	if err != nil {
		return err
	}
	return rs.configureLocked(g, cfg, false)
}

// Keep environment overrides out of the persistent file. Replace the whole
// session when settings change, so a late login cannot repopulate a new cache.
func (rs *replenishState) configureLocked(g *gateway, cfg feihuConfig, persist bool) error {
	bases := cfg.Bases
	if raw, ok := os.LookupEnv("FEIHU_SMS_BASE"); ok && strings.TrimSpace(raw) != "" {
		var err error
		bases, err = validateFeihuBases(strings.Split(raw, ","))
		if err != nil {
			return errors.New("invalid FEIHU_SMS_BASE")
		}
	}
	if persist {
		if err := atomicSave(rs.path(g), feihuDiskConfig{cfg, rs.status.PendingOrder}); err != nil {
			return errors.New("无法保存飞狐配置")
		}
	}
	fc := newFeihuClient()
	fc.owner = g
	fc.bases = append([]string(nil), bases...)
	fc.pid = cfg.ProjectID
	fc.phoneMode = cfg.PhoneMode
	fc.connectCode = cfg.ConnectCode
	fc.cardType = cfg.CardType
	fc.isp = cfg.ISP
	fc.includeHK = cfg.IncludeHK
	rs.fc.httpClient.CloseIdleConnections()
	rs.cfg, rs.fc, rs.configErr = cfg, fc, nil
	rs.status.MaxAttempts = cfg.MaxAttempts
	return nil
}

func (rs *replenishState) savePendingLocked(g *gateway, pending *feihuPendingOrder) error {
	if err := atomicSave(rs.path(g), feihuDiskConfig{rs.cfg, pending}); err != nil {
		return localFailure(503, "order_storage", "无法保存飞狐订单状态，请检查数据目录")
	}
	rs.status.PendingOrder = pending
	return nil
}

func (rs *replenishState) verifyOrder(g *gateway, reference string) error {
	rs.mu.Lock()
	pending := rs.status.PendingOrder
	if rs.status.Running || pending == nil || reference == "" || reference != pending.Reference {
		rs.mu.Unlock()
		return errors.New("请停止补号并核实待确认订单编号")
	}
	err := rs.savePendingLocked(g, nil)
	if err == nil {
		rs.appendLogLocked(replenishLogEntry{OK: true, Reason: "已人工核实取号结果：" + reference})
	}
	rs.mu.Unlock()
	if err == nil {
		g.audit(obj{"event": "feihu_order_verified", "reference": reference})
	}
	return err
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
	if c.ReplenishIntervalMinutes < 0 {
		c.ReplenishIntervalMinutes = 0
	}
	if c.ReplenishIntervalMinutes > 1440 {
		c.ReplenishIntervalMinutes = 1440
	}
	if c.PhoneMode < 0 || c.PhoneMode > 3 {
		c.PhoneMode = 0
	}
	c.ConnectCode = strings.TrimSpace(c.ConnectCode)
	c.CardType = strings.TrimSpace(c.CardType)
	if c.CardType != "" && c.CardType != "1" && c.CardType != "2" {
		c.CardType = ""
	}
	c.ISP = strings.TrimSpace(c.ISP)
	switch c.ISP {
	case "", "1", "2", "3", "4", "5", "hk":
	default:
		c.ISP = ""
	}
	c.User = strings.TrimSpace(c.User)
	c.Pass = strings.TrimSpace(c.Pass)
	return c, nil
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
	user, pass, enabled := rs.credentialsLocked()
	cfg.Enabled = enabled
	cfg.Bases = rs.fc.bases
	configError := rs.configErr != nil
	st.Logs = append([]replenishLogEntry{}, st.Logs...)
	maxLogs := rs.logCapLocked()
	now := rs.now().Unix()
	rs.mu.Unlock()
	if st.NextRetryAt > 0 && now >= st.NextRetryAt {
		st.NextRetryAt = 0
	}
	if cfg.ReplenishIntervalMinutes > 0 && st.LastResult == "ok" && st.LastRunAt > 0 {
		until := st.LastRunAt + int64(cfg.ReplenishIntervalMinutes)*60
		if until > st.NextAutoAt {
			st.NextAutoAt = until
		}
	}
	if st.NextAutoAt > 0 && now >= st.NextAutoAt {
		st.NextAutoAt = 0
	}
	proxies := []obj{}
	g.mu.Lock()
	stopped := g.cfg.Config.Stop
	for _, p := range g.cfg.Slots {
		proxies = append(proxies, obj{"id": p.ID, "name": p.Name, "enabled": p.Enabled, "url": maskProxyDisplay(p.URL)})
	}
	usable, dispatchable := g.replenishAccountCountsLocked(now)
	g.mu.Unlock()
	return obj{
		"ok": true,
		"feihu": obj{
			"enabled":                    cfg.Enabled,
			"configured":                 user != "" && pass != "",
			"config_error":               configError,
			"bases_from_env":             strings.TrimSpace(os.Getenv("FEIHU_SMS_BASE")) != "",
			"user":                       maskFeihuSecret(user),
			"pass":                       strings.Repeat("*", min(len(pass), 8)),
			"project_id":                 rs.pidValue(),
			"bases":                      cfg.Bases,
			"auto_replenish":             cfg.AutoReplenish,
			"min_accounts":               cfg.MinAccounts,
			"max_attempts":               cfg.MaxAttempts,
			"retry_interval_minutes":     cfg.RetryIntervalMinutes,
			"replenish_interval_minutes": cfg.ReplenishIntervalMinutes,
			"proxy_slot":                 cfg.ProxySlot,
			"phone_mode":                 cfg.PhoneMode,
			"connect_code":               cfg.ConnectCode,
			"card_type":                  cfg.CardType,
			"isp":                        cfg.ISP,
			"include_hk":                 cfg.IncludeHK,
		},
		"log_max_entries":       maxLogs,
		"outbound_stopped":      stopped,
		"proxies":               proxies,
		"status":                st,
		"browser":               detectBrowserInfo(),
		"usable_accounts":       usable,
		"dispatchable_accounts": dispatchable,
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
	usable, _ := g.replenishAccountCountsLocked(time.Now().Unix())
	return usable
}

func (g *gateway) replenishAccountCountsLocked(now int64) (usable, dispatchable int) {
	enabled := make(map[string]bool, len(g.cfg.Slots))
	for _, slot := range g.cfg.Slots {
		enabled[slot.ID] = slot.Enabled
	}
	for _, acct := range g.accounts {
		if acct.Disabled || acct.storageError || acct.Hold != "" || acct.Slot != "" && !enabled[acct.Slot] {
			continue
		}
		if acct.Until > now && acct.Until > acct.RateUntil {
			continue
		}
		usable++
		if acct.RateUntil <= now && acct.recovery == nil {
			dispatchable++
		}
	}
	return usable, dispatchable
}

// updateFeihuSettings applies PATCH-like updates from the admin panel.
func (g *gateway) updateFeihuSettings(m obj) error {
	if reference, ok := m["verified_order"].(string); ok && len(m) == 1 {
		return g.feihuState().verifyOrder(g, reference)
	}
	if err := checkKeys(m, feihuKeys, "feihu."); err != nil {
		return err
	}
	var patch feihuConfig
	if decode(encode(m), &patch) != nil {
		return errors.New("飞狐配置字段类型错误")
	}
	for k, v := range m {
		if v == nil {
			return fmt.Errorf("feihu.%s must not be null", k)
		}
	}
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
	if raw, ok := m["bases"]; ok && strings.TrimSpace(os.Getenv("FEIHU_SMS_BASE")) == "" {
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
	if v, ok := m["replenish_interval_minutes"]; ok {
		n := int(number(v))
		if n < 0 || n > 1440 {
			return errors.New("补号间隔时间需为 0–1440 分钟")
		}
		next.ReplenishIntervalMinutes = n
	}
	if v, ok := m["proxy_slot"].(string); ok {
		next.ProxySlot = strings.TrimSpace(v)
	}
	if v, ok := m["phone_mode"]; ok {
		n := int(number(v))
		if n < 0 || n > 3 {
			return errors.New("取号模式需为 0–3")
		}
		next.PhoneMode = n
	}
	if v, ok := m["connect_code"].(string); ok {
		next.ConnectCode = strings.TrimSpace(v)
	}
	if v, ok := m["card_type"].(string); ok {
		ct := strings.TrimSpace(v)
		if ct != "" && ct != "1" && ct != "2" {
			return errors.New("卡类型仅支持 留空 / 1(实卡) / 2(虚卡)")
		}
		next.CardType = ct
	}
	if v, ok := m["isp"].(string); ok {
		isp := strings.TrimSpace(v)
		switch isp {
		case "", "1", "2", "3", "4", "5", "hk":
			next.ISP = isp
		default:
			return errors.New("运营商仅支持 留空 / 1-5 / hk")
		}
	}
	if v, ok := m["include_hk"].(bool); ok {
		next.IncludeHK = v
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
	if rs.status.Running && next.Enabled && (!rs.automatic || next.AutoReplenish) {
		return errors.New("请先停止当前任务再修改飞狐配置")
	}
	if err := rs.configureLocked(g, next, true); err != nil {
		return err
	}
	if rs.status.Running && rs.cancel != nil {
		rs.cancel()
	}
	return nil
}

func (rs *replenishState) credentialsLocked() (user, pass string, enabled bool) {
	if rs.configErr != nil {
		return "", "", false
	}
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
	counts := map[string]int{}
	for _, acct := range g.accounts {
		if !acct.Disabled {
			counts[acct.Slot]++
		}
	}
	if pref != "" {
		for _, p := range g.cfg.Slots {
			if p.ID == pref {
				if !p.Enabled {
					return "", "", fmt.Errorf("指定代理 %s 已停用", pref)
				}
				if p.Max > 0 && counts[p.ID] >= p.Max {
					return "", "", fmt.Errorf("指定代理 %s 容量已满", pref)
				}
				// Use the slot-seeded expansion so the browser bridge exits on the
				// exact same URL as clientLocked(slotID) used for send_sms.
				u, uerr := parseExpandedProxyURL(p.URL, p.ID)
				if uerr != nil {
					return "", "", errors.New("代理模板地址无效")
				}
				return p.ID, u.String(), nil
			}
		}
		return "", "", fmt.Errorf("指定代理 %s 不存在", pref)
	}
	// Auto pick: enabled slot with fewest active accounts (matching gateway scheduling).
	best := ""
	bestCount := 1 << 30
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
			u, uerr := parseExpandedProxyURL(p.URL, p.ID)
			if uerr != nil {
				return "", "", errors.New("代理模板地址无效")
			}
			return p.ID, u.String(), nil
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
	// Only the classification can reach logs. Never retain reflected SMS data.
	if isDailyLimitError(errors.New(code + " " + msg)) {
		return errors.New("触发号码天级流控")
	}
	return fail(max(400, resp.StatusCode), "sms_failed", "短信发送失败")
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

func isReplenishOrderRetryable(err error) bool {
	return errors.Is(err, errNoPhoneAvailable) && !errors.Is(err, errOrderUnknown)
}

func (g *gateway) checkReplenishStorage() error {
	probe, err := os.CreateTemp(filepath.Join(g.dir, "raccoon"), ".replenish-")
	if err == nil {
		_, err = probe.WriteString("{}")
		closeErr := probe.Close()
		removeErr := os.Remove(probe.Name())
		err = errors.Join(err, closeErr, removeErr)
	}
	if err != nil {
		return localFailure(503, "account_storage", "账号目录不可写，请检查数据目录和磁盘空间")
	}
	return nil
}

func (g *gateway) acquireReplenishOrder(ctx context.Context, fc *feihuClient, user, pass string, pid int, remaining *int) (*feihuOrder, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := g.checkReplenishStorage(); err != nil {
		return nil, err
	}
	rs := g.feihuState()
	rs.mu.Lock()
	if rs.status.PendingOrder != nil {
		rs.mu.Unlock()
		return nil, fmt.Errorf("%w，请先核实上次取号结果", errOrderUnknown)
	}
	pending := feihuPendingOrder{Reference: nonce(12), CreatedAt: rs.now().Unix(), ProjectID: pid}
	err := rs.savePendingLocked(g, &pending)
	rs.mu.Unlock()
	if err != nil {
		return nil, err
	}
	(*remaining)--
	order, err := fc.startOrder(ctx, user, pass, pid)
	uncertain := errors.Is(err, errOrderUnknown) || errors.Is(err, errOrderInterrupted)
	rs.mu.Lock()
	var saveErr error
	if uncertain {
		message := "取号结果待人工核实，核对编号：" + pending.Reference
		if order != nil && order.OrderID != "" {
			updated := pending
			updated.OrderID = order.OrderID
			message += "，飞狐订单号：" + strconv.Quote(updated.OrderID)
			saveErr = rs.savePendingLocked(g, &updated)
		}
		rs.appendLogLocked(replenishLogEntry{Reason: message})
		err = fmt.Errorf("%w；%s", err, message)
	} else {
		if err != nil {
			(*remaining)++
		}
		saveErr = rs.savePendingLocked(g, nil)
	}
	rs.mu.Unlock()
	if saveErr != nil || err != nil {
		if order != nil {
			fc.releaseOrder(ctx, user, pass, order.OrderID)
		}
		return nil, errors.Join(err, saveErr)
	}
	return order, nil
}

// --- Single replenishment round ---

func (g *gateway) runReplenishAttempt(ctx context.Context, remaining *int, onPhase func(string), session ...browserDriver) (string, string, error) {
	rs := g.feihuState()
	rs.mu.Lock()
	user, pass, enabled := rs.credentialsLocked()
	fc := rs.fc
	runBrowser := rs.browserRunner
	rs.mu.Unlock()
	if runBrowser == nil {
		runBrowser = g.runBrowserSession
	}
	if ctx.Err() != nil {
		return "", "", ctx.Err()
	}
	if !enabled || user == "" || pass == "" {
		return "", "", errors.New("飞狐接码未启用或未配置 API 账号密码")
	}
	slotID, proxyURL, err := g.resolveReplenishProxy("")
	if err != nil {
		return "", "", localFailure(503, "proxy_capacity", err.Error())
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
	rt := route{client: client, slot: slotID, ua: randomElectronUA()}

	var savedUID, usedMasked string
	maxSwitch := *remaining
	if maxSwitch <= 0 {
		return "", "", errors.New("本轮换号次数已用尽")
	}
	acquire := func() (*feihuOrder, error) {
		if slotID != "" && *remaining < maxSwitch {
			if _, _, err := g.resolveReplenishProxy(slotID); err != nil {
				return nil, localFailure(503, "proxy_capacity", err.Error())
			}
		}
		pid := rs.pidValue()
		onPhase(fmt.Sprintf("正在从飞狐取号（项目 %d）…", pid))
		return g.acquireReplenishOrder(ctx, fc, user, pass, pid, remaining)
	}
	order, err := acquire()
	if err != nil {
		return "", "", err
	}
	released := false
	release := func() {
		if !released {
			released = true
			fc.releaseOrder(ctx, user, pass, order.OrderID)
		}
	}
	defer release()
	if ctx.Err() != nil {
		return "", "", ctx.Err()
	}
	useDriver := func(bd browserDriver) error {
		var lastInner error
		for sw := 0; sw < maxSwitch; sw++ {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if sw > 0 {
				next, err := acquire()
				if err != nil {
					return err
				}
				order, released = next, false
			}
			masked := maskPhone(order.Phone)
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
			code, perr := fc.waitFeihuCode(ctx, user, pass, order.OrderID, onPhase)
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
				var p *problem
				if !errors.As(lerr, &p) {
					return localFailure(503, "account_storage", "短信登录后保存账号失败："+lerr.Error())
				}
				if p.Local || p.Status == 429 || restricted(p.Code) {
					return lerr
				}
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
	}
	if len(session) != 0 && session[0] != nil {
		err = useDriver(session[0])
	} else {
		err = runBrowser(ctx, proxyURL, useDriver)
	}
	if err != nil {
		return "", "", err
	}
	if savedUID != "" && !g.config().Stop {
		g.mu.Lock()
		a := g.accounts[savedUID]
		g.mu.Unlock()
		if a != nil {
			onPhase("正在查询账号 " + savedUID + " 可用积分…")
			_, _ = g.balance(ctx, a)
		}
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

func (fc *feihuClient) waitFeihuCode(ctx context.Context, user, pass, orderID string, onPhase func(string)) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 130*time.Second)
	defer cancel()
	for {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		res, err := fc.pollMessage(ctx, user, pass, orderID)
		if err != nil {
			var p *problem
			if errors.As(err, &p) || ctx.Err() != nil {
				return "", err
			}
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
	rs.mu.Lock()
	c := g.config()
	if c.Stop || isAuto && (!c.Enabled || !rs.cfg.AutoReplenish) {
		rs.mu.Unlock()
		return localFailure(503, "outbound_stopped", "出站或自动任务已暂停")
	}
	user, pass, enabled := rs.credentialsLocked()
	if !enabled || user == "" || pass == "" {
		rs.mu.Unlock()
		return errors.New("请先在「自动补号」页面启用并配置飞狐 API 账号与密码")
	}
	if rs.status.Running {
		rs.mu.Unlock()
		return errors.New("已有补号任务正在进行中")
	}
	if rs.status.PendingOrder != nil {
		rs.mu.Unlock()
		return fmt.Errorf("%w，请先核实上次取号结果", errOrderUnknown)
	}
	rs.status.Running = true
	rs.status.Phase = "running"
	rs.status.Message = "开始补号（" + trigger + "）"
	rs.status.Attempt = 0
	rs.status.NoPhoneWaits = 0
	rs.status.NextRetryAt = 0
	rs.status.LastError = ""
	rs.appendLogLocked(replenishLogEntry{Time: rs.now().Unix(), OK: true, Reason: "任务启动：" + trigger, Kind: "log"})
	ctx, cancel := context.WithTimeout(context.Background(), replenishRoundTimeout)
	rs.automatic = isAuto
	if isAuto {
		ctx = context.WithValue(ctx, backgroundKey{}, true)
	}
	rs.cancel = cancel
	maxAttempts := rs.cfg.MaxAttempts
	retryMin := rs.cfg.RetryIntervalMinutes
	replenishMin := rs.cfg.ReplenishIntervalMinutes
	suppliedSession := rs.browserRunner
	rs.mu.Unlock()

	uid, phone := "", ""
	runRound := func(driver browserDriver) error {
		var lastErr error
		remaining := replenishmentMaxOrders
		for attempt := 1; remaining > 0; {
			if ctx.Err() != nil {
				if lastErr == nil || !isReplenishOrderRetryable(lastErr) {
					lastErr = errors.New("任务已取消")
				}
				break
			}
			attemptLabel := fmt.Sprintf("第 %d/%d 次", attempt, maxAttempts)
			rs.mu.Lock()
			rs.status.Attempt = attempt
			rs.status.MaxAttempts = maxAttempts
			if attempt > 1 {
				rs.appendLogLocked(replenishLogEntry{Time: rs.now().Unix(), OK: true, Reason: "开始" + attemptLabel + "…"})
			}
			rs.mu.Unlock()

			var err error
			uid, phone, err = g.runReplenishAttempt(ctx, &remaining, func(p string) {
				rs.mu.Lock()
				if rs.status.Running {
					msg := fmt.Sprintf("[%s] %s", attemptLabel, p)
					rs.status.Message = msg
					rs.appendLogLocked(replenishLogEntry{Time: rs.now().Unix(), OK: true, Reason: msg})
				}
				rs.mu.Unlock()
			}, driver)
			if err == nil {
				return nil
			}
			lastErr = err
			log.Printf("[feihu-replenish] %s failed", attemptLabel)
			rs.mu.Lock()
			if rs.status.Running {
				failMsg := fmt.Sprintf("[%s] 失败：%s", attemptLabel, err.Error())
				rs.status.Message = failMsg
				rs.appendLogLocked(replenishLogEntry{OK: false, Reason: failMsg, Kind: "log"})
			}
			rs.mu.Unlock()
			if errors.Is(err, errOrderUnknown) || errors.Is(err, errFeihuRejected) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				break
			}
			var issue *problem
			if errors.As(err, &issue) && (issue.Local || issue.Status == 429 || restricted(issue.Code)) {
				break
			}
			if isReplenishOrderRetryable(err) {
				rs.mu.Lock()
				rs.status.NoPhoneWaits++
				msg := fmt.Sprintf("第 %d 次等待号码：%s，1 分钟后自动重试（最长 1 小时）", rs.status.NoPhoneWaits, err.Error())
				rs.status.Message = msg
				rs.status.NextRetryAt = rs.now().Add(replenishOrderRetryInterval).Unix()
				rs.appendLogLocked(replenishLogEntry{OK: true, Reason: msg, Kind: "log"})
				rs.mu.Unlock()
				rs.sleep(ctx, replenishOrderRetryInterval)
				rs.mu.Lock()
				rs.status.NextRetryAt = 0
				rs.mu.Unlock()
				continue
			}
			if attempt >= maxAttempts {
				break
			}
			attempt++
		}
		return lastErr
	}
	go func() {
		defer cancel()
		var lastErr error
		if suppliedSession == nil {
			lastErr = runRound(nil)
		} else if _, proxy, err := g.resolveReplenishProxy(""); err != nil {
			lastErr = err
		} else {
			lastErr = suppliedSession(ctx, proxy, runRound)
		}

		rs.mu.Lock()
		rs.status.Running = false
		rs.status.NextRetryAt = 0
		rs.cancel = nil
		if errors.Is(ctx.Err(), context.Canceled) {
			lastErr = ctx.Err()
		} else if lastErr != nil && ctx.Err() != nil && !isReplenishOrderRetryable(lastErr) {
			lastErr = ctx.Err()
		}
		now := rs.now()
		rs.status.LastRunAt = now.Unix()
		if lastErr == nil {
			rs.status.Phase = "ok"
			rs.status.Message = fmt.Sprintf("补号成功，账号 %s 已加入账号池", uid)
			rs.status.LastUID = uid
			rs.status.LastResult = "ok"
			rs.status.LastError = ""
			if replenishMin > 0 {
				rs.status.NextAutoAt = now.Add(time.Duration(replenishMin) * time.Minute).Unix()
			} else {
				rs.status.NextAutoAt = 0
			}
			rs.appendLogLocked(replenishLogEntry{OK: true, UID: uid, Phone: phone, Reason: "补号成功", Kind: "summary"})
		} else {
			msg := lastErr.Error()
			if isReplenishOrderRetryable(lastErr) && errors.Is(ctx.Err(), context.DeadlineExceeded) {
				msg = "1 小时内仍未获取到号码，本轮已结束，自动补号保持开启"
			}
			if errors.Is(lastErr, context.Canceled) {
				msg = "任务已取消"
			} else if errors.Is(lastErr, context.DeadlineExceeded) {
				msg = "任务已超时"
			}
			rs.status.Phase = "failed"
			rs.status.Message = msg
			rs.status.LastResult = "failed"
			rs.status.LastError = msg
			rs.status.NextAutoAt = 0
			if isAuto && rs.status.PendingOrder == nil {
				rs.status.NextRetryAt = now.Add(time.Duration(retryMin) * time.Minute).Unix()
			}
			rs.appendLogLocked(replenishLogEntry{OK: false, Phone: phone, Reason: msg, Kind: "summary"})
		}
		rs.appendLogLocked(replenishLogEntry{OK: lastErr == nil, Reason: rs.status.Message, Kind: "log"})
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

// feihuSchedulerLoop checks the available account count.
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
	autoOn := rs.cfg.AutoReplenish && rs.cfg.Enabled && rs.status.PendingOrder == nil
	minAcc := rs.cfg.MinAccounts
	nextRetry := rs.status.NextRetryAt
	nextAuto := rs.status.NextAutoAt
	replenishMin := rs.cfg.ReplenishIntervalMinutes
	lastRun := rs.status.LastRunAt
	lastResult := rs.status.LastResult
	running := rs.status.Running
	now := rs.now().Unix()
	rs.mu.Unlock()
	if !autoOn || minAcc <= 0 || running {
		return
	}
	if nextRetry > 0 && now < nextRetry {
		return
	}
	if nextAuto > 0 && now < nextAuto {
		return
	}
	if replenishMin > 0 && lastResult == "ok" && lastRun > 0 && now < lastRun+int64(replenishMin)*60 {
		return
	}
	if g.usableAccountCount() < minAcc {
		if c := g.config(); c.Stop || !c.Enabled {
			return
		}
		_ = g.startReplenish("自动检测可用账号不足", true)
	}
}
