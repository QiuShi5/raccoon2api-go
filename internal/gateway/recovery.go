package gateway

import (
	"context"
	"strings"
	"time"
)

const (
	defaultRecoveryInterval    = 300
	defaultCreditProbeInterval = 1800
	defaultRecoveryAttempts    = 3
)

func (cfg Config) recoveryPolicy() (interval, creditInterval, attempts int) {
	interval, creditInterval, attempts = cfg.RecoveryIntervalSeconds, cfg.CreditProbeIntervalSeconds, cfg.RecoveryMaxAuthAttempts
	if interval == 0 {
		interval = defaultRecoveryInterval
	}
	if creditInterval == 0 {
		creditInterval = defaultCreditProbeInterval
	}
	if attempts == 0 {
		attempts = defaultRecoveryAttempts
	}
	return
}

var permanentAuthCodes = []string{"200001", "200003", "200009", "invalid_refresh", "session_capped"}

func permanentAuth(reason string) bool {
	reason = strings.ToLower(reason)
	for _, code := range permanentAuthCodes {
		if strings.Contains(reason, code) {
			return true
		}
	}
	return false
}

type recoveryKey struct{}

type recoveryRun struct {
	version       uint64
	hold          string
	manual        bool
	authAttempted bool
}

func recoveryFrom(ctx context.Context) *recoveryRun {
	run, _ := ctx.Value(recoveryKey{}).(*recoveryRun)
	return run
}

func (acct *account) recoveryBlock(cfg Config, now int64, run *recoveryRun, rotating bool) *problem {
	switch {
	case cfg.Stop:
		return localFailure(503, "outbound_stopped", "所有出站请求已停止")
	case !cfg.Enabled || acct.Disabled || acct.TasksOff || run != nil && !run.manual && !cfg.AutoRecoveryEnabled:
		return localFailure(503, "paused", "账号或任务已暂停")
	case acct.Hold == "review" || restricted(acct.Reason):
		return localFailure(403, "review_required", "账号需管理员确认恢复")
	case acct.recovery != run || acct.busy > 0 || acct.active > 0:
		return localFailure(409, "account_busy", "账号使用中")
	case run != nil && (acct.version != run.version || acct.Hold != run.hold || acct.storageError):
		return localFailure(409, "changed", "账号已变更")
	case acct.Reason == "refresh_uncertain" || acct.pending != "" && !(rotating && run != nil && acct.pending == digest(acct.Refresh)):
		return localFailure(403, "refresh_uncertain", "上次续期结果未知，请重新授权")
	case acct.Hold == "login" && (acct.Refresh == "" || permanentAuth(acct.Reason)):
		return localFailure(403, "login_required", "账号需要重新授权")
	case acct.Until > now || acct.RateUntil > now:
		return localFailure(409, "cooldown", "账号冷却中")
	}
	return nil
}

func (acct *account) probeIssue(cfg Config, now int64, manual bool) *problem {
	if !manual && (!cfg.AutoRecoveryEnabled || !acct.storageError && now < acct.nextRecoveryAt) {
		return localFailure(409, "not_due", "尚未到探测时间")
	}
	if issue := acct.recoveryBlock(cfg, now, nil, false); issue != nil || acct.storageError {
		return issue
	}
	switch acct.Hold {
	case "credits":
		return nil
	case "login":
		_, _, attempts := cfg.recoveryPolicy()
		if acct.recoveryAttempts >= attempts {
			return localFailure(403, "recovery_exhausted", "已达到续期尝试上限，请重新授权")
		}
		return nil
	case "":
		if acct.Failures > 0 || acct.Reason != "" {
			return nil
		}
	}
	return localFailure(409, "not_recoverable", "账号无需探测恢复")
}

func (acct *account) outboundBlock(ctx context.Context, cfg Config, now int64, kind string) *problem {
	if run := recoveryFrom(ctx); run != nil {
		return acct.recoveryBlock(cfg, now, run, kind == "refresh")
	}
	return acct.blocked(now, ctx.Value(creditCheckKey{}) == true)
}

func nextCreditProbe(now time.Time, interval, attempts int) int64 {
	local := now.In(beijing)
	grant := time.Date(local.Year(), local.Month(), local.Day(), 8, 5, 0, 0, beijing)
	if !local.Before(grant) {
		grant = grant.AddDate(0, 0, 1)
	}
	delay := int64(interval) << min(attempts, 10)
	return min(grant.Unix(), now.Unix()+delay)
}

func (acct *account) recoveryFailed(cfg Config, now time.Time, code string) {
	interval, creditInterval, limit := cfg.recoveryPolicy()
	attempt := acct.recoveryAttempts
	acct.recoveryAttempts++
	acct.lastRecoveryReason = code
	switch {
	case acct.pending != "" || acct.Hold == "review" || acct.Hold == "login" && (permanentAuth(acct.Reason) || acct.recoveryAttempts >= limit):
		acct.nextRecoveryAt = 0
	case acct.Hold == "credits":
		acct.nextRecoveryAt = nextCreditProbe(now, creditInterval, attempt)
	case acct.Hold == "login":
		delay := min(int64(cfg.AuthMax), int64(cfg.Auth)<<min(attempt, 10))
		acct.nextRecoveryAt = now.Unix() + max(1, delay)
	default:
		acct.nextRecoveryAt = now.Unix() + int64(interval)
	}
}

func (g *gateway) recoveredLocked(acct *account, code string) {
	acct.lastRecoveredAt, acct.lastRecoveryReason = time.Now().Unix(), code
	g.mu.Unlock()
	defer g.mu.Lock()
	g.audit(obj{"event": "recovered", "account": acct.UID, "code": code})
}

func (g *gateway) probeRecoverAccount(ctx context.Context, acct *account) *problem {
	return g.recoverAccount(ctx, acct, true)
}

func (g *gateway) recoverAccount(ctx context.Context, acct *account, manual bool) *problem {
	g.mu.Lock()
	cfg, now := g.cfg.Config, time.Now().Unix()
	if ctx.Err() != nil || g.accounts[acct.UID] != acct {
		g.mu.Unlock()
		return localFailure(409, "skipped", "已跳过探测")
	}
	if issue := acct.probeIssue(cfg, now, manual); issue != nil {
		g.mu.Unlock()
		return issue
	}
	if acct.storageError {
		defer g.mu.Unlock()
		if err := g.saveLocked(acct, acct.Account); err != nil {
			return localFailure(503, "account_storage", err.Error())
		}
		g.recoveredLocked(acct, "storage")
		return nil
	}
	run := &recoveryRun{version: acct.version, hold: acct.Hold, manual: manual}
	acct.recovery = run
	access := acct.Access
	g.mu.Unlock()

	ctx = context.WithValue(ctx, backgroundKey{}, true)
	ctx = context.WithValue(ctx, recoveryKey{}, run)
	var issue *problem
	if run.hold == "login" {
		issue = g.token(ctx, acct, access)
	}
	if issue == nil {
		_, issue = g.balanceForce(ctx, acct, true)
	}
	g.penalize(acct, issue)
	g.mu.Lock()
	defer g.mu.Unlock()
	acct.recovery = nil
	if g.accounts[acct.UID] != acct || acct.version != run.version {
		return localFailure(409, "changed", "账号已变更")
	}
	if issue != nil {
		countFailure := run.authAttempted || !issue.Local && issue.Status != 499
		if acct.Hold == run.hold && countFailure {
			acct.recoveryFailed(g.cfg.Config, time.Now(), issue.Code)
		}
		return issue
	}
	if acct.Hold == "credits" {
		return localFailure(402, "credits", "余额尚未超过保留积分")
	}
	return nil
}
