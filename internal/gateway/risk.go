package gateway

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func restricted(code string) bool {
	return code == "200108" || code == "200109" || code == "200114" || code == "policy_block"
}
func classifyText(status int, text string) *problem {
	if restricted(strings.TrimSpace(text)) {
		return fail(403, strings.TrimSpace(text), "上游明确限制账号使用，需人工确认")
	}
	return classify(status, obj{"message": text})
}
func classify(status int, m obj) *problem {
	e := object(m["error"])
	// Never scan generated model content for error strings.
	if status >= 200 && status < 300 && m["error"] == nil && (str(m["code"]) == "" || str(m["code"]) == "0") && m["type"] != "error" {
		if m["choices"] != nil || m["content"] != nil || m["data"] != nil || m["message"] == nil {
			return nil
		}
		if _, ok := m["message"].(string); !ok {
			return nil
		}
		if !restrictedMessage(str(m["message"])) {
			return nil
		}
	}
	code := first(e, "code", "type")
	if code == "" {
		code = first(m, "code", "type")
	}
	msg := first(e, "message", "msg", "details")
	if msg == "" {
		msg = first(m, "message", "msg", "details")
	}
	if v, ok := m["error"].(string); ok {
		msg = v
	}
	for _, v := range []string{"200108", "200109", "200114"} {
		if code == v || str(m["code"]) == v || strings.Contains(msg, "["+v+"]") || strings.TrimSpace(msg) == v {
			return fail(403, v, "上游限制了账号或模型服务，已暂停并等待人工确认")
		}
	}
	if restrictedMessage(msg) {
		return fail(403, "policy_block", "上游明确限制账号使用，需人工确认")
	}
	switch code {
	case "200103", "200113", "rate_limit_error", "limiter_request_error":
		return fail(429, code, "upstream rate limit")
	case "200001", "200003", "200009":
		return fail(401, code, "upstream authorization failed")
	case "200901", "200902", "200903", "200904", "200905":
		return fail(502, code, "upstream service unavailable")
	case "1000007", "14018":
		return fail(402, code, "insufficient credits")
	}
	switch {
	case status == 429:
		return fail(429, "rate_limit", "upstream rate limit")
	case status == 401:
		return fail(401, "auth", "upstream authorization failed")
	case status == 402 || strings.Contains(msg, "额度不足") || strings.Contains(msg, "积分不足") || strings.Contains(strings.ToLower(msg), "insufficient credit"):
		return fail(402, "credits", "insufficient credits")
	case status == 403:
		return fail(403, "permission_denied", "upstream permission denied")
	}
	if status < 400 || status > 599 {
		status = 502
	}
	// Unknown upstream values can contain reflected prompts or credentials.
	return fail(status, "upstream_error", "upstream request failed")
}
func restrictedMessage(msg string) bool {
	if strings.Contains(msg, "未检测到") || strings.Contains(msg, "未被限制") || strings.Contains(msg, "没有检测到") || strings.Contains(msg, "不存在异常") {
		return false
	}
	lower := strings.ToLower(msg)
	return restricted(strings.TrimSpace(msg)) || strings.Contains(msg, "无权访问模型服务") ||
		strings.Contains(msg, "异常调用行为") && strings.Contains(msg, "限制使用") ||
		strings.Contains(msg, "账号已被临时限制") || strings.Contains(msg, "账号已被封禁") ||
		strings.Contains(lower, "account has been suspended") || strings.Contains(lower, "account is temporarily restricted") ||
		strings.Contains(msg, "[200109]") || strings.Contains(msg, "[200108]") || strings.Contains(msg, "[200114]")
}
func applyRetryAfter(resp *http.Response, p *problem) {
	if p == nil || p.Status != 429 {
		return
	}
	s := strings.TrimSpace(resp.Header.Get("Retry-After"))
	if n, e := strconv.ParseInt(s, 10, 64); e == nil && n >= 0 {
		p.Wait = min(n, 253402300799-time.Now().Unix())
	} else if t, e := http.ParseTime(s); e == nil {
		p.Wait = max(1, t.Unix()-time.Now().Unix())
	}
}
func (g *gateway) penalize(a *account, p *problem) {
	if p == nil || p.Handled || p.Local || p.Status == 499 || p.Code == "changed" {
		return
	}
	p.Handled = true
	if restricted(p.Code) {
		g.budgetMu.Lock()
		defer g.budgetMu.Unlock()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.accounts[a.UID] != a || p.Status == 401 && p.authVersion != 0 && p.authVersion != a.version {
		return
	}
	c := g.cfg.Config
	d := a.Account
	now := time.Now()
	event := "error"
	defer func() {
		g.audit(obj{"event": event, "account": a.UID, "status": p.Status, "code": p.Code, "retry_after": p.Wait})
	}()
	if d.Hold == "review" {
		return
	}
	d.Failures++
	factor := 1 << min(d.Failures-1, 8)
	switch {
	case restricted(p.Code):
		d.Hold = "review"
		lock := g.countLocked(a.UID, now)
		lock.Review, lock.Since = p.Code, now.Unix()
		g.persistLimitsLocked()
		event = "review"
		for t := range g.outbound {
			if t.a == a {
				t.cancel()
			}
		}
		if c.Webhook != "" && now.Sub(a.alertAt) > seconds(c.Dedup) {
			a.alertAt = now
			go g.alert(c, a.UID, p.Code)
		}
	case p.Status == 429:
		if p.Wait <= 0 {
			p.Wait = int64(max(1, min(c.SoftMax, c.Soft*factor)))
		}
		d.RateUntil = max(d.RateUntil, now.Unix()+p.Wait+1)
		d.Until = max(d.Until, d.RateUntil)
		event = "limited"
	case p.Status == 401:
		d.Hold = "login"
		event = "login"
	case p.Status == 402:
		d.Hold = "credits"
		event = "credits"
	case p.Status >= 500:
		if d.Failures >= c.Threshold {
			d.Until = max(d.Until, now.Unix()+int64(c.Err))
		}
	default:
		return
	}
	if a.Hold == "" || d.Hold != a.Hold {
		d.Reason = p.Code
		d.HeldAt = now.Unix()
	}
	if err := g.saveLocked(a, d); err != nil {
		a.Account = d
		event = "storage_error"
	}
}
func (g *gateway) recoverLocked(a *account, m obj) error {
	if m["confirm"] != true || a.Hold != "review" {
		return errors.New("需要明确确认已核实上游限制解除")
	}
	if a.busy > 0 || a.active > 0 {
		return errors.New("仍有请求处理中")
	}
	d := a.Account
	lock := g.countLocked(a.UID, time.Now())
	lock.Review, lock.Since = "", 0
	if !g.persistLimitsLocked() {
		lock.Review, lock.Since = d.Reason, d.HeldAt
		return errors.New("cannot persist review status")
	}
	d.Hold, d.Reason, d.HeldAt, d.Until, d.Failures = "", "", 0, d.RateUntil, 0
	if err := g.saveLocked(a, d); err != nil {
		lock.Review, lock.Since = a.Reason, a.HeldAt
		g.persistLimitsLocked()
		return err
	}
	g.audit(obj{"event": "recovered", "account": a.UID, "code": "manual"})
	return nil
}
