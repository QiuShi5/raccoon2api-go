package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Feihu (飞狐) SMS receiving platform client.
// Protocol reference: codearts2api src/modules/raccoon-auto-register/feihu-sms.service.ts
// - Envelope: {"code": 200, "msg": "OK", "data": ...}
// - GET /login?user&pass -> data.token (cached up to 24h, re-login on token failure)
// - GET /getPhone?token&pid -> data.{phone, order_id}
// - GET /getMessage?token&order_id -> data.{status, code, message} (throttled >= 10s)
// - GET /cancelRecv?token&order_id -> release number
// Multiple fallback base URLs are tried on connection failure ONLY; once a request
// was sent (timeout waiting for response), NEVER retry on another base to avoid
// duplicate orders / double charges.

var feihuDefaultBases = []string{
	"https://api.feihu2026.com/api/sms",
	"https://se.feihu2026.com/api/sms",
	"https://by.feihu2026.com/api/sms",
	"https://dx.feihu2026.com/api/sms",
	"https://lt.feihu2026.com/api/sms",
	"https://yd.feihu2026.com/api/sms",
	"https://hk.feihu2026.xyz/api/sms",
}

const feihuDefaultPID = 11825 // 办公小浣熊 (10499 = 商汤科技)
const feihuPollMinInterval = 10 * time.Second

type feihuOrder struct {
	OrderID  string
	Phone    string
	PID      int
	Created  time.Time
	Released bool
}

type feihuSMSResult struct {
	Status  int    `json:"status"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

type feihuClient struct {
	mu           sync.Mutex
	bases        []string
	pid          int
	token        string
	tokenAt      time.Time
	loginBusy    bool
	loginDone    chan struct{}
	pollState    map[string]feihuPollEntry
	timeout      time.Duration
	httpClient   *http.Client
	transportSet bool
}

type feihuPollEntry struct {
	at     time.Time
	result feihuSMSResult
}

func newFeihuClient() *feihuClient {
	return &feihuClient{
		bases:     append([]string(nil), feihuDefaultBases...),
		pid:       feihuDefaultPID,
		pollState: map[string]feihuPollEntry{},
		timeout:   20 * time.Second,
		httpClient: &http.Client{
			Timeout: 20 * time.Second,
			Transport: &http.Transport{
				Proxy:             http.ProxyFromEnvironment,
				MaxIdleConns:      16,
				IdleConnTimeout:   60 * time.Second,
				DisableKeepAlives: false,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func maskFeihuSecret(s string) string {
	r := []rune(s)
	if len(r) == 0 {
		return ""
	}
	if len(r) <= 4 {
		return strings.Repeat("*", len(r))
	}
	return string(r[:2]) + "***" + string(r[len(r)-2:])
}

func validateFeihuBases(bases []string) ([]string, error) {
	out := []string{}
	seen := map[string]bool{}
	for _, raw := range bases {
		b := strings.TrimRight(strings.TrimSpace(raw), "/")
		if b == "" {
			continue
		}
		u, err := url.Parse(b)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil {
			return nil, fmt.Errorf("无效的飞狐接口地址：%s", b)
		}
		if !seen[b] {
			seen[b] = true
			out = append(out, b)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("至少保留一个飞狐接口地址")
	}
	return out, nil
}

// isFeihuSentTimeout reports whether a request failed after being sent (ambiguous
// outcome) — in that case we must not retry on another base URL.
func isFeihuSentTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func (fc *feihuClient) get(ctx context.Context, base, path string, query url.Values) (map[string]any, error) {
	u, err := url.Parse(strings.TrimRight(base, "/") + path)
	if err != nil {
		return nil, err
	}
	u.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := fc.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	var body map[string]any
	if decode(raw, &body) != nil || body == nil {
		return nil, fmt.Errorf("飞狐接口响应不是 JSON（HTTP %d）", resp.StatusCode)
	}
	return body, nil
}

func (fc *feihuClient) requestFallback(ctx context.Context, path string, query url.Values) (map[string]any, error) {
	fc.mu.Lock()
	bases := append([]string(nil), fc.bases...)
	fc.mu.Unlock()
	if len(bases) == 0 {
		bases = append([]string(nil), feihuDefaultBases...)
	}
	var lastErr error
	for _, b := range bases {
		body, err := fc.get(ctx, b, path, query)
		if err == nil {
			return body, nil
		}
		lastErr = err
		if isFeihuSentTimeout(err) {
			return nil, fmt.Errorf("飞狐请求超时（%s），为避免重复操作已停止切换地址重发", path)
		}
	}
	if lastErr == nil {
		lastErr = errors.New("飞狐所有地址均不可用")
	}
	return nil, lastErr
}

func (fc *feihuClient) login(ctx context.Context, user, pass string) (string, error) {
	if strings.TrimSpace(user) == "" || strings.TrimSpace(pass) == "" {
		return "", errors.New("飞狐 API 账号或密码未配置")
	}
	for {
		fc.mu.Lock()
		if fc.token != "" && time.Since(fc.tokenAt) < 24*time.Hour {
			tk := fc.token
			fc.mu.Unlock()
			return tk, nil
		}
		if fc.loginBusy {
			done := fc.loginDone
			fc.mu.Unlock()
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-done:
				continue
			}
		}
		fc.loginBusy = true
		fc.loginDone = make(chan struct{})
		done := fc.loginDone
		fc.mu.Unlock()

		q := url.Values{"user": {user}, "pass": {pass}}
		body, err := fc.requestFallback(ctx, "/login", q)
		token := ""
		if err == nil {
			data := mapFromAny(body["data"])
			token, _ = data["token"].(string)
			if codeNum(body["code"]) != 200 || token == "" {
				err = fmt.Errorf("飞狐登录失败：%s", feihuMsg(body))
			}
		}

		fc.mu.Lock()
		if err == nil {
			fc.token = token
			fc.tokenAt = time.Now()
		}
		fc.loginBusy = false
		close(done)
		fc.mu.Unlock()
		if err != nil {
			return "", err
		}
		return token, nil
	}
}

func mapFromAny(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}
func codeNum(v any) int {
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	case json.Number:
		x, _ := n.Int64()
		return int(x)
	}
	return -1
}
func feihuMsg(body map[string]any) string {
	if s, ok := body["msg"].(string); ok && s != "" {
		return s
	}
	return fmt.Sprintf("code=%v", body["code"])
}

func (fc *feihuClient) authed(ctx context.Context, user, pass, path string, extra url.Values) (map[string]any, error) {
	for attempt := 0; attempt < 2; attempt++ {
		tk, err := fc.login(ctx, user, pass)
		if err != nil {
			return nil, err
		}
		q := url.Values{"token": {tk}}
		for k, v := range extra {
			q[k] = v
		}
		body, err := fc.requestFallback(ctx, path, q)
		if err != nil {
			return nil, err
		}
		code := codeNum(body["code"])
		msg := strings.ToLower(feihuMsg(body))
		if code == 401 || code == 403 || strings.Contains(msg, "token") {
			fc.mu.Lock()
			if fc.token == tk {
				fc.token = ""
				fc.tokenAt = time.Time{}
			}
			fc.mu.Unlock()
			continue
		}
		return body, nil
	}
	return nil, errors.New("飞狐 token 失效且重新登录后仍不可用")
}

func (fc *feihuClient) test(ctx context.Context, user, pass string) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	body, err := fc.authed(ctx, user, pass, "/userInfo", nil)
	if err != nil {
		return nil, err
	}
	if codeNum(body["code"]) != 200 {
		return nil, fmt.Errorf("飞狐查询账户失败：%s", feihuMsg(body))
	}
	d := mapFromAny(body["data"])
	return map[string]any{
		"balance":       numAny(d["money"]),
		"max_num":       numAny(d["max_num"]),
		"available_num": numAny(d["available_num"]),
	}, nil
}

func numAny(v any) float64 {
	return number(v)
}

func (fc *feihuClient) startOrder(ctx context.Context, user, pass string, pid int) (*feihuOrder, error) {
	fc.mu.Lock()
	if pid <= 0 {
		pid = fc.pid
	}
	fc.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	body, err := fc.authed(ctx, user, pass, "/getPhone", url.Values{"pid": {fmt.Sprint(pid)}})
	if err != nil {
		return nil, err
	}
	d := mapFromAny(body["data"])
	phone := str(d["phone"])
	orderID := str(d["order_id"])
	if codeNum(body["code"]) != 200 || phone == "" || orderID == "" {
		return nil, fmt.Errorf("飞狐取号失败：%s", feihuMsg(body))
	}
	return &feihuOrder{OrderID: orderID, Phone: phone, PID: pid, Created: time.Now()}, nil
}

func (fc *feihuClient) pollMessage(ctx context.Context, user, pass, orderID string) (feihuSMSResult, error) {
	if orderID == "" {
		return feihuSMSResult{}, errors.New("缺少订单号")
	}
	fc.mu.Lock()
	if cached, ok := fc.pollState[orderID]; ok && time.Since(cached.at) < feihuPollMinInterval {
		r := cached.result
		fc.mu.Unlock()
		return r, nil
	}
	fc.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	body, err := fc.authed(ctx, user, pass, "/getMessage", url.Values{"order_id": {orderID}})
	if err != nil {
		return feihuSMSResult{}, err
	}
	d := mapFromAny(body["data"])
	if codeNum(body["code"]) != 200 || d == nil {
		return feihuSMSResult{}, fmt.Errorf("飞狐查询短信失败：%s", feihuMsg(body))
	}
	res := feihuSMSResult{
		Status:  int(numAny(d["status"])),
		Code:    str(d["code"]),
		Message: str(d["message"]),
	}
	fc.mu.Lock()
	fc.pollState[orderID] = feihuPollEntry{at: time.Now(), result: res}
	fc.mu.Unlock()
	return res, nil
}

func (fc *feihuClient) releaseOrder(user, pass, orderID string) {
	if orderID == "" {
		return
	}
	fc.mu.Lock()
	delete(fc.pollState, orderID)
	fc.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, _ = fc.authed(ctx, user, pass, "/cancelRecv", url.Values{"order_id": {orderID}})
}
