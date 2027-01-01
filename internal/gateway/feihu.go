package gateway

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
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
	"https://hk.feihu2026.xyz/api/sms",
	"https://by.feihu2026.com/api/sms",
	"https://dx.feihu2026.com/api/sms",
	"https://lt.feihu2026.com/api/sms",
	"https://yd.feihu2026.com/api/sms",
}

const feihuDefaultPID = 11825 // 办公小浣熊 (10499 = 商汤科技)
const feihuPollMinInterval = 10 * time.Second

type feihuOrder struct {
	OrderID string
	Phone   string
}

type feihuSMSResult struct {
	Status  int    `json:"status"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

type feihuClient struct {
	mu          sync.Mutex
	bases       []string
	pid         int
	phoneMode   int
	connectCode string
	cardType    string
	isp         string
	includeHK   bool
	token       string
	tokenAt     time.Time
	loginBusy   bool
	loginDone   chan struct{}
	pollState   map[string]feihuPollEntry
	owner       *gateway
	tokenKey    string
	httpClient  *http.Client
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
		httpClient: &http.Client{
			Timeout: 20 * time.Second,
			Transport: &http.Transport{
				Proxy:             http.ProxyFromEnvironment,
				MaxIdleConns:      16,
				IdleConnTimeout:   60 * time.Second,
				DisableKeepAlives: false,
				// Feihu's CDN negotiates h2 via ALPN; a manually built
				// Transport without this option speaks HTTP/1.1 to an h2
				// peer and fails with malformed HTTP response errors.
				ForceAttemptHTTP2: true,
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
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
			return nil, errors.New("无效的飞狐接口地址")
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

var (
	errFeihuDial        = errors.New("飞狐连接失败")
	errOrderUnknown     = errors.New("取号结果暂时无法确认")
	errOrderInterrupted = errors.New("取号请求已中断")
	errNoPhoneAvailable = errors.New("飞狐当前暂无可用号码")
	errFeihuRejected    = errors.New("飞狐拒绝取号")
)

// classifyFeihuReason maps known vendor messages to fixed, safe Chinese
// diagnostic labels so reflected vendor text never leaks credentials or PII.
func classifyFeihuReason(msg string) (label string, kind error) {
	s := strings.ToLower(strings.TrimSpace(msg))
	if s == "" {
		return "", nil
	}
	switch {
	case strings.Contains(s, "余额不足") || strings.Contains(s, "insufficient"):
		return "账户余额不足", errFeihuRejected
	case strings.Contains(s, "token") || strings.Contains(s, "未登录") || strings.Contains(s, "失效"):
		return "飞狐登录凭证已失效", errFeihuRejected
	case strings.Contains(s, "密码") || strings.Contains(s, "账号"):
		return "飞狐账号或密码异常", errFeihuRejected
	case strings.Contains(s, "不足") && !strings.Contains(s, "库存不足") && !strings.Contains(s, "号码不足"):
		return "取号额度不足", errFeihuRejected
	}
	for _, keyword := range []string{"冻结", "停用", "封禁", "权限", "无效", "错误", "拉黑", "禁用"} {
		if strings.Contains(s, keyword) {
			return "账号、权限或取号配置异常", errFeihuRejected
		}
	}
	for _, kw := range []string{"无可用号码", "暂无可用号码", "暂无号码", "没有可用号码", "无号", "库存不足", "号码不足", "no phone", "no available"} {
		if strings.Contains(s, kw) {
			return "暂无可用号码", errNoPhoneAvailable
		}
	}
	switch {
	case strings.Contains(s, "项目") || strings.Contains(s, "审核"):
		return "项目 ID 无效或未启用", errFeihuRejected
	case strings.Contains(s, "对接码") || strings.Contains(s, "专属"):
		return "对接码配置异常或未加入", nil
	case strings.Contains(s, "模式"):
		return "取号模式配置异常", nil
	case strings.Contains(s, "香港") || strings.Contains(s, "港卡"):
		return "香港卡权限或参数异常", nil
	case strings.Contains(s, "频繁") || strings.Contains(s, "限流") || strings.Contains(s, "too many"):
		return "请求过于频繁", nil
	case strings.Contains(s, "上限") || strings.Contains(s, "并发") || strings.Contains(s, "最大取号") || strings.Contains(s, "占用"):
		return "已达同时取号数量上限，请释放旧号码", nil
	default:
		return "", nil
	}
}

// isFeihuPreRequestError reports transport errors that happen strictly before
// any HTTP request bytes are sent to the upstream server (safe to fail over to
// another Feihu base without risking duplicate orders).
func isFeihuPreRequestError(err error) bool {
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" && !op.Timeout() {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) && !dnsErr.Timeout() {
		return true
	}
	var unknownAuth x509.UnknownAuthorityError
	var certInvalid x509.CertificateInvalidError
	var hostErr x509.HostnameError
	var recErr tls.RecordHeaderError
	return errors.As(err, &unknownAuth) || errors.As(err, &certInvalid) || errors.As(err, &hostErr) || errors.As(err, &recErr)
}

func feihuTransportLabel(err error) string {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "请求超时"
	}
	var unknownAuth x509.UnknownAuthorityError
	var certInvalid x509.CertificateInvalidError
	var hostErr x509.HostnameError
	var recErr tls.RecordHeaderError
	if errors.As(err, &unknownAuth) || errors.As(err, &certInvalid) || errors.As(err, &hostErr) || errors.As(err, &recErr) {
		return "TLS 证书/握手失败"
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return "域名解析失败"
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return "连接被服务端提前关闭"
	}
	return "网络连接异常"
}

func feihuRequestInterrupted(ctx context.Context, req *http.Request, path string) error {
	cause := ctx.Err()
	if cause == nil && req.Context().Err() != nil {
		cause = localFailure(503, "outbound_stopped", "出站请求已取消")
	}
	if cause != nil && path == "/getPhone" {
		return fmt.Errorf("%w：%w", errOrderInterrupted, cause)
	}
	return cause
}

// Never expose url.Error or vendor messages: request URLs contain secrets.
// A completed dial does not imply that a failed request was never processed.
func (fc *feihuClient) get(ctx context.Context, base, path string, query url.Values) (map[string]any, error) {
	u, err := url.Parse(strings.TrimRight(base, "/") + path)
	if err != nil {
		return nil, errors.New("飞狐地址解析失败")
	}
	u.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, errors.New("飞狐请求参数错误")
	}
	req.Header.Set("Accept", "application/json")
	status := 0
	if fc.owner != nil {
		child, t, p := fc.owner.begin(ctx, route{}, "feihu_"+strings.TrimPrefix(path, "/"))
		if p != nil {
			return nil, p
		}
		defer func() { t.finish(status) }()
		req = req.WithContext(child)
	}
	client := fc.httpClient
	if path == "/getPhone" {
		// The provider uses GET for a purchase. A reused connection can
		// trigger an implicit net/http retry even without application retries.
		if tr, ok := client.Transport.(*http.Transport); ok {
			fresh := tr.Clone()
			fresh.DisableKeepAlives = true
			defer fresh.CloseIdleConnections()
			c := *client
			c.Transport = fresh
			client = &c
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		if interrupted := feihuRequestInterrupted(ctx, req, path); interrupted != nil {
			return nil, interrupted
		}
		if isFeihuPreRequestError(err) {
			return nil, errFeihuDial
		}
		if path == "/getPhone" {
			return nil, fmt.Errorf("%w（%s）", errOrderUnknown, feihuTransportLabel(err))
		}
		return nil, errors.New("飞狐请求失败或超时")
	}
	status = resp.StatusCode
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, (4<<20)+1))
	raw = bytes.TrimSpace(bytes.TrimPrefix(raw, []byte{0xef, 0xbb, 0xbf}))
	var body obj
	decodedOK := len(raw) <= 4<<20 && decode(raw, &body) == nil && body != nil
	if path == "/getPhone" && (err != nil || !decodedOK || status >= 300) {
		if decodedOK && feihuOrderID(body) != "" {
			body["code"] = status
			if err != nil {
				body["code"] = -1
			}
			return body, nil
		}
		if interrupted := feihuRequestInterrupted(ctx, req, path); interrupted != nil {
			return nil, interrupted
		}
	}
	if err != nil || !decodedOK || status >= 500 || status < 200 || status >= 300 && status < 400 {
		if path == "/getPhone" {
			if decodedOK && err == nil {
				label, kind := classifyFeihuReason(feihuRawMsg(body))
				code := codeNum(body["code"])
				if kind != nil {
					return nil, fmt.Errorf("%w（HTTP %d：%s）", kind, status, label)
				}
				if label != "" {
					return nil, fmt.Errorf("%w（HTTP %d, code=%d：%s）", errOrderUnknown, status, code, label)
				}
				return nil, fmt.Errorf("%w（HTTP %d, code=%d）", errOrderUnknown, status, code)
			}
			if err != nil {
				return nil, fmt.Errorf("%w（HTTP %d，读取响应失败）", errOrderUnknown, status)
			}
			return nil, fmt.Errorf("%w（HTTP %d，非有效 JSON 响应）", errOrderUnknown, status)
		}
		return nil, fmt.Errorf("飞狐响应异常 (HTTP %d)", status)
	}
	if path == "/getPhone" && status == http.StatusRequestTimeout {
		return nil, fmt.Errorf("%w（HTTP 408）", errOrderUnknown)
	}
	if status >= 400 {
		if codeNum(body["code"]) <= 0 {
			body["code"] = status
		}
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
		if !errors.Is(err, errFeihuDial) || ctx.Err() != nil {
			return nil, err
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
		key := digest(string(encode([]any{user, pass, fc.bases})))
		if fc.tokenKey == key && fc.token != "" && time.Since(fc.tokenAt) < 24*time.Hour {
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
				err = fmt.Errorf("飞狐登录失败 (code=%d)", codeNum(body["code"]))
			}
		}

		fc.mu.Lock()
		if err == nil {
			fc.token = token
			fc.tokenKey = key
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
		x, err := n.Int64()
		if err != nil {
			return -1
		}
		return int(x)
	case string:
		x, err := strconv.Atoi(strings.TrimSpace(n))
		if err != nil {
			return -1
		}
		return x
	}
	return -1
}
func feihuRawMsg(body map[string]any) string {
	for _, k := range []string{"msg", "message", "error"} {
		if s, ok := body[k].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	return ""
}
func feihuMsg(body map[string]any) string {
	if s := feihuRawMsg(body); s != "" {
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
		if code == 401 || code == 403 || (code != 200 && strings.Contains(msg, "token")) {
			fc.mu.Lock()
			if fc.token == tk {
				fc.token = ""
				fc.tokenAt = time.Time{}
			}
			fc.mu.Unlock()
			// A new purchase must consume a new round allowance, even if
			// the previous request resulted in explicit authentication denial.
			if path == "/getPhone" {
				return body, nil
			}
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
		return nil, fmt.Errorf("飞狐查询账户失败 (code=%d)", codeNum(body["code"]))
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
	phoneMode := fc.phoneMode
	connectCode := fc.connectCode
	cardType := fc.cardType
	isp := fc.isp
	includeHK := fc.includeHK
	fc.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	q := url.Values{"pid": {fmt.Sprint(pid)}}
	if phoneMode >= 1 && phoneMode <= 3 {
		q.Set("mode", strconv.Itoa(phoneMode))
	}
	if connectCode != "" {
		q.Set("code", connectCode)
	}
	if cardType != "" {
		q.Set("cardType", cardType)
	}
	if isp != "" {
		q.Set("isp", isp)
	}
	if includeHK {
		q.Set("hk", "1")
	}
	body, err := fc.authed(ctx, user, pass, "/getPhone", q)
	if err != nil {
		return nil, err
	}
	d := mapFromAny(body["data"])
	phone := firstFeihuField(d, "phone", "phone_num", "phone_number", "phoneNumber", "mobile", "mobile_phone", "tel", "number")
	if phone == "" {
		phone = firstFeihuField(body, "phone", "phone_num", "phone_number", "phoneNumber", "mobile", "mobile_phone", "tel", "number")
	}
	orderID := feihuOrderID(body)
	code := codeNum(body["code"])
	reason, kind := classifyFeihuReason(feihuRawMsg(body))
	if phone != "" || orderID != "" {
		if phone == "" || orderID == "" || code != 0 && code != 200 {
			missing := "状态码异常"
			if phone == "" {
				missing = "缺少 phone 字段"
			} else if orderID == "" {
				missing = "缺少 order_id 字段"
			}
			var partial *feihuOrder
			if orderID != "" {
				partial = &feihuOrder{OrderID: orderID}
			}
			if reason != "" {
				missing += "：" + reason
			}
			return partial, fmt.Errorf("%w（code=%d，%s）", errOrderUnknown, code, missing)
		}
		return &feihuOrder{OrderID: orderID, Phone: phone}, nil
	}
	if kind != nil {
		return nil, fmt.Errorf("%w（code=%d：%s）", kind, code, reason)
	}
	if code <= 0 || code == 200 || code == 408 || code >= 500 && code < 600 {
		if reason != "" {
			return nil, fmt.Errorf("%w（code=%d：%s）", errOrderUnknown, code, reason)
		}
		return nil, fmt.Errorf("%w（code=%d）", errOrderUnknown, code)
	}
	if reason != "" {
		return nil, fmt.Errorf("飞狐取号失败 (code=%d：%s)", code, reason)
	}
	return nil, fmt.Errorf("飞狐取号失败 (code=%d)", code)
}

func feihuOrderID(body obj) string {
	if id := firstFeihuField(object(body["data"]), "order_id", "orderId", "orderid", "order_no", "orderNo", "oid", "id"); id != "" {
		return id
	}
	return firstFeihuField(body, "order_id", "orderId", "orderid", "order_no", "orderNo", "oid")
}

func firstFeihuField(data map[string]any, keys ...string) string {
	for _, key := range keys {
		if value := str(data[key]); value != "" {
			return value
		}
	}
	return ""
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
		return feihuSMSResult{}, fmt.Errorf("飞狐查询短信失败 (code=%d)", codeNum(body["code"]))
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

func (fc *feihuClient) releaseOrder(ctx context.Context, user, pass, orderID string) {
	if orderID == "" {
		return
	}
	fc.mu.Lock()
	delete(fc.pollState, orderID)
	fc.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
	defer cancel()
	_, _ = fc.authed(ctx, user, pass, "/cancelRecv", url.Values{"order_id": {orderID}})
}
