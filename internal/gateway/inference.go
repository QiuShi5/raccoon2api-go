package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

type call struct {
	path, kind, model, ct, session string
	data                           obj
	raw                            []byte
	stream, anth, image            bool
	count                          int
	headers                        http.Header
	output                         *streamOutput
	imageCharge                    float64
	imageSubmitted                 bool
}
type result struct {
	p     *problem
	sent  bool
	usage obj
}

func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, *problem) {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	b, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, fail(413, "payload_limit", "invalid or oversized request body")
	}
	return b, nil
}
func readObj(w http.ResponseWriter, r *http.Request, limit int64) (obj, *problem) {
	b, p := readBody(w, r, limit)
	if p != nil {
		return nil, p
	}
	var m obj
	if decode(b, &m) != nil || m == nil {
		return nil, fail(400, "invalid_json", "expected a JSON object")
	}
	return m, nil
}
func cleanThinking(m obj) {
	for _, k := range []string{"reasoning_effort", "reasoningEffort", "thinking", "enable_thinking", "raccoon_thinking_level", "raccoon_thinking", "reasoning", "thinking_level", "api_key", "access_token", "refresh_token", "authorization"} {
		delete(m, k)
	}
	if out := object(m["output_config"]); out != nil {
		delete(out, "effort")
		if len(out) == 0 {
			delete(m, "output_config")
		}
	}
}
func prepareChat(r *http.Request, data obj, anth bool, c Config) (*call, *problem) {
	messages := list(data["messages"])
	if len(messages) == 0 {
		return nil, fail(400, "messages", "messages must be a non-empty array")
	}
	if _, ok := data["model"].(string); !ok && data["model"] != nil {
		return nil, fail(400, "model", "model must be a string")
	}
	if _, ok := data["stream"].(bool); !ok && data["stream"] != nil {
		return nil, fail(400, "stream", "stream must be boolean")
	}
	id := alias(str(data["model"]), c.Aliases)
	if slices.Contains(images, id) || len(id) > 256 {
		return nil, fail(400, "model_not_found", "invalid chat model")
	}
	x := &call{model: id, ct: "application/json", data: data, stream: data["stream"] == true, anth: anth, path: "/chat/completions", kind: "chat", headers: http.Header{}}
	if anth {
		x.path = "/messages"
		x.kind = "messages"
		version := r.Header.Get("Anthropic-Version")
		if version == "" {
			version = "2023-06-01"
		}
		x.headers.Set("Anthropic-Version", version)
		if beta := r.Header.Get("Anthropic-Beta"); beta != "" {
			x.headers.Set("Anthropic-Beta", beta)
		}
	}
	if x.stream {
		x.headers.Set("Accept", "text/event-stream")
	}
	session := r.Header.Get("X-Session-ID")
	for _, v := range messages {
		m := object(v)
		if m == nil || str(m["role"]) == "" {
			return nil, fail(400, "messages", "invalid message")
		}
	}
	if session != "" {
		x.session = digest(session)
	}
	cleanThinking(data)
	if extra := object(data["extra_body"]); extra != nil {
		cleanThinking(extra)
		for _, k := range []string{"model", "stream", "max_tokens", "temperature", "messages"} {
			delete(extra, k)
		}
		if len(extra) == 0 {
			delete(data, "extra_body")
		}
	}
	if title, ok := data["title"].(string); ok && len(title) < 256 && !strings.ContainsAny(title, "\r\n") {
		x.headers.Set("X-Raccoon-Title", title)
	}
	delete(data, "title")
	if !anth && data["max_tokens"] == nil {
		for _, k := range []string{"max_completion_tokens", "max_output_tokens"} {
			if data[k] != nil {
				data["max_tokens"] = data[k]
				break
			}
		}
	}
	delete(data, "max_completion_tokens")
	delete(data, "max_output_tokens")
	if !anth {
		normalizeOpenAI(data, c)
	}
	return x, nil
}
func (g *gateway) infer(w http.ResponseWriter, r *http.Request, path string) {
	c := g.config()
	anth := strings.HasPrefix(path, "/messages")
	if c.Stop && path != "/messages/count_tokens" {
		writeProblem(w, localFailure(503, "outbound_stopped", "所有出站请求已停止"), anth)
		return
	}
	if !c.Enabled {
		writeProblem(w, fail(503, "disabled", "gateway disabled"), anth)
		return
	}
	var x *call
	var p *problem
	if strings.HasPrefix(path, "/images/") {
		if !c.Images {
			writeProblem(w, fail(400, "images_disabled", "images disabled"), false)
			return
		}
		x, p = g.prepareImage(w, r, path)
	} else {
		m, err := readObj(w, r, int64(envInt("RACCOON_MAX_PAYLOAD_BYTES", 16<<20)))
		if err != nil {
			writeProblem(w, err, anth)
			return
		}
		if path == "/messages/count_tokens" {
			if len(list(m["messages"])) == 0 {
				writeProblem(w, fail(400, "messages", "messages required"), true)
				return
			}
			writeJSON(w, 200, obj{"input_tokens": estimate(m)})
			return
		}
		x, p = prepareChat(r, m, anth, c)
	}
	if p != nil {
		writeProblem(w, p, anth)
		return
	}
	if !x.image && x.session == "" {
		// Implicit conversation token from message-prefix chain; drives both
		// account stickiness (x.session in acquire) and the upstream session header.
		x.session = g.sessionToken(list(x.data["messages"]))
	}
	if !g.enterInference() {
		writeProblem(w, rateError("busy", 1), anth)
		return
	}
	defer g.leaveInference()
	start := time.Now()
	ctx := r.Context()
	if !x.image && c.Deadline > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, seconds(c.Deadline))
		defer cancel()
	}
	if x.stream {
		var abort context.CancelFunc
		ctx, abort = context.WithCancel(ctx)
		defer abort()
		x.output = newStreamOutput(ctx, w, x.anth, int(number(x.data["n"])), c.Heartbeat, abort)
		defer x.output.stop()
	}
	var res result
	var uid, served string
	attempts := 0
	a, model, err := g.acquire(ctx, x)
	if err != nil {
		res.p = err
	} else {
		uid, served = a.UID, model
		attempts++
		g.mu.Lock()
		prior := a.Balance
		g.mu.Unlock()
		res = g.attempt(ctx, w, a, x, model, c)
		if x.imageCharge > 0 {
			g.settleImage(a, x, res.p)
		} else if res.p == nil && x.image && prior != nil {
			g.learnCost(ctx, a, prior, x.count)
		}
	}
	if x.output != nil {
		x.output.finish(&res)
	}
	if a != nil {
		g.release(a, res.p)
	}
	if res.p != nil && !res.sent {
		writeProblem(w, res.p, anth)
	}
	status := 200
	if res.p != nil {
		status = res.p.Status
	}
	row := obj{"ts": start.Unix(), "account": uid, "kind": x.kind, "model": served, "requested_model": x.model, "stream": x.stream, "elapsed_ms": time.Since(start).Milliseconds(), "status": status, "usage": res.usage, "attempts": attempts}
	if res.p != nil {
		row["error"] = res.p.Code
	}
	g.record(row)
}
func estimate(m obj) int {
	b := encode(obj{"system": m["system"], "tools": m["tools"], "messages": m["messages"]})
	return max(1, (len(b)+3)/4)
}
func (g *gateway) attempt(ctx context.Context, w http.ResponseWriter, a *account, x *call, model string, c Config) result {
	if p := g.token(ctx, a, ""); p != nil {
		return result{p: p}
	}
	raw := x.raw
	if !x.image {
		x.data["model"] = model
		raw = encode(x.data)
		x.headers.Set("X-Raccoon-Session-ID", "sess-0-"+digest(a.UID + "|" + x.session)[:8])
		x.headers.Set("X-Raccoon-Turn-ID", nonce(16))
		x.headers.Set("X-Raccoon-Call-Kind", "main")
	}
	refreshed := false

	for {
		rt, p := g.route(a)
		if p != nil {
			return result{p: p}
		}
		res := g.forward(ctx, w, rt, x, raw, c)
		if res.sent || res.p == nil || ctx.Err() != nil {
			return res
		}
		if !refreshed && res.p.Status == 401 && !res.p.Handled {
			refreshed = true
			x.imageSubmitted = false
			if p := g.token(ctx, a, rt.access); p != nil {
				return result{p: p}
			}
			continue
		}
		// A timeout or server error does not prove that the POST was rejected.
		return res
	}
}
func (g *gateway) forward(parent context.Context, w http.ResponseWriter, rt route, x *call, b []byte, c Config) result {
	timeout := c.BodyTimeout
	if timeout == 0 {
		timeout = c.StreamTimeout
	}
	if x.image {
		timeout = c.ImageTimeout
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	timer := time.AfterFunc(seconds(timeout), cancel)
	defer timer.Stop()
	resp, p := g.send(ctx, rt, g.llm+x.path, x.ct, b, x.headers)
	if x.image {
		x.imageSubmitted = p == nil || !p.Local
	}
	timer.Stop()
	if p != nil {
		if ctx.Err() != nil && parent.Err() == nil {
			p = netProblem(context.DeadlineExceeded)
		}
		return result{p: p}
	}
	defer resp.Body.Close()
	if resp.StatusCode < 300 && x.stream {
		if !strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
			_, _, p := readJSONBounded(ctx, resp, 8<<20, timeout, cancel)
			if p == nil {
				p = fail(502, "unexpected_response", "upstream did not return SSE")
			}
			return result{p: p}
		}
		res := relay(ctx, x.output, resp.Body, c, func(issue *problem) {
			applyRetryAfter(resp, issue)
			if b, ok := resp.Body.(*accountedBody); ok {
				b.ticket.observe(issue)
			}
		})
		return res
	}
	raw, m, p := readJSONBounded(ctx, resp, 64<<20, timeout, cancel)
	if p != nil {
		return result{p: p}
	}
	if x.image && !validImageResponse(m) {
		return result{p: fail(502, "unexpected_response", "upstream returned no image data")}
	}
	if !x.image {
		if !x.anth && len(list(m["choices"])) == 0 || x.anth && m["content"] == nil {
			return result{p: fail(502, "unexpected_response", "invalid upstream completion")}
		}
		if c.Guard && looping(outputText(m)) {
			return result{p: fail(502, "loop_guard", "repetitive upstream output")}
		}
	}
	// Preserve all choices, actual model, provider-specific fields and token details byte for byte.
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(resp.StatusCode)
	_, err := w.Write(raw)
	res := result{sent: true, usage: object(m["usage"])}
	if err != nil {
		res.p = fail(499, "cancelled", "client disconnected")
	}
	return res
}
func readJSONBounded(ctx context.Context, resp *http.Response, limit int64, timeout int, cancel context.CancelFunc) ([]byte, obj, *problem) {
	var timedOut atomic.Bool
	timer := time.AfterFunc(seconds(timeout), func() { timedOut.Store(true); cancel() })
	defer timer.Stop()
	raw, m, p := readJSON(resp, limit)
	if p != nil && !p.Handled && ctx.Err() != nil {
		p = netProblem(ctx.Err())
		if timedOut.Load() {
			p = netProblem(context.DeadlineExceeded)
		}
	}
	return raw, m, p
}
func outputText(m obj) string {
	var b strings.Builder
	for _, raw := range list(m["choices"]) {
		v := object(raw)
		d := object(v["delta"])
		if d == nil {
			d = object(v["message"])
		}
		for _, k := range []string{"content", "reasoning_content", "reasoning"} {
			if s, ok := d[k].(string); ok {
				b.WriteString(s)
			}
		}
	}
	for _, v := range list(m["content"]) {
		b.WriteString(first(object(v), "text", "thinking"))
	}
	if d := object(m["delta"]); d != nil {
		b.WriteString(first(d, "text", "thinking"))
	}
	return b.String()
}
func looping(s string) bool {
	if len(s) < 768 {
		return false
	}
	b := []byte(s)
	for n := 16; n <= min(len(b)/8, 1024); n++ {
		if bytes.Equal(b[len(b)-n:], b[len(b)-2*n:len(b)-n]) && bytes.Equal(b[len(b)-8*n:], bytes.Repeat(b[len(b)-n:], 8)) {
			return true
		}
	}
	return false
}
func writeProblem(w http.ResponseWriter, p *problem, anth bool) {
	status := p.Status
	if status == 429 || p.Wait > 0 {
		w.Header().Set("Retry-After", strconv.FormatInt(max(1, p.Wait), 10))
	}
	if status == 401 && p.Code != "invalid_api_key" {
		status = 502
	}
	typ := "invalid_request_error"
	switch {
	case status == 401:
		typ = "authentication_error"
	case status == 403:
		typ = "permission_error"
	case status == 429:
		typ = "rate_limit_error"
	case status >= 500:
		typ = "server_error"
		if anth {
			typ = "api_error"
		}
	}
	m := obj{"error": obj{"type": typ, "message": p.Message, "code": p.Code}}
	if anth {
		m["type"] = "error"
	}
	writeJSON(w, status, m)
}
func writeJSON(w http.ResponseWriter, status int, x any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(x)
}
