package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

type call struct {
	aliasRule, aliasType                                       string
	response                                                   *responseState
	path, kind, model, ct, session, sessionSource, clientModel string
	contextLineage                                             string
	contextScope                                               string
	data                                                       obj
	raw                                                        []byte
	stream, anth, image, compaction                            bool
	count                                                      int
	headers                                                    http.Header
	output                                                     *streamOutput
	imageCharge                                                float64
	imageSubmitted                                             bool
	excluded                                                   []string
	modelSlots                                                 []string
	modelStart                                                 time.Time
	modelSubmitted                                             bool
	serviceFailover                                            bool
	generalFailover                                            bool
	rateFailover                                               bool
}

type retryKind uint8

const (
	retryNone retryKind = iota
	retryUnsent
	retryCredits
	retryService
	retryRate
)

type result struct {
	p     *problem
	sent  bool
	usage obj
	retry retryKind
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

func safeSessionCandidate(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > 512 || strings.ContainsAny(s, "\r\n\x00") {
		return ""
	}
	return s
}

func sessionFromMetadata(metadata obj) (string, string) {
	for _, key := range []string{"session_id", "conversation_id"} {
		if s := safeSessionCandidate(str(metadata[key])); s != "" {
			return s, "metadata." + key
		}
	}
	// Claude Code has used a JSON encoded user_id containing a session_id and
	// older clients used the _session_<uuid> form. A plain user_id is ignored,
	// since it identifies an account or person rather than one conversation.
	if raw := safeSessionCandidate(str(metadata["user_id"])); raw != "" {
		if strings.HasPrefix(raw, "_session_") {
			return raw, "metadata.user_id"
		}
		var nested obj
		if decode([]byte(raw), &nested) == nil {
			for _, key := range []string{"session_id", "conversation_id"} {
				if s := safeSessionCandidate(str(nested[key])); s != "" {
					return s, "metadata.user_id." + key
				}
			}
		}
	}
	return "", ""
}

func requestSessionID(r *http.Request, data obj) (string, string) {
	metadata := object(data["metadata"])
	// These routing-only fields must never be forwarded to an upstream API.
	// Capture their values below before removing them from the normalized body.
	bodySession, bodySource := "", ""
	for _, key := range []string{"session_id", "conversation_id"} {
		if s := safeSessionCandidate(str(data[key])); s != "" && bodySession == "" {
			bodySession, bodySource = s, "body."+key
		}
		delete(data, key)
	}
	metadataSession, metadataSource := "", ""
	if metadata != nil {
		metadataSession, metadataSource = sessionFromMetadata(metadata)
		delete(metadata, "session_id")
		delete(metadata, "conversation_id")
		if strings.HasPrefix(metadataSource, "metadata.user_id") {
			delete(metadata, "user_id")
		}
	}
	for _, h := range []string{"X-Session-ID", "X-Conversation-ID", "X-Claude-Code-Session-ID", "OpenAI-Session-ID"} {
		if s := safeSessionCandidate(r.Header.Get(h)); s != "" {
			return s, strings.ToLower(h)
		}
	}
	if bodySession != "" {
		return bodySession, bodySource
	}
	if metadataSession != "" {
		return metadataSession, metadataSource
	}
	return "", ""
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
	requested := str(data["model"])
	id, rule, kind := matchAlias(requested, c.Aliases)
	if slices.Contains(images, id) || len(id) > 256 || len(requested) > 256 {
		return nil, fail(400, "model_not_found", "invalid chat model")
	}
	x := &call{model: id, ct: "application/json", data: data, stream: data["stream"] == true, anth: anth, path: "/chat/completions", kind: "chat", clientModel: requested, aliasRule: rule, aliasType: kind, headers: http.Header{}}
	x.compaction = hasCompactionFlag(data)
	if x.stream {
		x.headers.Set("Accept", "text/event-stream")
	}
	session, sessionSource := requestSessionID(r, data)
	for _, v := range messages {
		m := object(v)
		if m == nil || str(m["role"]) == "" {
			return nil, fail(400, "messages", "invalid message")
		}
	}
	if session != "" {
		x.session = digest(session)
		x.sessionSource = sessionSource
	}
	if title, ok := data["title"].(string); ok && len(title) < 256 && !strings.ContainsAny(title, "\r\n") {
		x.headers.Set("X-Raccoon-Title", title)
	}
	if anth {
		// Upstream only implements OpenAI /chat/completions; translate Anthropic
		// Messages into an OpenAI payload and translate the response back.
		converted, p := anthToOpenAI(data)
		if p != nil {
			return nil, p
		}
		cleanThinking(converted)
		if p := normalizeToolHistory(converted); p != nil {
			return nil, p
		}
		normalizeOpenAI(converted, c)
		x.data = converted
		x.kind = "messages"
		return x, nil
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
	delete(data, "title")
	if data["max_tokens"] == nil {
		for _, k := range []string{"max_completion_tokens", "max_output_tokens"} {
			if data[k] != nil {
				data["max_tokens"] = data[k]
				break
			}
		}
	}
	delete(data, "max_completion_tokens")
	delete(data, "max_output_tokens")
	if p := normalizeToolHistory(data); p != nil {
		return nil, p
	}
	normalizeOpenAI(data, c)
	return x, nil
}
func (g *gateway) infer(w http.ResponseWriter, r *http.Request, path string) {
	c := g.config()
	anth := strings.HasPrefix(path, "/messages")
	start := time.Now()
	tr := &requestTrace{id: nonce(12)}
	w.Header().Set("X-Request-ID", tr.id)
	var x *call
	var res result
	var uid, served, postedModel, requested string
	attempts := 0
	reject := func(p *problem) { res.p = p; writeProblem(w, p, anth) }
	defer func() {
		if path == "/messages/count_tokens" {
			return
		}
		row := obj{
			"ts": start.Unix(), "request_id": tr.id, "kind": strings.TrimPrefix(path, "/"),
			"account": uid, "model": served, "elapsed_ms": time.Since(start).Milliseconds(),
			"attempts": attempts, "upstream_posts": tr.posts, "upstream_status": tr.upstream, "outbound_count": tr.outbound,
			"status": 200, "http_status": 200, "usage": usageDetails(res.usage),
		}
		if res.sent && tr.upstream >= 200 && tr.upstream < 300 && x != nil && !x.stream {
			row["http_status"] = tr.upstream
		}
		if x != nil {
			row["kind"] = x.kind
			row["stream"] = x.stream
			row["requested_model"] = x.clientModel
			row["alias_rule"], row["alias_type"] = x.aliasRule, x.aliasType
			row["resolved_model"], row["upstream_model"] = x.model, postedModel
		} else {
			if requested != "" && len(requested) <= 256 {
				row["requested_model"] = requested
			}
			row["alias_type"] = "unresolved"
		}
		if tr.sessionTag != "" {
			row["session_tag"] = tr.sessionTag
			row["session_source"] = tr.sessionSource
			row["session_reused"] = tr.sessionReused
			row["session_new"] = !tr.sessionReused
		}
		if tr.rateLimits > 0 || res.p != nil && res.p.Status == 429 {
			row["rate_limited"] = true
			row["rate_limit_events"] = tr.rateLimits
		}
		if tr.previous != "" {
			row["previous_account"] = tr.previous
			row["failover_reason"] = tr.reason
		}
		if res.p != nil {
			row["status"], row["error"] = res.p.Status, res.p.Code
			if strings.HasPrefix(res.p.Message, "upstream request failed: ") {
				row["upstream_message"] = strings.TrimPrefix(res.p.Message, "upstream request failed: ")
			}
			row["local"] = res.p.Local || attempts == 0 && tr.posts == 0 && !res.p.Handled
			if !res.sent {
				row["http_status"] = clientStatus(res.p)
			}
		}
		g.record(row)
	}()
	if c.Stop && path != "/messages/count_tokens" {
		reject(localFailure(503, "outbound_stopped", "所有出站请求已停止"))
		return
	}
	if !c.Enabled {
		reject(fail(503, "disabled", "gateway disabled"))
		return
	}
	var p *problem
	if strings.HasPrefix(path, "/images/") {
		if !c.Images {
			reject(fail(400, "images_disabled", "images disabled"))
			return
		}
		x, p = g.prepareImage(w, r, path)
	} else {
		m, err := readObj(w, r, int64(envInt("RACCOON_MAX_PAYLOAD_BYTES", 16<<20)))
		if err != nil {
			reject(err)
			return
		}
		if path == "/messages/count_tokens" {
			if len(list(m["messages"])) == 0 {
				reject(fail(400, "messages", "messages required"))
				return
			}
			tokens, _ := estimateChatTokens(m)
			writeJSON(w, 200, obj{"input_tokens": tokens})
			return
		}
		requested, _ = m["model"].(string)
		if path == "/responses" {
			compaction := hasCompactionFlag(m)
			x, p = g.prepareResponses(r, m, c)
			if p == nil {
				x.compaction = compaction
			}
		} else {
			x, p = prepareChat(r, m, anth, c)
		}
	}
	if p != nil {
		reject(p)
		return
	}
	if !g.enterInference() {
		reject(rateError("busy", 1))
		return
	}
	defer g.leaveInference()
	if !x.image && x.session == "" {
		// Allocate implicit identity only after local global admission succeeds,
		// so rejected requests do not consume session cache entries.
		x.session = g.sessionToken(list(x.data["messages"]))
		x.sessionSource = "implicit"
	}
	if !x.image && x.session != "" {
		tr.sessionTag = digest(x.session)[:12]
		tr.sessionSource = x.sessionSource
		tr.sessionReused = g.observeSession(x.session)
	}
	if !x.image {
		x.contextLineage = contextConversationLineage(x.data)
		x.contextScope = contextClientScope(r)
	}
	ctx := context.WithValue(r.Context(), traceKey{}, tr)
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
		x.output.response = x.response
		defer x.output.stop()
	}
	for {
		a, model, err := g.acquire(ctx, x, res.p)
		if err != nil {
			if attempts == 0 || ctx.Err() != nil || err.Code == "outbound_stopped" || restricted(err.Code) || err.Status == 429 {
				res.p = err
			}
			break
		}
		estTokens, textBytes, prepErr := g.checkContextSoftLimit(a, x, model, c)
		if prepErr == nil {
			prepErr = g.token(ctx, a, "")
		}
		// A cached catalog can leave a blocking token refresh until this point.
		// Keep the previous failure and release the unused slot without charging it.
		if attempts > 0 && prepErr == nil && !x.canFailover(g.config()) {
			g.release(a, x, localFailure(409, "changed", "failover stopped before submission"))
			break
		}
		g.mu.Lock()
		prior := a.Balance
		g.mu.Unlock()
		before := tr.posts
		next := result{p: prepErr}
		if prepErr == nil {
			next = g.attempt(ctx, w, a, x, model, c)
		}
		x.modelSubmitted = tr.posts > before
		if !x.modelSubmitted && next.p != nil && next.p.Code == "failover_stopped" {
			g.release(a, x, next.p)
			break
		}
		if attempts > 0 {
			tr.previous, tr.reason = uid, res.p.Code
		}
		uid, served, res = a.UID, model, next
		attempts++
		if x.modelSubmitted {
			postedModel = model
		}
		if res.p == nil && !x.image && !x.isCompaction() {
			if estTokens == 0 {
				estTokens, textBytes = estimateChatTokens(x.data)
			}
			g.recordSessionTokens(x.session, model, res.usage, estTokens, textBytes, x.contextLineage, x.contextScope)
		}
		if x.imageCharge > 0 {
			g.settleImage(a, x, res.p)
		} else if res.p == nil && x.image && prior != nil {
			g.learnCost(ctx, a, prior, x.count)
		}
		g.release(a, x, res.p)
		if res.retry == retryNone || res.sent || x.image || ctx.Err() != nil || !c.Failover {
			break
		}
		// The initial settings cap this request even if the limit is raised mid-flight.
		if res.retry == retryRate {
			x.rateFailover = true
		} else {
			x.generalFailover = true
		}
		if attempts > x.retryLimit(c) {
			break
		}
		if res.retry == retryService {
			x.serviceFailover = true
		}
		x.excluded = append(x.excluded, a.UID)
		if !x.canFailover(g.config()) {
			break
		}
		if res.retry == retryRate {
			timer := time.NewTimer(time.Duration(150+rand.IntN(251)) * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	}
	if x.output != nil {
		x.output.finish(&res)
	}
	if res.p != nil && !res.sent {
		writeProblem(w, res.p, anth)
	}
}

func (x *call) retryLimit(c Config) int {
	if x.rateFailover && c.FailoverRetries > 0 {
		if x.generalFailover {
			return min(c.FailoverRetries, c.FailoverMaxRetries)
		}
		return c.FailoverMaxRetries
	}
	return c.FailoverRetries
}

// Check the live limit and any committed heartbeat before selecting a replacement.
func (x *call) canFailover(c Config) bool {
	if !c.Enabled || !c.Failover || len(x.excluded) > x.retryLimit(c) || (x.serviceFailover && !c.Failover5xx) {
		return false
	}
	return !x.responseStarted()
}

func (x *call) responseStarted() bool {
	if x.output == nil {
		return false
	}
	x.output.mu.Lock()
	defer x.output.mu.Unlock()
	return x.output.sent
}

func (g *gateway) attempt(ctx context.Context, w http.ResponseWriter, a *account, x *call, model string, c Config) result {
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
		rt.model, rt.inference = model, x
		res := g.forward(ctx, w, rt, x, raw, c)
		if res.sent || res.p == nil || ctx.Err() != nil {
			return res
		}
		if res.p.Code == "200901" && isIAM(rt.access) && !x.responseStarted() {
			x.imageSubmitted = false
			if issue := g.reconfirmIAM(ctx, rt); issue != nil {
				return result{p: issue}
			}
			if ctx.Err() != nil || x.responseStarted() {
				return res
			}
			replay := g.forward(ctx, w, rt, x, raw, c)
			if replay.p != nil && replay.p.Code == "200901" {
				replay.retry = retryNone
			}
			return replay
		}
		if !refreshed && res.p.Status == 401 && !res.p.Handled {
			refreshed = true
			x.imageSubmitted = false
			if p := g.token(ctx, a, rt.access); p != nil {
				return result{p: p}
			}
			continue
		}
		return res
	}
}

func chatRetryKind(resp *http.Response, m obj, p *problem, allow5xx bool) retryKind {
	// Check the original HTTP response as well as the classified error. Local
	// read failures and protected errors can also surface as 502 or 503.
	if p.Local || resp.Header.Get("X-TT-System-Error") != "" ||
		strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		return retryNone
	}
	for _, part := range []obj{m, object(m["data"]), object(m["error"])} {
		if part["choices"] != nil || part["content"] != nil || part["usage"] != nil || part["output"] != nil ||
			part["tool_calls"] != nil || part["delta"] != nil || object(part["message"])["content"] != nil {
			return retryNone
		}
	}
	if resp.StatusCode == http.StatusTooManyRequests && p.Status == http.StatusTooManyRequests && (p.Code == "rate_limit" || p.Code == "200103" || p.Code == "200113") {
		return retryRate
	}
	if resp.StatusCode == 402 {
		if p.Status == 402 && (p.Code == "1000007" || p.Code == "14018") {
			return retryCredits
		}
		return retryNone
	}
	// Initial settings decide whether a 5xx may enter failover; canFailover also
	// stops an in-flight 5xx chain if an administrator disables it mid-flight.
	if allow5xx && resp.StatusCode >= 500 && resp.StatusCode < 600 && p.Status >= 500 &&
		(p.Code == "upstream_error" || slices.Contains(serviceErrorCodes, p.Code)) {
		return retryService
	}
	return retryNone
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
	var timedOut atomic.Bool
	timer := time.AfterFunc(seconds(timeout), func() { timedOut.Store(true); cancel() })
	resp, p := g.send(ctx, rt, g.llm+x.path, x.ct, b, x.headers)
	if !timer.Stop() {
		<-ctx.Done()
	}
	if x.image {
		x.imageSubmitted = p == nil || !p.Local
	}
	if timedOut.Load() && parent.Err() == nil {
		if resp != nil {
			resp.Body.Close()
		}
		return result{p: netProblem(context.DeadlineExceeded)}
	}
	if p != nil {
		if p.unsent && !p.Local {
			return result{p: p, retry: retryUnsent}
		}
		return result{p: p}
	}
	defer resp.Body.Close()
	if resp.StatusCode < 300 && x.stream {
		var stream io.Reader = resp.Body
		if !strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
			_, m, p := readJSONBounded(ctx, resp, 8<<20, timeout, cancel)
			if p != nil {
				return result{p: p}
			}
			if c.JSONStream {
				stream = completionStream(m, x.output.expected)
			} else {
				stream = nil
			}
			if stream == nil {
				return result{p: fail(502, "unexpected_response", "upstream did not return a complete SSE-compatible response")}
			}
		}
		observe := func(issue *problem) {
			applyRetryAfter(resp, issue)
			if b, ok := resp.Body.(*accountedBody); ok {
				b.ticket.observe(issue)
			}
		}
		if x.response != nil {
			return g.relayResponses(ctx, x, stream, c, observe)
		}
		if x.anth {
			return relayAnthropic(ctx, x.output, stream, c, x.clientModel, observe)
		}
		res := relay(ctx, x.output, stream, c, observe)
		return res
	}
	raw, m, p := readJSONBounded(ctx, resp, 64<<20, timeout, cancel)
	if p != nil {
		return result{p: p, retry: chatRetryKind(resp, m, p, c.Failover5xx)}
	}
	if x.image && !validImageResponse(m) {
		return result{p: fail(502, "unexpected_response", "upstream returned no image data")}
	}
	if !x.image {
		if len(list(m["choices"])) == 0 {
			return result{p: fail(502, "unexpected_response", "invalid upstream completion")}
		}
		if c.Guard && looping(outputText(m)) {
			return result{p: fail(502, "loop_guard", "repetitive upstream output")}
		}
	}
	if x.response != nil {
		raw, p = g.completeResponse(x, m)
		if p != nil {
			return result{p: p}
		}
	} else if x.anth {
		translated, issue := openAIRespToAnthropic(m, x.clientModel)
		if issue != nil {
			return result{p: issue}
		}
		raw = encode(translated)
	}
	// Chat Completions preserves all choices and provider-specific fields.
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
func clientStatus(p *problem) int {
	if p.Status == 401 && p.Code != "invalid_api_key" {
		return 502
	}
	return p.Status
}
func writeProblem(w http.ResponseWriter, p *problem, anth bool) {
	writeProblemData(w, p, anth, nil)
}
func writeProblemData(w http.ResponseWriter, p *problem, anth bool, extra obj) {
	status := clientStatus(p)
	if status == 429 || p.Wait > 0 {
		w.Header().Set("Retry-After", strconv.FormatInt(max(1, p.Wait), 10))
	}
	typ := "invalid_request_error"
	switch {
	case status == 401:
		typ = "authentication_error"
	case status == 403:
		typ = "permission_error"
	case status == 404 && anth:
		typ = "not_found_error"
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
	if extra != nil {
		for k, v := range extra {
			if k != "error" {
				m[k] = v
			}
		}
	}
	writeJSON(w, status, m)
}
func writeJSON(w http.ResponseWriter, status int, x any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(x)
}
