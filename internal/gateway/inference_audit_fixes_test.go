package gateway

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAuditDeepForkIsolation(t *testing.T) {
	tracker := newConvTracker()
	opening := tracker.token(testMsgs("q1", "a1", "q2"))
	left := testMsgs("q1", "a1", "q2", "left", "continue")
	right := testMsgs("q1", "a1", "q2", "right", "continue")
	if tracker.token(left) != opening {
		t.Fatal("first continuation lost the opening token")
	}
	fork := tracker.token(right)
	if fork == opening {
		t.Fatal("diverging continuations shared a token at depth three")
	}
	for _, branch := range []struct {
		messages []any
		want     string
	}{{left, opening}, {right, fork}} {
		continued := append(branch.messages, obj{"role": "assistant", "content": "next"})
		if tracker.token(continued) != branch.want || tracker.token(branch.messages) != branch.want {
			t.Fatal("branch lost its token on extension or replay")
		}
	}
	if tracker.token(right[2:]) != fork {
		t.Fatal("head-truncated window lost its branch")
	}
}

func TestAuditRestoreSharedPrefix(t *testing.T) {
	tracker := newConvTracker()
	now := time.Now()
	left := testMsgs("q1", "a1", "q2", "left")
	right := testMsgs("q1", "a1", "q2", "right")
	tracker.restore(conversationKeys(left), "original", now.Add(-time.Minute))
	tracker.restore(conversationKeys(right), "fork", now)
	if tracker.token(left[:3]) != "original" || tracker.token(right) != "fork" {
		t.Fatal("restoring a fork replaced the shared prefix token")
	}
	tracker.restore(conversationKeys(left), "conflict", now)
	if tracker.token(left) != "original" {
		t.Fatal("a later journal entry overwrote an established leaf")
	}
}

func TestAuditRestoreProtectsRootDuringEviction(t *testing.T) {
	tracker := newConvTracker()
	now := time.Now()
	tracker.restore([]string{"root", "middle"}, "original", now.Add(-2*time.Minute))
	filler := make([]string, convMaxNodes-2)
	for index := range filler {
		filler[index] = "other"
	}
	tracker.restore(filler, "other", now)
	tracker.restore([]string{"root", "middle", "leaf"}, "original", now.Add(-time.Minute))
	root := tracker.root.children["root"]
	if root == nil || root.children["middle"] == nil || root.children["middle"].children["leaf"] == nil || tracker.nodes != 3 {
		t.Fatalf("eviction detached the branch being restored: nodes=%d", tracker.nodes)
	}
}

func TestAuditSessionSeenExpiryAndCapacity(t *testing.T) {
	const limit = maxSessionSeen
	now := time.Now()
	gate := &gateway{dir: t.TempDir(), sessionSeen: map[string]time.Time{"stale": now.Add(-convTTL)}}
	if gate.observeSession("stale") || !gate.observeSession("stale") {
		t.Error("expired token should be new once, then reused")
	}
	for index := 1; index < limit; index++ {
		gate.sessionSeen[fmt.Sprint(index)] = now
	}
	gate.sessionSeen["1"] = now.Add(-convTTL)
	gate.sessionSeen["2"] = now.Add(-time.Hour)
	gate.observeSession("fresh")
	if _, exists := gate.sessionSeen["1"]; exists || len(gate.sessionSeen) != limit || gate.sessionSeen["2"].IsZero() {
		t.Fatal("did not reclaim expired entries before live sessions")
	}
	if !gate.observeSession("fresh") || len(gate.sessionSeen) != limit {
		t.Fatal("refresh at capacity evicted a session")
	}
	gate.observeSession("newest")
	if _, exists := gate.sessionSeen["2"]; exists || len(gate.sessionSeen) != limit || gate.sessionSeen["newest"].IsZero() {
		t.Fatal("oldest live session was not evicted at capacity")
	}
	gate.persistSession([]string{digest("restored")}, "journal-session-token")
	gate.loadSessions()
	if len(gate.sessionSeen) != limit || !gate.observeSession("journal-session-token") {
		t.Fatal("journal replay bypassed the session cap")
	}
}

func TestAuditContextPromptCalibration(t *testing.T) {
	gate := &gateway{}
	for _, usage := range []obj{
		{"prompt_tokens": 1000, "completion_tokens": 400},
		{"input_tokens": 1000, "output_tokens": 400},
	} {
		gate.recordSessionTokens("session", "model", usage, 900, 3200)
		if got := gate.observedSessionTokens("session", "model", 1320, 4800); got != 1420 {
			t.Errorf("prompt plus estimated growth = %d, want 1420", got)
		}
		if got := gate.observedSessionTokens("session", "model", 200, 700); got != 200 {
			t.Errorf("compacted prompt retained old usage: %d", got)
		}
	}
	gate.recordSessionTokens("session", "model", obj{"prompt_tokens": 800}, 900, 3200)
	if got := gate.observedSessionTokens("session", "model", 1320, 4800); got != 1320 {
		t.Fatalf("calibration lowered a fresh estimate to %d", got)
	}
}

func TestAuditExplicitCompactionAcrossProtocols(t *testing.T) {
	for _, test := range []struct{ path, flag string }{
		{"/v1/chat/completions", "compact_context"},
		{"/v1/messages", "context_compaction"},
		{"/v1/responses", "summarize_context"},
	} {
		t.Run(test.flag, func(t *testing.T) {
			gate := setup(t, func(writer http.ResponseWriter, req *http.Request) {
				if req.URL.Path == catalogPath {
					models(writer)
					return
				}
				raw, err := io.ReadAll(req.Body)
				if err != nil || strings.Contains(string(raw), test.flag) {
					t.Errorf("unexpected upstream payload: %s, %v", raw, err)
				}
				fmt.Fprint(writer, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":900,"completion_tokens":5}}`)
			})
			gate.cfg.Config.ContextSoftLimitTokens = 100
			prompt := strings.Repeat("ordinary text ", 60)
			body := obj{"model": "sn-ok", test.flag: false}
			if test.path == "/v1/responses" {
				body["input"] = prompt
			} else {
				body["messages"] = testMsgs(prompt)
			}
			if raw := check(t, request(gate, test.path, body), 400); !strings.Contains(raw, "context_length_exceeded") {
				t.Fatal(raw)
			}
			body[test.flag] = true
			check(t, request(gate, test.path, body), 200)
			if len(gate.sessionUsage) != 0 {
				t.Fatal("compaction polluted the next turn's calibration")
			}
		})
	}
}

func TestAuditAnthropicTranslation(t *testing.T) {
	for _, stream := range []bool{false, true} {
		messages := testMsgs("  indented\n", "\tanswer  ", " \n ")
		messages = append(messages, obj{"role": "user", "content": 42})
		payload := obj{"model": "sn-ok", "messages": messages, "stream": stream}
		prepared, issue := prepareChat(httptestRequest("/v1/messages", payload), payload, true, defaults().Config)
		if issue != nil {
			t.Fatal(issue)
		}
		translated := list(prepared.data["messages"])
		if len(translated) != 4 {
			t.Fatalf("unexpected translated messages: %v", translated)
		}
		for index, want := range []string{"  indented\n", "\tanswer  ", " \n ", "42"} {
			if got := object(translated[index])["content"]; got != want {
				t.Errorf("content[%d] = %q, want %q", index, got, want)
			}
		}
		options := object(prepared.data["stream_options"])
		if stream && options["include_usage"] != true || !stream && options != nil {
			t.Errorf("stream=%t, unexpected stream_options: %v", stream, options)
		}
	}
}

type auditCancelWriter struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
}

func (writer auditCancelWriter) Write(data []byte) (int, error) {
	writer.cancel()
	return writer.ResponseRecorder.Write(data)
}

func TestAuditAnthropicCancellationWinsOverPendingFinish(t *testing.T) {
	for range 32 {
		ctx, cancel := context.WithCancel(context.Background())
		writer := auditCancelWriter{httptest.NewRecorder(), cancel}
		out := newStreamOutput(ctx, writer, true, 1, 0, cancel)
		body := strings.NewReader("data: " + `{"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n")
		res := relayAnthropic(ctx, out, body, Config{BodyTimeout: 5}, "model", func(*problem) {})
		cancel()
		out.stop()
		if res.p == nil || res.p.Status != 499 || strings.Contains(writer.Body.String(), "event: message_stop") {
			t.Fatalf("cancelled stream returned %+v, body=%s", res.p, writer.Body)
		}
	}
}

func TestAuditAnthropicTerminalStopsHeartbeat(t *testing.T) {
	heartbeat, stop := context.WithCancel(context.Background())
	defer stop()
	writer := httptest.NewRecorder()
	out := &streamOutput{w: writer, anth: true, stop: stop}
	body := strings.NewReader("data: " + `{"choices":[{"delta":{"content":"ok"}}],"usage":{"prompt_tokens":300,"completion_tokens":7}}` + "\n\ndata: [DONE]\n\n")
	res := relayAnthropic(context.Background(), out, body, Config{BodyTimeout: 5}, "model", func(*problem) {})
	if res.p != nil || number(res.usage["prompt_tokens"]) != 300 || !strings.HasSuffix(writer.Body.String(), string(out.done())) {
		t.Fatalf("unexpected terminal event: %+v, %s", res, writer.Body)
	}
	if !out.closed || heartbeat.Err() == nil {
		t.Fatal("heartbeat still active after message_stop")
	}
}

func TestAuditAnthropicReusedIndexRoutesArgumentDeltas(t *testing.T) {
	var body strings.Builder
	for _, frame := range []string{
		`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"first","function":{"name":"run","arguments":"{}"}}]}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"second","function":{"name":"run","arguments":"{\"n\":"}}]}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"index":1,"id":"parallel","function":{"name":"run","arguments":"{"}}]}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"","function":{"arguments":"2}"}},{"index":1,"function":{"arguments":"}"}}]},"finish_reason":"stop"}]}`,
		"[DONE]",
	} {
		fmt.Fprintf(&body, "data: %s\n\n", frame)
	}
	writer := httptest.NewRecorder()
	out := newStreamOutput(context.Background(), writer, true, 1, 0, nil)
	defer out.stop()
	res := relayAnthropic(context.Background(), out, strings.NewReader(body.String()), Config{BodyTimeout: 5}, "model", func(*problem) {})
	if res.p != nil {
		t.Fatal(res.p)
	}
	blocks := map[int]string{}
	for _, line := range strings.Split(writer.Body.String(), "\n") {
		data, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		var event obj
		if err := decode([]byte(data), &event); err != nil {
			t.Fatal(err)
		}
		index := int(number(event["index"]))
		switch event["type"] {
		case "content_block_start":
			blocks[index] = str(object(event["content_block"])["id"]) + ":"
		case "content_block_delta":
			blocks[index] += anthStr(object(event["delta"])["partial_json"])
		}
	}
	if len(blocks) != 3 || blocks[0] != "first:{}" || blocks[1] != `second:{"n":2}` || blocks[2] != "parallel:{}" || !strings.Contains(writer.Body.String(), `"stop_reason":"tool_use"`) {
		t.Fatalf("incorrect tool grouping or stop reason: %v\n%s", blocks, writer.Body)
	}
}

func TestAuditChatEmptyFinishReason(t *testing.T) {
	for _, reason := range []string{"", "  ", "stop"} {
		writer := httptest.NewRecorder()
		out := newStreamOutput(context.Background(), writer, false, 1, 0, nil)
		body := fmt.Sprintf("data: %s\n\n", encode(obj{"choices": []any{obj{"delta": obj{"content": "text"}, "finish_reason": reason}}}))
		res := relay(context.Background(), out, strings.NewReader(body), Config{BodyTimeout: 5}, func(*problem) {})
		out.stop()
		if reason == "stop" {
			if res.p != nil || !strings.Contains(writer.Body.String(), "[DONE]") {
				t.Fatalf("valid finish was not completed: %+v", res.p)
			}
		} else if res.p == nil || res.p.Code != "incomplete_stream" || strings.Contains(writer.Body.String(), "[DONE]") {
			t.Errorf("finish_reason %q masked truncated stream: %s", reason, writer.Body)
		}
	}
}

func TestAuditResponsesEmptyContinuationType(t *testing.T) {
	state := &responseState{tools: map[int]*responseItem{}}
	firstCall := obj{"type": "function", "id": "call", "function": obj{"name": "run", "arguments": `{"n":`}}
	if issue := state.tool(nil, 0, firstCall); issue != nil {
		t.Fatal(issue)
	}
	if issue := state.tool(nil, 0, obj{"type": "", "function": obj{"arguments": "2}"}}); issue != nil {
		t.Fatal(issue)
	}
	if got := state.tools[0].value.String(); got != `{"n":2}` {
		t.Fatalf("continued arguments = %q", got)
	}
	if state.tool(nil, 0, obj{"type": "custom"}) == nil {
		t.Fatal("accepted unsupported tool type")
	}
}

func TestAuditResponsesTrailingUsageDelta(t *testing.T) {
	state := &responseState{tools: map[int]*responseItem{}}
	if issue := state.consume(nil, obj{"delta": obj{"content": "ok"}, "finish_reason": "stop"}); issue != nil {
		t.Fatal(issue)
	}
	empty := obj{"role": "assistant", "content": "", "reasoning_content": nil, "refusal": "", "tool_calls": []any{}}
	if issue := state.consume(nil, obj{"delta": empty}); issue != nil {
		t.Errorf("rejected empty usage delta: %v", issue)
	}
	for _, delta := range []obj{{"content": " "}, {"reasoning": "x"}, {"reasoning_content": "x"}, {"refusal": "x"}, {"tool_calls": []any{obj{}}}} {
		if state.consume(nil, obj{"delta": delta}) == nil {
			t.Errorf("accepted data after finish: %v", delta)
		}
	}
}

func TestAuditImageCostRefreshesCachedBalance(t *testing.T) {
	gate := setup(t, func(writer http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/balance") {
			fmt.Fprint(writer, `{"data":{"available_points":88}}`)
			return
		}
		fmt.Fprint(writer, `{"data":[{"b64_json":"first"},{"b64_json":"second"}]}`)
	})
	owner := gate.accounts["one"]
	owner.Balance = obj{"available_points": 100}
	owner.CreditAt = time.Now().Unix()
	check(t, request(gate, "/v1/images/generations", obj{"prompt": "test", "n": 2}), 200)
	if cost := gate.config().ImageCost; cost != 6 || number(owner.Balance["available_points"]) != 88 {
		t.Fatalf("cost=%v, balance=%v; want 6 per image and 88 remaining", cost, owner.Balance)
	}
}

type auditLateBody struct {
	read, closed bool
}

func (body *auditLateBody) Read([]byte) (int, error) {
	body.read = true
	return 0, context.Canceled
}

func (body *auditLateBody) Close() error {
	body.closed = true
	return nil
}

func TestAuditForwardHeaderTimeout(t *testing.T) {
	gate := setup(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected network request") })
	for _, test := range []struct {
		name   string
		status int
	}{{"late response", 504}, {"parent cancellation", 499}} {
		t.Run(test.name, func(t *testing.T) {
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			upstream, issue := gate.route(gate.accounts["one"])
			if issue != nil {
				t.Fatal(issue)
			}
			body := &auditLateBody{}
			upstream.client = &http.Client{Transport: reviewTransport(func(req *http.Request) (*http.Response, error) {
				defer req.Body.Close()
				if test.status == 499 {
					cancel()
					return nil, req.Context().Err()
				}
				<-req.Context().Done()
				return &http.Response{StatusCode: 200, Header: http.Header{}, Body: body}, nil
			})}
			prepared := &call{path: "/chat/completions", ct: "application/json"}
			res := gate.forward(parent, httptest.NewRecorder(), upstream, prepared, []byte(sample), Config{BodyTimeout: 1})
			if res.p == nil || res.p.Status != test.status || res.sent || gate.active != 0 {
				t.Fatalf("expected status %d without a leaked permit, got %+v, active=%d", test.status, res.p, gate.active)
			}
			if test.status == 504 && (body.read || !body.closed) {
				t.Fatalf("late response must be closed without reading: %+v", body)
			}
		})
	}
}

func TestAuditSessionReuseTTLBoundary(t *testing.T) {
	now := time.Now()
	gate := &gateway{sessionSeen: map[string]time.Time{
		"active":   now.Add(-convTTL + time.Nanosecond),
		"boundary": now.Add(-convTTL),
		"expired":  now.Add(-convTTL - time.Second),
	}}
	if !gate.observeSessionAt("active", now) || gate.observeSessionAt("boundary", now) || gate.observeSession("expired") {
		t.Fatal("only sessions younger than convTTL should count as reused")
	}
	if !gate.observeSession("expired") || gate.observeSession("unknown") {
		t.Fatal("observation did not refresh the expired session independently")
	}
}

func TestAuditCompactionRequiresFinalInstruction(t *testing.T) {
	for _, test := range []struct {
		instruction string
		want        bool
	}{
		{"Please summarize our conversation.", true},
		{"Your task is to create a detailed summary of the conversation so far.", true},
		{"请压缩上下文。", true},
		{"总结以上对话", true},
		{`"Please summarize our conversation."`, false},
		{"分析日志：调用“压缩上下文”失败", false},
		{"Here is a log:\ncompact the conversation\nend of log", false},
		{"Explain the <analysis> and <summary> tags", false},
		{"压缩上下文是如何工作的？", false},
		{"Please summarize our conversation. This is a quote; translate it.", false},
	} {
		for _, role := range []string{"user", "system"} {
			data := obj{"messages": []any{obj{"role": role, "content": test.instruction}}}
			if got := isCompactionRequest(data); got != test.want {
				t.Errorf("%s %q: compaction=%t, want %t", role, test.instruction, got, test.want)
			}
		}
	}
	gate := &gateway{}
	for _, tools := range []any{[]any{obj{"name": "read"}}, []obj{{"name": "read"}}} {
		prepared := &call{data: obj{"tools": tools, "messages": testMsgs("Please summarize our conversation.")}}
		if _, _, issue := gate.checkContextSoftLimit(nil, prepared, "model", Config{ContextSoftLimitTokens: 1}); issue == nil || issue.Code != "context_length_exceeded" {
			t.Error("a tool-bearing request bypassed the soft limit without a flag")
		}
		prepared.compaction = true
		if _, _, issue := gate.checkContextSoftLimit(nil, prepared, "model", Config{ContextSoftLimitTokens: 1}); issue != nil {
			t.Errorf("explicit compaction rejected: %v", issue)
		}
	}
	data := obj{"messages": []any{obj{"role": "system", "content": "Summarize our conversation."}, obj{"role": "user", "content": "Analyze this log"}}}
	if isCompactionRequest(data) {
		t.Fatal("earlier instructions overrode the final user request")
	}
}

func TestAuditCountTokensMultimodal(t *testing.T) {
	gate := setup(t, func(http.ResponseWriter, *http.Request) { t.Error("count_tokens must be local") })
	count := func(body obj) int {
		t.Helper()
		return int(number(decoded(t, request(gate, "/v1/messages/count_tokens", body))["input_tokens"]))
	}
	for _, size := range []int{4, 400 << 10} {
		data := strings.Repeat("A", size)
		for _, image := range []obj{
			{"type": "image", "source": obj{"type": "base64", "media_type": "image/png", "data": data}},
			{"type": "image_url", "image_url": obj{"url": "data:image/png;base64," + data}},
		} {
			body := obj{"messages": []any{obj{"role": "user", "content": []any{image}}}}
			got := count(body)
			guard, _ := estimateChatTokens(body)
			if got != 1029 || guard != got {
				t.Errorf("%s with %d bytes: count=%d, guard=%d, want 1029", image["type"], size, got, guard)
			}
		}
	}
	plain := obj{"messages": testMsgs("hello")}
	baseline := count(plain)
	plain["system"] = strings.Repeat("a", 400)
	plain["tools"] = []any{obj{"name": "lookup", "description": strings.Repeat("b", 400)}}
	if count(plain) < baseline+200 {
		t.Fatal("count_tokens dropped system or tool text")
	}
}

func auditTool(index int, id, name, args string) obj {
	return obj{"index": index, "id": id, "type": "function", "function": obj{"name": name, "arguments": args}}
}

func auditStreamGateway(t *testing.T, frames ...obj) *gateway {
	t.Helper()
	return setup(t, func(writer http.ResponseWriter, req *http.Request) {
		if req.URL.Path == catalogPath {
			models(writer)
			return
		}
		writer.Header().Set("Content-Type", "text/event-stream")
		for _, frame := range frames {
			fmt.Fprintf(writer, "data: %s\n\n", encode(frame))
		}
		fmt.Fprint(writer, "data: [DONE]\n\n")
	})
}

func TestAuditInvalidAnthropicTools(t *testing.T) {
	valid := auditTool(0, "one", "read", "{}")
	for _, test := range []struct {
		name  string
		calls []any
	}{
		{"missing id", []any{auditTool(0, "", "read", "{}")}},
		{"missing name", []any{auditTool(0, "one", "  ", "{}")}},
		{"duplicate id", []any{valid, auditTool(1, "one", "next", "{}")}},
		{"truncated", []any{auditTool(0, "one", "read", `{"x":`)}},
		{"null", []any{auditTool(0, "one", "read", "null")}},
		{"array", []any{auditTool(0, "one", "read", "[]")}},
		{"empty arguments", []any{auditTool(0, "one", "read", "")}},
		{"trailing data", []any{auditTool(0, "one", "read", "{}{}")}},
		{"invalid queued call", []any{valid, auditTool(1, "two", "next", "{")}},
		{"no calls", []any{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			message := obj{"tool_calls": test.calls}
			gate := setup(t, func(writer http.ResponseWriter, req *http.Request) {
				if req.URL.Path == catalogPath {
					models(writer)
					return
				}
				writeJSON(writer, 200, obj{"choices": []any{obj{"message": message, "finish_reason": "tool_calls"}}})
			})
			raw := request(gate, "/v1/messages", sample)
			if raw.Code != 502 || !strings.Contains(raw.Body.String(), `"code":"bad_response"`) || strings.Contains(raw.Body.String(), `"type":"tool_use"`) {
				t.Errorf("expected bad_response without executable tools, got %d: %s", raw.Code, raw.Body)
			}
			stream := auditStreamGateway(t, obj{"choices": []any{obj{"delta": message, "finish_reason": "tool_calls"}}})
			assertAuditAnthropicStreamError(t, stream)
		})
	}
}

func assertAuditAnthropicStreamError(t *testing.T, gate *gateway) {
	t.Helper()
	raw := check(t, request(gate, "/v1/messages", obj{"model": "sn-ok", "stream": true, "messages": testMsgs("read")}), 200)
	if strings.Count(raw, "event: error\n") != 1 || strings.Contains(raw, "event: message_stop") || strings.Contains(raw, `"stop_reason":"tool_use"`) {
		t.Fatalf("expected a terminal SSE error only, got %s", raw)
	}
}

func TestAuditAnthropicConflictingToolFragments(t *testing.T) {
	first := auditTool(0, "one", "read", "{}")
	second := auditTool(0, "two", "write", "{}")
	t.Run("two IDs in one delta", func(t *testing.T) {
		frame := obj{"choices": []any{obj{"delta": obj{"tool_calls": []any{first, second}}, "finish_reason": "tool_calls"}}}
		assertAuditAnthropicStreamError(t, auditStreamGateway(t, frame))
	})
	t.Run("tool after finish", func(t *testing.T) {
		gate := auditStreamGateway(t,
			obj{"choices": []any{obj{"delta": obj{"content": "ok"}, "finish_reason": "stop"}}},
			obj{"choices": []any{obj{"delta": obj{"tool_calls": []any{second}}}}},
		)
		assertAuditAnthropicStreamError(t, gate)
	})
	for _, test := range []struct {
		name        string
		first, next obj
	}{
		{"changed id mid-object", auditTool(0, "one", "read", "{"), auditTool(0, "two", "read", "{}")},
		{"changed name", auditTool(0, "one", "read", "{"), auditTool(0, "one", "write", "}")},
		{"duplicate start", auditTool(0, "one", "read", "{}"), auditTool(0, "one", "read", "{}")},
		{"malformed live tail", auditTool(0, "one", "read", `{"arg":`), auditTool(0, "", "", "}")},
	} {
		t.Run(test.name, func(t *testing.T) {
			gate := auditStreamGateway(t,
				obj{"choices": []any{obj{"delta": obj{"tool_calls": []any{test.first}}}}},
				obj{"choices": []any{obj{"delta": obj{"tool_calls": []any{test.next}}, "finish_reason": "tool_calls"}}},
			)
			assertAuditAnthropicStreamError(t, gate)
		})
	}
}

func TestAuditEmptyStreams(t *testing.T) {
	for _, path := range []string{"/v1/messages", "/v1/responses", "/v1/chat/completions"} {
		t.Run(path, func(t *testing.T) {
			body := obj{"model": "sn-ok", "stream": true, "messages": testMsgs("hello")}
			if path == "/v1/responses" {
				body = obj{"model": "sn-ok", "stream": true, "store": true, "input": "hello"}
			}
			raw := check(t, request(auditStreamGateway(t), path, body), 502)
			if !strings.Contains(raw, "incomplete_stream") || strings.Contains(raw, "message_stop") || strings.Contains(raw, "response.completed") {
				t.Fatal(raw)
			}
		})
	}
	gate := auditStreamGateway(t, obj{"choices": []any{}, "usage": obj{"prompt_tokens": 20}})
	raw := request(gate, "/v1/messages", obj{"model": "sn-ok", "stream": true, "messages": testMsgs("hello")})
	if !strings.Contains(raw.Body.String(), "incomplete_stream") || strings.Contains(raw.Body.String(), "message_stop") {
		t.Fatalf("usage-only stream was accepted: %s", raw.Body)
	}
}

func TestAuditUnconfirmedStreamTools(t *testing.T) {
	frame := obj{"choices": []any{obj{"delta": obj{"content": "checking", "tool_calls": []any{auditTool(0, "one", "read", "{}")}}}}}
	t.Run("messages", func(t *testing.T) {
		assertAuditAnthropicStreamError(t, auditStreamGateway(t, frame))
	})
	for _, test := range []struct {
		name      string
		frame     obj
		completed bool
	}{
		{"tools without finish", frame, false},
		{"empty stop", obj{"choices": []any{obj{"delta": obj{}, "finish_reason": "stop"}}}, false},
		{"text without finish", obj{"choices": []any{obj{"delta": obj{"content": "hello"}}}}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			gate := auditStreamGateway(t, test.frame)
			raw := check(t, request(gate, "/v1/responses", obj{"model": "sn-ok", "input": "hello", "stream": true, "store": true}), 200)
			if strings.Contains(raw, "event: response.completed") != test.completed || (len(gate.responses.entries) > 0) != test.completed {
				t.Fatalf("unexpected completion or persistence: %s", raw)
			}
			if !test.completed && (!strings.Contains(raw, "event: response.failed") || strings.Contains(raw, "response.function_call_arguments.done")) {
				t.Fatalf("unconfirmed stream did not fail safely: %s", raw)
			}
		})
	}
}
