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
	body := strings.NewReader("data: " + `{"choices":[],"usage":{"prompt_tokens":300,"completion_tokens":7}}` + "\n\ndata: [DONE]\n\n")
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
