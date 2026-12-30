package gateway

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestConversationDynamicSystemAndSlidingWindow(t *testing.T) {
	tr := newConvTracker()
	full := []any{obj{"role": "system", "content": "policy-1"}, obj{"role": "user", "content": "q1"}, obj{"role": "assistant", "content": "a1"}, obj{"role": "user", "content": "q2"}}
	a := tr.token(full)
	full[0] = obj{"role": "system", "content": "policy-rotated"}
	if got := tr.token(full); got != a {
		t.Fatalf("dynamic system prompt changed session: %q != %q", got, a)
	}
	cacheTracker := newConvTracker()
	withCache := []any{obj{"role": "user", "content": []any{obj{"type": "text", "text": "q1", "cache_control": obj{"type": "ephemeral"}}}}, obj{"role": "assistant", "content": "a1"}, obj{"role": "user", "content": "q2"}}
	withoutCache := []any{obj{"role": "user", "content": []any{obj{"type": "text", "text": "q1"}}}, obj{"role": "assistant", "content": "a1"}, obj{"role": "user", "content": "q2"}}
	if got := cacheTracker.token(withCache); got != cacheTracker.token(withoutCache) {
		t.Fatal("volatile nested cache metadata changed session")
	}
	window := []any{obj{"role": "user", "content": "q2"}, obj{"role": "assistant", "content": "a2"}, obj{"role": "user", "content": "q3"}}
	if got := tr.token(window); got != a {
		t.Fatalf("sliding window did not keep session: %q != %q", got, a)
	}
	if got := tr.token([]any{obj{"role": "user", "content": "unrelated"}}); got == a {
		t.Fatal("unrelated latest-only message joined an existing session")
	}
}

func TestSessionSourcesAndBodySanitization(t *testing.T) {
	for _, tc := range []struct {
		name, header, body, wantSource string
	}{
		{"conversation-header", "X-Conversation-ID", "{}", "x-conversation-id"},
		{"claude-header", "X-Claude-Code-Session-ID", "{}", "x-claude-code-session-id"},
		{"body", "", `{"session_id":"body-session"}`, "body.session_id"},
		{"metadata", "", `{"metadata":{"conversation_id":"meta-session"}}`, "metadata.conversation_id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader([]byte(tc.body)))
			if tc.header != "" {
				r.Header.Set(tc.header, "header-session")
			}
			var data obj
			if err := decode([]byte(tc.body), &data); err != nil {
				t.Fatal(err)
			}
			got, source := requestSessionID(r, data)
			if got == "" || source != tc.wantSource {
				t.Fatalf("session=%q source=%q", got, source)
			}
			if _, ok := data["session_id"]; ok {
				t.Fatal("session_id leaked into upstream body")
			}
			if _, ok := data["conversation_id"]; ok {
				t.Fatal("conversation_id leaked into upstream body")
			}
			if md := object(data["metadata"]); md != nil {
				if _, ok := md["session_id"]; ok {
					t.Fatal("metadata session_id leaked into upstream body")
				}
				if _, ok := md["conversation_id"]; ok {
					t.Fatal("metadata conversation_id leaked into upstream body")
				}
			}
		})
	}
}

func TestSessionJournalRestoresTokenWithoutMessageText(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { models(w) })
	msgs := testMsgs("private journal phrase", "assistant answer")
	want := g.sessionToken(msgs)
	b, err := os.ReadFile(filepath.Join(g.dir, "sessions.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "private journal phrase") || strings.Contains(string(b), "assistant answer") {
		t.Fatal("session journal contains message text")
	}
	restarted, err := newGateway(g.dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := restarted.sessionToken(msgs); got != want {
		t.Fatalf("restored session token changed: %q != %q", got, want)
	}
}
