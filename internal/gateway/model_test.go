package gateway

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRetrieveModelEndpointAndAlias(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		t.Errorf("unexpected upstream request %s", r.URL.Path)
	})
	for _, tc := range []struct {
		path string
		code int
		id   string
	}{
		{"/v1/models/sn-ok", 200, "sn-ok"},
		{"/v1/models/raccoon-chat-ml-5-5", 200, "raccoon-chat-ml-5-5"},
		{"/v1/models/missing-model", 404, ""},
	} {
		w := request(g, tc.path, nil)
		if w.Code != tc.code {
			t.Fatalf("%s status=%d body=%s", tc.path, w.Code, w.Body.String())
		}
		if tc.id != "" {
			var m obj
			if decode(w.Body.Bytes(), &m) != nil || str(m["id"]) != tc.id || str(m["object"]) != "model" || str(m["type"]) != "model" || str(m["display_name"]) != tc.id {
				t.Fatalf("unexpected model response for %s: %s", tc.path, w.Body.String())
			}
		}
	}
	g.cfg.Config.Aliases = map[string]string{"claude-opus-5": "sn-ok"}
	w := request(g, "/v1/models/claude-opus-5", nil)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"alias_of":"sn-ok"`) {
		t.Fatalf("alias lookup failed: %d %s", w.Code, w.Body.String())
	}
}

func TestModelProbeMatchesChatResolution(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != catalogPath {
			t.Errorf("probe made unexpected request %s", r.URL.Path)
		}
		models(w)
	})
	g.cfg.Config.Aliases = map[string]string{
		"claude-opus-5": "other", "claude-*": "sn-ok", "sn-*": "other",
		"alias-of-alias": "claude-opus-5",
	}
	for _, tc := range []struct{ path, id, target string }{
		{"/v1/models/claude-opus-5", "claude-opus-5", "other-p"},
		{"/v1/v1/models/claude-sonnet/", "claude-sonnet", "sn-ok"},
		{"/v1/models/sn%2Dok", "sn-ok", "other-p"},
	} {
		m := decoded(t, request(g, tc.path, nil))
		if m["id"] != tc.id || m["alias_of"] != tc.target {
			t.Errorf("%s resolved to %v, want target %s", tc.path, m, tc.target)
		}
	}
	for _, id := range []string{"alias-of-alias", "unknown", "sn%252Dok"} {
		r := httptest.NewRequest("GET", "/v1/models/"+id, nil)
		r.Header.Set("X-Api-Key", "gateway")
		r.Header.Set("Anthropic-Version", "2023-06-01")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, r)
		var body obj
		if w.Code != 404 || decode(w.Body.Bytes(), &body) != nil || body["type"] != "error" || object(body["error"])["type"] != "not_found_error" {
			t.Errorf("%s: expected Anthropic 404, got %d %s", id, w.Code, w.Body)
		}
	}
}
