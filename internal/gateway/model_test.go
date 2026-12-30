package gateway

import (
	"net/http"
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
