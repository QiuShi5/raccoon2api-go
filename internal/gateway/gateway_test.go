package gateway

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const catalogPath = "/api/web/llm/v2/model_catalog"
const chatPath = "/api/web/llm/v2/chat/completions"
const msgPath = "/api/web/llm/v2/messages"
const sample = `{"model":"sn-ok","messages":[{"role":"user","content":"hello"}]}`
const complete = `{"model":"actual","choices":[{"message":{"content":"hello","provider_specific_fields":{"test":1}}},{"message":{"content":"world"}}],"usage":{"prompt_tokens_details":{"cached_tokens":3},"completion_tokens_details":{"reasoning_tokens":2}}}`

func setup(t *testing.T, fn http.HandlerFunc) *gateway {
	t.Helper()
	s := httptest.NewServer(fn)
	t.Cleanup(s.Close)
	t.Setenv("WB_RACCOON_ORIGIN", s.URL)
	for _, k := range []string{"LLM_BASE", "AUTH_BASE", "POINTS_BASE", "POINTS_V2_BASE"} {
		t.Setenv("WB_RACCOON_"+k, "")
	}
	t.Setenv("RACCOON_CHAT_DEADLINE_SECONDS", "360")
	g, e := newGateway(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	g.key = "gateway"
	g.password = "admin"
	g.cfg.Config.Enabled = true
	_, e = g.importOne(obj{"uid": "one", "access_token": "up-token", "refresh_token": "rotating"})
	if e != nil {
		t.Fatal(e)
	}
	return g
}
func request(g *gateway, path string, data any) *httptest.ResponseRecorder {
	var body []byte
	if s, ok := data.(string); ok {
		body = []byte(s)
	} else if data != nil {
		body = encode(data)
	}
	method := "GET"
	if data != nil {
		method = "POST"
	}
	r := httptest.NewRequest(method, path, bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if strings.HasPrefix(path, "/admin/") {
		r.Header.Set("Authorization", "Bearer admin")
	} else if strings.Contains(path, "messages") {
		r.Header.Set("x-api-key", "gateway")
	} else {
		r.Header.Set("Authorization", "Bearer gateway")
	}
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	return w
}
func check(t *testing.T, w *httptest.ResponseRecorder, status int) string {
	t.Helper()
	if w.Code != status {
		t.Fatalf("status %d want %d: %s", w.Code, status, w.Body)
	}
	return w.Body.String()
}
func models(w http.ResponseWriter) {
	fmt.Fprint(w, `{"code":0,"data":{"categories":[{"models":[{"model_name":"sn-ok","visible":false},{"model_name":"other-p"},{"model_name":"raccoon-8c4485"}]}]}}`)
}
func TestNativeProtocols(t *testing.T) {
	for _, anth := range []bool{false, true} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("anthropic_%t_stream_%t", anth, stream), func(t *testing.T) {
				path, up := "/v1/chat/completions", chatPath
				if anth {
					path = "/v1/messages"
				}
				output := complete
				if stream {
					output = "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\ndata: [DONE]\n\n"
				}
				var ua string
				var mu sync.Mutex
				g := setup(t, func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					defer mu.Unlock()
					if r.Header.Get("Authorization") != "Bearer up-token" {
						t.Error("bad auth")
					}
					if ua == "" {
						ua = r.UserAgent()
					}
					if ua == "" || ua != r.UserAgent() {
						t.Error("UA changed")
					}
					if r.URL.Path == catalogPath {
						models(w)
						return
					}
					if r.URL.Path != up || r.Method != "POST" {
						t.Errorf("bad path %s", r.URL.Path)
					}
					var m obj
					b, _ := io.ReadAll(r.Body)
					_ = decode(b, &m)
					if m["model"] != "sn-ok" || m["stream"] != stream || str(m["temperature"]) != "0.25" || str(m["max_tokens"]) != "16" || m["tools"] == nil {
						t.Errorf("wrong body %s", b)
					}
					for _, key := range []string{"reasoning_effort", "raccoon_thinking_level", "thinking", "reasoning", "extra_body", "output_config"} {
						if m[key] != nil {
							t.Error("leaked " + key)
						}
					}
					if stream {
						w.Header().Set("Content-Type", "text/event-stream")
					}
					fmt.Fprint(w, output)
				})
				body := obj{"model": "sn-ok", "messages": []obj{{"role": "user", "content": "hi"}}, "stream": stream, "temperature": 0.25, "max_tokens": 16, "reasoning_effort": "low", "reasoning": obj{"effort": "high"}, "extra_body": obj{"thinking": true}, "thinking": obj{"type": "enabled"}, "raccoon_thinking_level": "level_2", "output_config": obj{"effort": "high"}, "tools": []obj{{"name": "test"}}}
				got := check(t, request(g, path, body), 200)
				if !anth && got != output {
					t.Fatalf("altered OpenAI response %q", got)
				}
				if anth {
					if stream && (!strings.Contains(got, "message_start") || !strings.Contains(got, "text_delta") || !strings.Contains(got, "message_stop")) {
						t.Fatalf("expected translated Anthropic SSE, got %q", got)
					}
					if !stream && (!strings.Contains(got, `"type":"message"`) || !strings.Contains(got, `"text":"hello"`)) {
						t.Fatalf("expected translated Anthropic JSON, got %q", got)
					}
				}
			})
		}
	}
}

func TestStrictCatalog(t *testing.T) {
	for _, test := range []struct {
		name     string
		catalog  int
		id, want string
		status   int
	}{
		{"unknown", 200, "fake", "", 400}, {"empty", 204, "fake", "", 503}, {"outage", 503, "fake", "", 503}, {"default", 200, "", defaultModel, 200}, {"builtin", 200, defaultAlias, defaultModel, 200}, {"paid", 200, "other", "other-p", 200}, {"wildcard", 200, "claude-abc", "sn-ok", 200}, {"unknown_alias", 200, "bad", "", 400}} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == catalogPath {
					if test.catalog == 200 {
						models(w)
					} else if test.catalog == 204 {
						fmt.Fprint(w, `{"data":{"models":[]}}`)
					} else {
						w.WriteHeader(test.catalog)
					}
					return
				}
				calls.Add(1)
				b, _ := io.ReadAll(r.Body)
				var m obj
				_ = decode(b, &m)
				if m["model"] != test.want {
					t.Error("wrong model", m["model"])
				}
				fmt.Fprint(w, complete)
			})
			g.cfg.Config.Aliases = map[string]string{"claude-*": "sn-ok", "bad": "not-real"}
			w := request(g, "/v1/chat/completions", obj{"model": test.id, "messages": []obj{{"role": "user", "content": "hello"}}})
			check(t, w, test.status)
			if test.status != 200 && calls.Load() != 0 {
				t.Fatal("unknown request reached inference")
			}
		})
	}
}
func TestRefreshAndBalance(t *testing.T) {
	var refresh atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/web/auth/v1/refresh":
			refresh.Add(1)
			data, _ := io.ReadAll(r.Body)
			if !strings.Contains(string(data), "rotating") {
				t.Error("missing refresh token")
			}
			fmt.Fprintf(w, `{"data":{"access_token":"new-at","refresh_token":"new-rt","expires_at":%d}}`, time.Now().Unix()+7200)
		case "/api/web/points/v1/balance":
			if r.Header.Get("Authorization") != "Bearer new-at" {
				t.Error("stale token")
			}
			fmt.Fprint(w, `{"code":0,"data":{"available_points":45,"daily_points":1,"monthly_points":2,"reward_points":3,"topup_points":4,"topup_frozen":5}}`)
		case "/api/web/points/v1/bills":
			fmt.Fprint(w, `{"data":{"items":[]}}`)
		default:
			t.Error("unexpected path", r.URL.Path)
		}
	})
	a := g.all()[0]
	a.Exp = time.Now().Unix() - 10
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if e := g.token(context.Background(), a, ""); e != nil {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	out := check(t, request(g, "/admin/accounts/credits", obj{"uid": "one"}), 200)
	if !strings.Contains(out, `"topup_frozen":5`) || refresh.Load() != 1 {
		t.Fatalf("refresh count %d %s", refresh.Load(), out)
	}
	next, e := newGateway(g.dir)
	if e != nil {
		t.Fatal(e)
	}
	n := next.all()[0]
	if n.Access != "new-at" || n.Refresh != "new-rt" || n.UA != a.UA {
		t.Error("credential persistence")
	}
}
func TestProxyPool(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected direct connection") })
	var proxied atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !r.URL.IsAbs() || r.Header.Get("Proxy-Authorization") == "" {
			t.Error("expected authenticated proxy")
		}
		proxied.Add(1)
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		fmt.Fprint(w, complete)
	}))
	defer proxy.Close()
	address := strings.Replace(proxy.URL, "http://", "http://agent:verysecret@", 1)
	slots := []Slot{{"p1", "test", address, true, 1}, {"p2", "test", address, true, 1}}
	check(t, request(g, "/admin/settings", obj{"proxy_slots": slots}), 200)
	check(t, request(g, "/admin/accounts/import", obj{"uid": "two", "access_token": "different-at"}), 200)
	a, b := g.all()[0], g.all()[1]
	if a.Slot == b.Slot || a.UA == b.UA {
		t.Fatal("slots / identity not independent")
	}
	check(t, request(g, "/admin/accounts/import", obj{"uid": "three", "access_token": "third"}), 400)
	check(t, request(g, "/admin/accounts/user-agent", obj{"uid": "two", "user_agent": a.UA}), 400)
	check(t, request(g, "/v1/chat/completions", sample), 200)
	if proxied.Load() != 2 {
		t.Error("expected catalog and chat through proxy")
	}
	state := check(t, request(g, "/admin/state", nil), 200)
	for _, s := range []string{"up-token", "rotating", "verysecret", "different-at"} {
		if strings.Contains(state, s) {
			t.Fatal("secret leaked")
		}
	}
	for i := range slots {
		slots[i].Enabled = false
	}
	check(t, request(g, "/admin/settings", obj{"proxy_slots": slots}), 200)
	check(t, request(g, "/v1/chat/completions", sample), 503)
	if e := g.settings(obj{"proxy_slots": []Slot{}}); e == nil {
		t.Fatal("removed bound proxy")
	}
}
func TestImages(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/web/llm/v2/images/gen":
			b, _ := io.ReadAll(r.Body)
			if strings.Contains(string(b), "model") || !strings.Contains(string(b), "3840x2160") {
				t.Error(string(b))
			}
		case "/api/web/llm/v2/images/edits":
			f, _, e := r.FormFile("image")
			if e != nil {
				t.Error(e)
			} else {
				f.Close()
			}
		default:
			t.Error("bad image path")
		}
		fmt.Fprint(w, `{"data":[{"b64_json":"abc"}]}`)
	})
	check(t, request(g, "/v1/images/generations", obj{"prompt": "design", "model": "dall-e-3", "size": "7680x4320"}), 200)
	check(t, request(g, "/v1/images/edits", obj{"prompt": "design", "image": "data:image/png;base64,iVBORw0KGgoAAAANSUhEUg=="}), 200)
	check(t, request(g, "/v1/images/edits", obj{"prompt": "design", "image": "http://127.0.0.1/"}), 400)
}
func TestAdminAndUsage(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		fmt.Fprint(w, complete)
	})
	for _, path := range []string{"/admin/state", "/v1/models"} {
		w := httptest.NewRecorder()
		g.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		check(t, w, 401)
	}
	check(t, request(g, "/admin/desktop/scan", nil), 404)
	check(t, request(g, "/admin/accounts/import", obj{"uid": "../test", "access_token": "bad"}), 400)
	check(t, request(g, "/v1/models", nil), 200)
	check(t, request(g, "/v1/messages/count_tokens", sample), 200)
	check(t, request(g, "/admin/settings", obj{"raccoon": obj{"hourly_limit": 1}}), 200)
	check(t, request(g, "/v1/chat/completions", sample), 200)
	check(t, request(g, "/v1/chat/completions", sample), 429)
	log := check(t, request(g, "/admin/usage", nil), 200)
	if strings.Contains(log, "hello") || !strings.Contains(log, `"requests":2`) {
		t.Fatal(log)
	}
	if _, e := os.Stat(g.path("one")); e != nil {
		t.Fatal(e)
	}
}
func TestStreamAbort(t *testing.T) {
	for _, anth := range []bool{false, true} {
		g := setup(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == catalogPath {
				models(w)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"type\":\"ping\"}\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
			case <-time.After(4 * time.Second):
			}
		})
		g.cfg.Config.Deadline = 1
		start := time.Now()
		if anth {
			w := request(g, "/v1/messages", strings.Replace(sample, "{", `{"stream":true,`, 1))
			check(t, w, 504)
			if time.Since(start) > 2500*time.Millisecond || !strings.Contains(w.Body.String(), "timeout") {
				t.Fatalf("bad anthropic pre-content timeout: %s", w.Body.String())
			}
			continue
		}
		path, term := "/v1/chat/completions", "[DONE]"
		out := check(t, request(g, path, strings.Replace(sample, "{", `{"stream":true,`, 1)), 200)
		if time.Since(start) > 2500*time.Millisecond || !strings.Contains(out, "timeout") || strings.Count(out, term) != 1 {
			t.Fatalf("bad stream deadline %s", out)
		}
	}
}
