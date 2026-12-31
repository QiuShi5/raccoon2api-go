package gateway

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestChatFailoverSettings(t *testing.T) {
	g := localAccounts(t)
	if c := g.config(); c.Failover || c.FailoverRetries != 1 || c.Failover5xx {
		t.Fatal("expected opt-in failover with one retry and 5xx off")
	}
	if err := atomicSave(filepath.Join(g.dir, "settings.json"), obj{"raccoon": obj{"chat_failover": true}}); err != nil {
		t.Fatal(err)
	}
	legacy, err := newGateway(g.dir)
	if err != nil || !legacy.config().Failover || legacy.config().FailoverRetries != 1 || legacy.config().Failover5xx {
		t.Fatal("legacy failover setting must not enable 5xx retries", err)
	}
	legacy.password = "admin"
	for _, n := range []int{10, 0} {
		got := decoded(t, request(legacy, "/admin/settings", obj{"raccoon": obj{"chat_failover_retries": n}}))
		if c := object(got["raccoon"]); c["chat_failover"] != true || str(c["chat_failover_retries"]) != fmt.Sprint(n) {
			t.Fatal("wrong settings response", c)
		}
	}
	for _, invalid := range []any{-1, 11, 1.5, "3", true, nil} {
		check(t, request(legacy, "/admin/settings", obj{"chat_failover_retries": invalid}), 400)
	}
	for _, invalid := range []any{"true", 1, 0, nil} {
		check(t, request(legacy, "/admin/settings", obj{"chat_failover_5xx": invalid}), 400)
	}
	got := decoded(t, request(legacy, "/admin/settings", obj{"chat_failover_5xx": true}))
	if object(got["raccoon"])["chat_failover_5xx"] != true || !legacy.config().Failover5xx {
		t.Fatal("5xx opt-in was not applied", got)
	}
	next, err := newGateway(g.dir)
	if err != nil || !next.config().Failover || !next.config().Failover5xx || next.config().FailoverRetries != 0 || legacy.config().FailoverRetries != 0 {
		t.Fatal("explicit zero or 5xx setting was not preserved", err)
	}
}

func configureChatFailover(t *testing.T, g *gateway, enabled bool, retries int, allow5xx ...bool) {
	t.Helper()
	for _, uid := range []string{"second", "third"} {
		if _, err := g.importOne(obj{"uid": uid, "access_token": uid}); err != nil {
			t.Fatal(err)
		}
	}
	on5xx := false
	if len(allow5xx) > 0 {
		on5xx = allow5xx[0]
	}
	check(t, request(g, "/admin/settings", obj{"chat_failover": enabled, "chat_failover_retries": retries, "chat_failover_5xx": on5xx}), 200)
}

func TestChatFailoverRetryCount(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled bool
		retries int
		want    int
		posts   int
	}{
		{"disabled", false, 2, 402, 1},
		{"zero", true, 0, 402, 1},
		{"limit", true, 1, 402, 2},
		{"third_account_succeeds", true, 2, 200, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == catalogPath {
					models(w)
					return
				}
				posts.Add(1)
				switch bearer(r) {
				case "up-token":
					w.WriteHeader(402)
					fmt.Fprint(w, `{"error":{"code":"1000007"}}`)
				case "second":
					w.WriteHeader(402)
					fmt.Fprint(w, `{"error":{"code":"14018"}}`)
				case "third":
					fmt.Fprint(w, complete)
				default:
					t.Error("unexpected account")
				}
			})
			configureChatFailover(t, g, tc.enabled, tc.retries)
			check(t, request(g, "/v1/chat/completions", sample), tc.want)
			if int(posts.Load()) != tc.posts || len(g.usageRows) != 1 {
				t.Fatalf("posts=%d usage=%v", posts.Load(), g.usageRows)
			}
			row := g.usageRows[0]
			if row["attempts"] != tc.posts || row["upstream_posts"] != tc.posts || row["account"] != []string{"one", "second", "third"}[tc.posts-1] {
				t.Fatal(row)
			}
			if tc.posts == 3 && (row["previous_account"] != "second" || row["failover_reason"] != "14018" ||
				g.accounts["one"].Hold != "credits" || g.accounts["second"].Hold != "credits") {
				t.Fatal(row)
			}
			if g.inflight != 0 || g.active != 0 || len(g.outbound) != 0 {
				t.Fatal("leaked inference or outbound slot")
			}
			for _, a := range g.accounts {
				if a.busy != 0 || a.active != 0 {
					t.Fatalf("account %s is still busy", a.UID)
				}
			}
		})
	}
}

func TestChatFailoverDialExhaustsDistinctAccounts(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != catalogPath {
			t.Error("inference reached the server despite dial failure")
		}
		models(w)
	})
	configureChatFailover(t, g, true, 10)
	var dialed []string
	g.clients[""] = &http.Client{Transport: reviewTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != chatPath {
			return http.DefaultTransport.RoundTrip(r)
		}
		dialed = append(dialed, bearer(r))
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: io.ErrClosedPipe}
	})}
	check(t, request(g, "/v1/chat/completions", sample), 502)
	if !slices.Equal(dialed, []string{"up-token", "second", "third"}) || len(g.usageRows) != 1 {
		t.Fatalf("dial attempts %v, usage=%v", dialed, g.usageRows)
	}
	row := g.usageRows[0]
	if row["attempts"] != 3 || row["upstream_posts"] != 0 || row["error"] != "transport" {
		t.Fatal(row)
	}
	for _, a := range g.accounts {
		if a.Failures != 1 || a.Until != 0 || a.busy != 0 || a.active != 0 {
			t.Fatalf("unexpected account state for %s after one dial failure", a.UID)
		}
	}
}

func TestChatFailoverSkipsCoolingAccount(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if bearer(r) == "second" {
			t.Error("contacted a cooling account")
		}
		if r.URL.Path == catalogPath {
			models(w)
		} else if bearer(r) == "up-token" {
			http.Error(w, "unavailable", 503)
		} else {
			fmt.Fprint(w, complete)
		}
	})
	configureChatFailover(t, g, true, 1, true)
	g.cfg.Config.Threshold = 1
	g.accounts["second"].Until = time.Now().Unix() + 60
	check(t, request(g, "/v1/chat/completions", sample), 200)
	row := g.usageRows[0]
	if row["attempts"] != 2 || row["account"] != "third" || g.accounts["one"].Until <= time.Now().Unix() {
		t.Fatal("cooldown or retry budget was not respected", row)
	}
}

func TestChatFailoverServiceErrors(t *testing.T) {
	for _, tc := range []struct{ path, body, end string }{
		{"/v1/chat/completions", sample, `"hello"`},
		{"/v1/messages", `{"model":"sn-ok","max_tokens":50,"stream":true,"messages":[{"role":"user","content":"hi"}]}`, "event: message_stop"},
		{"/v1/responses", `{"model":"sn-ok","input":"hi","stream":true}`, "event: response.completed"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			var posts atomic.Int32
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == catalogPath {
					models(w)
					return
				}
				posts.Add(1)
				switch bearer(r) {
				case "up-token":
					http.Error(w, "temporarily unavailable", 503)
				case "second":
					w.WriteHeader(502)
					fmt.Fprint(w, `{"error":{"code":200901}}`)
				case "third":
					if !strings.Contains(tc.body, `"stream":true`) {
						fmt.Fprint(w, complete)
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
				}
			})
			configureChatFailover(t, g, true, 2, true)
			body := check(t, request(g, tc.path, tc.body), 200)
			if posts.Load() != 3 || !strings.Contains(body, tc.end) || strings.Contains(body, "temporarily unavailable") {
				t.Fatalf("posts=%d body=%s", posts.Load(), body)
			}
			if g.accounts["one"].Failures != 1 || g.accounts["second"].Failures != 1 || g.accounts["third"].Failures != 0 {
				t.Fatal("account failure counters were not independent")
			}
		})
	}
}

func TestChatFailoverNoReplay(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		status     int
		want       int
	}{
		{"usage", `{"usage":{}}`, 503, 503},
		{"content", `{"content":"partial"}`, 502, 502},
		{"nested_output", `{"data":{"choices":[]}}`, 500, 500},
		{"partial_message", `{"message":{"content":"partial"}}`, 502, 502},
		{"edge_header", `{"error":"blocked"}`, 503, 503},
		{"nested_filter", `{"code":503,"data":{"error_code":100041}}`, 503, 400},
		{"nested_limit", `{"data":{"code":"rate_limit_error"}}`, 503, 429},
		{"text_limit", `[200103]`, 503, 429},
		{"context_code", `{"error":{"code":"context_length_exceeded"}}`, 503, 400},
		{"policy_code", `{"error":{"code":"policy_block"}}`, 503, 403},
		{"service_and_limit", `{"code":200905,"error":{"code":200113}}`, 503, 429},
		{"service_and_quota", `{"code":200905,"error":{"code":1000007}}`, 503, 402},
		{"service_and_auth_status", `{"error":{"code":200905}}`, 401, 502},
		{"sse_error_response", "event: error\ndata: {\"error\":{\"code\":200905}}\n\n", 503, 503},
		{"context", `{"error":{"message":"prompt is too long"}}`, 503, 400},
		{"malformed_success", `not a completion`, 200, 502},
		{"image", `{"error":"unavailable"}`, 503, 503},
		{"stream", "data: {\"choices\":[{\"delta\":{\"content\":\"started\"}}]}\n\nevent: error\ndata: {\"error\":{\"code\":200905}}\n\n", 200, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == catalogPath {
					models(w)
					return
				}
				posts.Add(1)
				if tc.name == "stream" || tc.name == "sse_error_response" {
					w.Header().Set("Content-Type", "text/event-stream")
				}
				if tc.name == "edge_header" {
					w.Header().Set("X-TT-System-Error", "3")
				}
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			})
			configureChatFailover(t, g, true, 2, true)
			path, payload := "/v1/chat/completions", sample
			switch tc.name {
			case "image":
				path, payload = "/v1/images/generations", `{"prompt":"hello"}`
			case "stream":
				payload = strings.Replace(sample, "{", `{"stream":true,`, 1)
			}
			body := check(t, request(g, path, payload), tc.want)
			if posts.Load() != 1 || tc.name == "stream" && !strings.Contains(body, "200905") {
				t.Fatalf("posts=%d body=%s", posts.Load(), body)
			}
		})
	}
}

func TestChatFailoverStopsAfterHeartbeat(t *testing.T) {
	gate := make(chan struct{})
	var posts atomic.Int32
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		posts.Add(1)
		select {
		case <-gate:
			http.Error(w, "unavailable", 503)
		case <-r.Context().Done():
		}
	})
	configureChatFailover(t, g, true, 2, true)
	g.cfg.Config.Heartbeat = 1
	srv := httptest.NewServer(g)
	defer srv.Close()
	client := srv.Client()
	client.Timeout = 5 * time.Second
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(strings.Replace(sample, "{", `{"stream":true,`, 1)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer gateway")
	resp, err := client.Do(req)
	close(gate) // The first heartbeat committed the client's stream.
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || posts.Load() != 1 || !strings.HasPrefix(string(body), ": keep-alive") || !strings.Contains(string(body), "upstream_error") {
		t.Fatalf("posts=%d body=%s err=%v", posts.Load(), body, err)
	}
}

func TestChatFailoverLimitChangedDuringSelection(t *testing.T) {
	for _, phase := range []string{"catalog", "refresh"} {
		t.Run(phase, func(t *testing.T) {
			var posts atomic.Int32
			var current atomic.Pointer[gateway]
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if bearer(r) == "second" && (phase == "catalog" && r.URL.Path == catalogPath ||
					phase == "refresh" && strings.HasSuffix(r.URL.Path, "/refresh")) {
					if err := current.Load().settings(obj{"chat_failover_retries": 0}); err != nil {
						t.Error(err)
					}
				}
				switch r.URL.Path {
				case catalogPath:
					models(w)
				case chatPath:
					posts.Add(1)
					http.Error(w, "unavailable", 503)
				default:
					fmt.Fprint(w, `{"data":{"access_token":"fresh"}}`)
				}
			})
			current.Store(g)
			configureChatFailover(t, g, true, 2, true)
			second := g.accounts["second"]
			if phase == "refresh" {
				// A cached catalog delays the token check until after selection.
				second.models = map[string]obj{"sn-ok": {"id": "sn-ok"}}
				second.fetched = time.Now()
				second.Exp = time.Now().Unix() + 5
				second.Refresh = "rotating"
			}
			check(t, request(g, "/v1/chat/completions", sample), 503)
			row := g.usageRows[0]
			if posts.Load() != 1 || g.config().FailoverRetries != 0 || row["attempts"] != 1 || row["account"] != "one" ||
				second.busy != 0 || second.Failures != 0 || len(second.calls) != 0 || phase == "catalog" && second.picks != 0 {
				t.Fatal("selection ignored reduced limit", row)
			}
		})
	}
}

func TestChatFailover5xxOptIn(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled bool
		allow5  bool
		retries int
		posts   int
		want    int
	}{
		{"default_off", true, false, 2, 1, 503},
		{"master_off", false, true, 2, 1, 503},
		{"zero_retries", true, true, 0, 1, 503},
		{"one_retry", true, true, 1, 2, 503},
		{"two_retries_succeed", true, true, 2, 3, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == catalogPath {
					models(w)
					return
				}
				if posts.Add(1) <= 2 {
					http.Error(w, "unavailable", 503)
					return
				}
				fmt.Fprint(w, complete)
			})
			configureChatFailover(t, g, tc.enabled, tc.retries, tc.allow5)
			check(t, request(g, "/v1/chat/completions", sample), tc.want)
			row := g.usageRows[0]
			if int(posts.Load()) != tc.posts || row["attempts"] != tc.posts || row["upstream_posts"] != tc.posts {
				t.Fatalf("posts=%d row=%v", posts.Load(), row)
			}
			if g.inflight != 0 || g.active != 0 || len(g.outbound) != 0 {
				t.Fatal("leaked inference or outbound slot")
			}
			for _, a := range g.accounts {
				if a.busy != 0 || a.active != 0 {
					t.Fatalf("account %s is still busy", a.UID)
				}
			}
		})
	}
}

func TestChatFailover5xxLiveDisable(t *testing.T) {
	for _, phase := range []string{"response", "catalog", "refresh"} {
		t.Run(phase, func(t *testing.T) {
			var posts atomic.Int32
			var current atomic.Pointer[gateway]
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				if phase != "response" && bearer(r) == "second" && (phase == "catalog" && r.URL.Path == catalogPath ||
					phase == "refresh" && strings.HasSuffix(r.URL.Path, "/refresh")) {
					if err := current.Load().settings(obj{"chat_failover_5xx": false}); err != nil {
						t.Error(err)
					}
				}
				switch r.URL.Path {
				case catalogPath:
					models(w)
				case chatPath:
					posts.Add(1)
					if phase == "response" && bearer(r) == "up-token" {
						if err := current.Load().settings(obj{"chat_failover_5xx": false}); err != nil {
							t.Error(err)
						}
					}
					http.Error(w, "unavailable", 503)
				default:
					fmt.Fprint(w, `{"data":{"access_token":"fresh"}}`)
				}
			})
			current.Store(g)
			configureChatFailover(t, g, true, 2, true)
			second := g.accounts["second"]
			if phase == "refresh" {
				second.models = map[string]obj{"sn-ok": {"id": "sn-ok"}}
				second.fetched = time.Now()
				second.Exp = time.Now().Unix() + 5
				second.Refresh = "rotating"
			}
			check(t, request(g, "/v1/chat/completions", sample), 503)
			row := g.usageRows[0]
			if posts.Load() != 1 || g.config().Failover5xx || row["attempts"] != 1 || row["account"] != "one" ||
				second.busy != 0 || second.Failures != 0 || len(second.calls) != 0 {
				t.Fatal("5xx disable was ignored mid-flight", row)
			}
		})
	}
}

func TestChatFailover5xxScopeFixedAtStart(t *testing.T) {
	var posts atomic.Int32
	var current atomic.Pointer[gateway]
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		posts.Add(1)
		switch bearer(r) {
		case "up-token":
			w.WriteHeader(402)
			fmt.Fprint(w, `{"error":{"code":"1000007"}}`)
		case "second":
			if err := current.Load().settings(obj{"chat_failover_5xx": true}); err != nil {
				t.Error(err)
			}
			http.Error(w, "unavailable", 503)
		default:
			fmt.Fprint(w, complete)
		}
	})
	current.Store(g)
	configureChatFailover(t, g, true, 2, false)
	check(t, request(g, "/v1/chat/completions", sample), 503)
	row := g.usageRows[0]
	if posts.Load() != 2 || row["attempts"] != 2 || row["account"] != "second" {
		t.Fatal("enabling 5xx mid-flight must not expand this request's scope", row)
	}
}
