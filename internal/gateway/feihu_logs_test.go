package gateway

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestReplenishLiveLogAppendAndTrim(t *testing.T) {
	rs := &replenishState{}
	rs.appendLogLocked(replenishLogEntry{OK: true, Reason: "任务启动：手动触发"})
	if len(rs.status.Logs) != 1 || rs.status.Logs[0].Kind != "log" || rs.status.Logs[0].Time <= 0 {
		t.Fatalf("unexpected initial log entry: %+v", rs.status.Logs)
	}
	// Summary entries must not be evicted by verbose step logs.
	for i := 0; i < 60; i++ {
		rs.appendLogLocked(replenishLogEntry{OK: true, Reason: fmt.Sprintf("汇总 %d", i), Kind: "summary"})
	}
	for i := 0; i < 250; i++ {
		rs.appendLogLocked(replenishLogEntry{OK: false, Reason: fmt.Sprintf("步骤 %d", i), Kind: "log"})
	}
	logs, summaries := 0, 0
	for _, entry := range rs.status.Logs {
		if entry.Kind == "summary" {
			summaries++
		} else {
			logs++
		}
	}
	if logs != replenishMaxLogEntries || summaries != replenishMaxSummaryEntries {
		t.Fatalf("got logs=%d summaries=%d, want %d/%d", logs, summaries, replenishMaxLogEntries, replenishMaxSummaryEntries)
	}
	if rs.status.Logs[0].Kind != "log" || rs.status.Logs[0].Reason != "步骤 249" {
		t.Fatalf("newest log entry wrong: %+v", rs.status.Logs[0])
	}
}

func TestReplenishEndToEndLiveLogs(t *testing.T) {
	for _, k := range []string{"FEIHU_SMS_BASE", "FEIHU_API_USER", "FEIHU_API_PASS", "FEIHU_SMS_PROJECT_ID"} {
		t.Setenv(k, "")
	}
	fakeFeihu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/login":
			fmt.Fprint(w, `{"code":200,"data":{"token":"fh-tok"}}`)
		case "/getPhone":
			fmt.Fprint(w, `{"code":200,"data":{"phone":"13900001234","order_id":"FH-LOG-1"}}`)
		case "/getMessage":
			fmt.Fprint(w, `{"code":200,"data":{"status":3,"code":"654321"}}`)
		case "/cancelRecv":
			fmt.Fprint(w, `{"code":200,"msg":"ok"}`)
		}
	}))
	defer fakeFeihu.Close()

	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/web/auth/v1/send_sms":
			fmt.Fprint(w, `{"code":0}`)
		case r.URL.Path == "/api/web/auth/v1/login_with_sms":
			fmt.Fprint(w, `{"code":0,"data":{"uid":"feihu-log-user","access_token":"log-at","refresh_token":"log-rt"}}`)
		case strings.HasSuffix(r.URL.Path, "/balance"):
			fmt.Fprint(w, `{"code":0,"data":{"available_points":100}}`)
		default:
			http.NotFound(w, r)
		}
	})

	check(t, request(g, "/admin/feihu/settings", obj{
		"enabled": true, "user": "u", "pass": "p", "project_id": 11825,
		"bases": []string{fakeFeihu.URL}, "proxy_slot": "-",
	}), 200)
	rs := g.feihuState()
	rs.browserRunner = func(ctx context.Context, proxyURL string, run func(browserDriver) error) error {
		return run(fakeBrowserDriver{})
	}

	check(t, request(g, "/admin/feihu/start", obj{}), 200)
	deadline := time.Now().Add(10 * time.Second)
	var final obj
	for time.Now().Before(deadline) {
		final = decoded(t, request(g, "/admin/feihu", nil))
		if object(final["status"])["running"] == false {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	st := object(final["status"])
	if st["phase"] != "ok" {
		t.Fatalf("expected ok phase, got %v", st)
	}
	var logReasons []string
	summaries := 0
	for _, raw := range list(st["logs"]) {
		entry := object(raw)
		if entry["kind"] == "summary" {
			summaries++
		} else if entry["kind"] == "log" {
			logReasons = append(logReasons, str(entry["reason"]))
		}
	}
	joined := strings.Join(logReasons, "\n")
	if summaries != 1 {
		t.Fatalf("expected 1 summary entry, got %d (%v)", summaries, st["logs"])
	}
	for _, want := range []string{"任务启动：手动触发", "正在从飞狐取号", "短信已发送", "补号成功，账号 feihu-log-user 已加入账号池"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("live logs missing %q:\n%s", want, joined)
		}
	}
}
