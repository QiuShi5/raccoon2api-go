package gateway

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRealChromeBrowserDriverFlow(t *testing.T) {
	if findChromium() == "" {
		t.Skip("no local Chrome/Chromium installed; skipping CDP integration test")
	}
	// Mock upstream (serves send_sms) and local origin (serves a tiny captcha page that mimics captcha.html contract).
	var smsCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/web/auth/v1/send_sms" {
			b, _ := io.ReadAll(r.Body)
			if !strings.Contains(string(b), `"captcha_param":"cap-param-123"`) {
				t.Errorf("unexpected send_sms body: %s", b)
			}
			smsCalls.Add(1)
			fmt.Fprint(w, `{"code":0}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer upstream.Close()
	t.Setenv("WB_RACCOON_ORIGIN", upstream.URL)

	localPage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, `<!doctype html><button id="verify">verify</button><script>
			window.initDone=true;
			document.getElementById('verify').onclick=function(){
				window.__raccoonCaptchaParam='cap-param-123';
				window.__raccoonCaptchaResolve=function(obj){ window.__resolved=obj; };
			};
		</script>`)
	}))
	defer localPage.Close()
	t.Setenv("RACCOON_LOCAL_ORIGIN", localPage.URL)

	g, err := newGateway(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	g.callbackPort = 18999

	// Override page URL via runBrowserSession -> Page.navigate inside sendWithCaptcha uses d.origin + "/captcha.html",
	// so our localPage serves it on all paths (verified above).
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var phase string
	err = g.runBrowserSession(ctx, "", func(bd browserDriver) error {
		return bd.sendWithCaptcha(ctx, func(param string) error {
			rt := route{client: http.DefaultClient, slot: "", ua: "test-agent"}
			g.key = "k"
			return g.sendSMSDetail(ctx, rt, "13800138000", param)
		}, func(p string) { phase = p })
	})
	if err != nil {
		t.Fatalf("real browser flow failed: %v (phase=%s)", err, phase)
	}
	if smsCalls.Load() != 1 {
		t.Fatalf("expected 1 send_sms call, got %d", smsCalls.Load())
	}
}

func TestBrowserHelpers(t *testing.T) {
	t.Setenv("RACCOON_OS_OVERRIDE", "linux")
	t.Setenv("RACCOON_CHROMIUM_NO_SANDBOX", "1")
	if !needsNoSandbox() {
		t.Fatal("expected needsNoSandbox when RACCOON_CHROMIUM_NO_SANDBOX=1 on linux")
	}
	t.Setenv("RACCOON_OS_OVERRIDE", "windows")
	if needsNoSandbox() {
		t.Fatal("windows should never pass --no-sandbox")
	}

	buf := &cappedBuffer{max: 16}
	_, _ = buf.Write([]byte("0123456789"))
	_, _ = buf.Write([]byte("abcdefghij"))
	if got := buf.String(); got != "456789abcdefghij" {
		t.Fatalf("unexpected cappedBuffer tail: %q", got)
	}

	stderr := "info line\n[123:FATAL:zygote_host_impl_linux.cc(127)] No usable sandbox! Update your kernel\ntrailing info"
	if got := summarizeBrowserStderr(stderr); !strings.Contains(got, "No usable sandbox!") {
		t.Fatalf("unexpected stderr summary: %q", got)
	}
}

func TestNeedsNoSandboxDoesNotInferFromNoNewPrivs(t *testing.T) {
	if needsNoSandboxFor("linux", 1000, false, true, false) {
		t.Fatal("NoNewPrivs alone must not disable Chromium's sandbox")
	}
	if !needsNoSandboxFor("linux", 0, false, false, false) {
		t.Fatal("root Chromium must still use the no-sandbox compatibility flag")
	}
	if !needsNoSandboxFor("linux", 1000, true, false, false) {
		t.Fatal("container Chromium must still use the no-sandbox compatibility flag")
	}
}
