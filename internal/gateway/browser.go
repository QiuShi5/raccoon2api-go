package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// browserSession holds a headful Chromium instance used for Aliyun captcha
// verification through the same proxy exit IP as send_sms.
type browserDriver interface {
	// sendWithCaptcha obtains an Aliyun captcha param and immediately executes
	// sendFn(captchaParam) BEFORE resolving the SDK callback, then reports the
	// result back to the captcha widget.
	sendWithCaptcha(ctx context.Context, sendFn func(captchaParam string) error, onPhase func(string)) error
}

type browserRunnerFunc func(ctx context.Context, proxyURL string, run func(browserDriver) error) error

func goos() string {
	if v := strings.TrimSpace(os.Getenv("RACCOON_OS_OVERRIDE")); v != "" {
		return v
	}
	return runtime.GOOS
}

func chromiumCandidates() []string {
	if p := strings.TrimSpace(os.Getenv("RACCOON_CHROMIUM_PATH")); p != "" {
		return []string{p}
	}
	switch goos() {
	case "windows":
		joinEnv := func(envKey, sub string) string {
			base := os.Getenv(envKey)
			if base == "" {
				return ""
			}
			return base + `\` + sub
		}
		return []string{
			joinEnv("ProgramFiles", `Google\Chrome\Application\chrome.exe`),
			joinEnv("ProgramFiles(x86)", `Google\Chrome\Application\chrome.exe`),
			joinEnv("LocalAppData", `Google\Chrome\Application\chrome.exe`),
			joinEnv("ProgramFiles(x86)", `Microsoft\Edge\Application\msedge.exe`),
			joinEnv("ProgramFiles", `Microsoft\Edge\Application\msedge.exe`),
		}
	case "darwin":
		return []string{
			"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
			"/Applications/Chromium.app/Contents/MacOS/Chromium",
			"/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
		}
	default:
		return []string{
			"/usr/bin/chromium", "/usr/bin/chromium-browser", "/usr/bin/google-chrome",
			"/usr/bin/google-chrome-stable", "/usr/bin/chrome", "/usr/lib/chromium/chromium",
		}
	}
}

func findChromium() string {
	for _, c := range chromiumCandidates() {
		if c == "" {
			continue
		}
		if fi, err := os.Stat(c); err == nil && !fi.IsDir() {
			return c
		}
		if p, err := exec.LookPath(c); err == nil {
			return p
		}
	}
	return ""
}

func detectBrowserInfo() obj {
	chrome := findChromium()
	info := obj{
		"chromium_path": chrome,
		"available":     chrome != "",
		"display":       os.Getenv("DISPLAY"),
	}
	if _, err := exec.LookPath("Xvfb"); err == nil {
		info["xvfb_available"] = true
	} else {
		info["xvfb_available"] = false
	}
	return info
}

func (g *gateway) localOrigin() string {
	if v := strings.TrimRight(strings.TrimSpace(os.Getenv("RACCOON_LOCAL_ORIGIN")), "/"); v != "" {
		return v
	}
	g.mu.Lock()
	port := g.callbackPort
	g.mu.Unlock()
	return "http://127.0.0.1:" + strconv.Itoa(port)
}

func runningInContainer() bool {
	for _, p := range []string{"/.dockerenv", "/run/.containerenv"} {
		if _, err := os.Stat(p); err == nil {
			return true
		}
	}
	if b, err := os.ReadFile("/proc/1/cgroup"); err == nil {
		s := strings.ToLower(string(b))
		for _, kw := range []string{"docker", "containerd", "kubepods", "podman", "lxc"} {
			if strings.Contains(s, kw) {
				return true
			}
		}
	}
	return false
}

func needsNoSandboxFor(osName string, euid int, container, noNewPrivs, explicit bool) bool {
	// NoNewPrivs is a caller security policy. It must not silently turn off
	// Chromium's renderer sandbox. An explicit opt-in remains available when a
	// deployment cannot start Chromium with its sandbox enabled.
	_ = noNewPrivs
	if osName == "windows" || osName == "darwin" {
		return false
	}
	return explicit || euid == 0 || container
}

func needsNoSandbox() bool {
	return needsNoSandboxFor(goos(), os.Geteuid(), runningInContainer(), false, os.Getenv("RACCOON_CHROMIUM_NO_SANDBOX") == "1")
}

type cappedBuffer struct {
	mu  sync.Mutex
	buf []byte
	max int
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf = append(b.buf, p...)
	if len(b.buf) > b.max {
		b.buf = append([]byte(nil), b.buf[len(b.buf)-b.max:]...)
	}
	return len(p), nil
}

func (b *cappedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf)
}

func summarizeBrowserStderr(raw string) string {
	var fallback string
	for _, line := range strings.Split(raw, "\n") {
		s := strings.TrimSpace(line)
		if s == "" {
			continue
		}
		fallback = s
		lower := strings.ToLower(s)
		for _, kw := range []string{"fatal", "sandbox", "missing x server", "cannot open display", "no usable sandbox", "error", "failed", "permission denied"} {
			if strings.Contains(lower, kw) {
				return truncateRunes(s, 240)
			}
		}
	}
	return truncateRunes(fallback, 240)
}

func truncateRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "…"
}

func (g *gateway) runBrowserSession(ctx context.Context, proxyURL string, run func(browserDriver) error) error {
	browser := findChromium()
	if browser == "" {
		return errors.New("未找到 Chrome / Chromium / Edge 浏览器。自动补号需要本机安装浏览器，或通过环境变量 RACCOON_CHROMIUM_PATH 指定路径")
	}
	proxyArg := ""
	var bridge *proxyBridge
	if proxyURL != "" {
		br, err := startProxyBridge(proxyURL)
		if err != nil {
			return err
		}
		bridge = br
		stopBridge := context.AfterFunc(ctx, br.Close)
		defer stopBridge()
		proxyArg = fmt.Sprintf("--proxy-server=http://127.0.0.1:%d", bridge.Port())
	}
	defer func() {
		if bridge != nil {
			bridge.Close()
		}
	}()

	profileDir, err := os.MkdirTemp("", "raccoon-replenish-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(profileDir)

	env := os.Environ()
	startedXvfb := false
	if goos() != "windows" && goos() != "darwin" && os.Getenv("DISPLAY") == "" {
		xvfbBin, lerr := exec.LookPath("Xvfb")
		if lerr != nil {
			return errors.New("当前为无桌面环境且未找到 Xvfb。请安装 xvfb，或使用浏览器版 Docker 镜像")
		}
		disp := ":99"
		if _, serr := os.Stat("/tmp/.X11-unix/X99"); serr == nil {
			disp = ""
			for n := 100; n < 250; n++ {
				if _, serr := os.Stat(fmt.Sprintf("/tmp/.X11-unix/X%d", n)); os.IsNotExist(serr) {
					disp = ":" + strconv.Itoa(n)
					break
				}
			}
		}
		if disp == "" {
			return errors.New("未找到可用的 Xvfb 显示编号")
		}
		xvfb := exec.CommandContext(ctx, xvfbBin, disp, "-screen", "0", "1280x900x24", "-nolisten", "tcp")
		if serr := xvfb.Start(); serr != nil {
			return fmt.Errorf("启动 Xvfb 失败：%w", serr)
		}
		defer func() {
			_ = xvfb.Process.Kill()
			_ = xvfb.Wait()
		}()
		sock := fmt.Sprintf("/tmp/.X11-unix/X%s", strings.TrimPrefix(disp, ":"))
		ready := false
		for i := 0; i < 40; i++ {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if _, serr := os.Stat(sock); serr == nil {
				ready = true
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if !ready {
			return errors.New("Xvfb 虚拟显示启动超时")
		}
		env = append(env, "DISPLAY="+disp)
		startedXvfb = true
	}

	port, err := freeTCPPort()
	if err != nil {
		return err
	}
	origin := g.localOrigin()
	args := []string{
		"--remote-debugging-port=" + strconv.Itoa(port),
		"--user-data-dir=" + profileDir,
		"--window-size=900,860",
		"--window-position=40,40",
		"--no-first-run",
		"--no-default-browser-check",
		"--disable-blink-features=AutomationControlled",
		"--disable-dev-shm-usage",
	}
	if needsNoSandbox() {
		args = append(args, "--no-sandbox", "--disable-setuid-sandbox")
	}
	if goos() != "windows" && goos() != "darwin" && (runningInContainer() || startedXvfb || os.Getenv("RACCOON_CHROMIUM_DISABLE_GPU") == "1") {
		args = append(args, "--disable-gpu")
	}
	if proxyArg != "" {
		args = append(args, proxyArg, "--proxy-bypass-list=127.0.0.1;localhost")
	}
	args = append(args, origin+"/captcha.html")
	cmd := exec.CommandContext(ctx, browser, args...)
	cmd.Env = env
	stderrBuf := &cappedBuffer{max: 4096}
	cmd.Stdout = io.Discard
	cmd.Stderr = stderrBuf
	if serr := cmd.Start(); serr != nil {
		return fmt.Errorf("启动浏览器失败：%w", serr)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()
	exited := false
	defer func() {
		if !exited {
			_ = cmd.Process.Kill()
			<-waitCh
		}
	}()

	var wsURL string
	deadline := time.Now().Add(30 * time.Second)
	cdpTransport := &http.Transport{Proxy: nil}
	defer cdpTransport.CloseIdleConnections()
	httpClient := &http.Client{Timeout: 2 * time.Second, Transport: cdpTransport}
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case waitErr := <-waitCh:
			exited = true
			hint := summarizeBrowserStderr(stderrBuf.String())
			if hint != "" {
				return fmt.Errorf("浏览器启动后提前退出（%v）：%s", waitErr, hint)
			}
			return fmt.Errorf("浏览器启动后提前退出：%v", waitErr)
		default:
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, cdpListURL(port), nil)
		resp, herr := httpClient.Do(req)
		if herr == nil {
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if wsURL, herr = parseCDPList(b, port); herr == nil {
				break
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	if wsURL == "" {
		if hint := summarizeBrowserStderr(stderrBuf.String()); hint != "" {
			return fmt.Errorf("浏览器调试端口未就绪（启动超时或被安全软件拦截）：%s", hint)
		}
		return errors.New("浏览器调试端口未就绪（启动超时或被安全软件拦截）")
	}
	cdp, err := dialCDP(ctx, wsURL)
	if err != nil {
		return err
	}
	defer cdp.Close()
	stopCDP := context.AfterFunc(ctx, cdp.Close)
	defer stopCDP()

	sess := &replenishBrowserDriver{cdp: cdp, origin: origin}
	return run(sess)
}

type replenishBrowserDriver struct {
	cdp    *cdpClient
	origin string
}

func (d *replenishBrowserDriver) sendWithCaptcha(ctx context.Context, sendFn func(captchaParam string) error, onPhase func(string)) error {
	cdpCtx, cancel := context.WithTimeout(ctx, 200*time.Second)
	defer cancel()

	if _, err := d.cdp.call(cdpCtx, "Page.navigate", map[string]any{"url": d.origin + "/captcha.html"}); err != nil {
		return err
	}
	readyDeadline := time.Now().Add(200 * time.Second)
	lastClick := time.Time{}
	attempted := false
	for time.Now().Before(readyDeadline) {
		if ctx.Err() != nil {
			return errors.New("补号任务已取消")
		}
		if cdpCtx.Err() != nil {
			return errors.New("浏览器图形验证超时（200 秒内未完成滑块/拼图验证）")
		}
		param, err := d.cdp.evaluate(cdpCtx, `(function(){return window.__raccoonCaptchaParam||""})()`)
		if err == nil && param != "" {
			return d.finishCaptcha(cdpCtx, param, sendFn, onPhase)
		}
		enabledStr, _ := d.cdp.evaluate(cdpCtx, `(function(){var b=document.getElementById('verify');return b&&!b.disabled?'1':'0'})()`)
		if enabledStr == "1" && (!attempted || time.Since(lastClick) > 25*time.Second) {
			onPhase("请在弹出的浏览器窗口完成滑块/拼图验证…")
			rectRaw, err := d.cdp.evaluate(cdpCtx, `(function(){var r=document.getElementById('verify').getBoundingClientRect();return JSON.stringify({x:r.x+r.width/2,y:r.y+r.height/2})})()`)
			if err == nil && rectRaw != "" {
				var pos struct{ X, Y float64 }
				if json.Unmarshal([]byte(rectRaw), &pos) == nil {
					_ = d.cdp.clickAt(cdpCtx, pos.X, pos.Y)
					lastClick = time.Now()
					attempted = true
				}
			}
		}
		select {
		case <-ctx.Done():
			return errors.New("补号任务已取消")
		case <-time.After(800 * time.Millisecond):
		}
	}
	return errors.New("浏览器图形验证超时（200 秒内未完成滑块/拼图验证）")
}

func (d *replenishBrowserDriver) finishCaptcha(ctx context.Context, param string, sendFn func(string) error, onPhase func(string)) error {
	onPhase("图形验证已通过，服务端正在发送短信验证码…")
	err := sendFn(param)
	bizOK := "true"
	if err != nil {
		bizOK = "false"
	}
	_, _ = d.cdp.evaluate(ctx, `(function(){if(window.__raccoonCaptchaResolve){var r=window.__raccoonCaptchaResolve;window.__raccoonCaptchaResolve=null;window.__raccoonCaptchaParam=null;r({captchaResult:true,bizResult:`+bizOK+`});}return "ok"})()`)
	return err
}
