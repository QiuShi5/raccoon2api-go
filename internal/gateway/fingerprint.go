package gateway

import (
	"fmt"
	"math/rand/v2"
	"net/http"
	"regexp"
	"strings"
	"sync"
)

const (
	desktopAppVersion  = "1.4.0"
	desktopElectronVer = "41.0.1"
	desktopShellOrigin = "raccoon-desktop://shell"
	desktopShellRefer  = "raccoon-desktop://shell/"
)

// randomElectronUA builds an official-looking Chromium/Electron User-Agent for
// the installed @raccoon/office-desktop v1.4.0 runtime (Electron 41.0.1 / Chrome 146).
// The client replaces non-ASCII brand characters in UA headers with "RaccoonWork",
// and because the UA carries no Raccoon-Platform= token, the official renderer's
// createHeaders() reports X-Client-Platform: web (not desktop-windows).
//
// Uniqueness across accounts (required by store.go) is achieved by randomizing
// realistic Chromium build numbers, never by appending non-standard gateway tags.
var uaRecent struct {
	sync.Mutex
	seen map[string]struct{}
	list []string
	next int
}

func rememberRecentUA(ua string) bool {
	uaRecent.Lock()
	defer uaRecent.Unlock()
	if uaRecent.seen == nil {
		uaRecent.seen = map[string]struct{}{}
	}
	if _, dup := uaRecent.seen[ua]; dup {
		return false
	}
	const maxRecent = 8192
	if len(uaRecent.list) < maxRecent {
		uaRecent.list = append(uaRecent.list, ua)
	} else {
		old := uaRecent.list[uaRecent.next]
		delete(uaRecent.seen, old)
		uaRecent.list[uaRecent.next] = ua
		uaRecent.next = (uaRecent.next + 1) % maxRecent
	}
	uaRecent.seen[ua] = struct{}{}
	return true
}

func randomElectronUA() string {
	for attempt := 0; attempt < 100; attempt++ {
		major := 7680 + rand.IntN(200)
		build := rand.IntN(10000)
		ua := fmt.Sprintf("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) RaccoonWork/%s Chrome/146.0.%d.%d Electron/%s Safari/537.36",
			desktopAppVersion, major, build, desktopElectronVer)
		if rememberRecentUA(ua) {
			return ua
		}
	}
	// Practically unreachable; fallback appends nothing non-standard, uses entropy in build.
	return fmt.Sprintf("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) RaccoonWork/%s Chrome/146.0.%d.%d Electron/%s Safari/537.36",
		desktopAppVersion, 7680+rand.IntN(200), rand.IntN(10000), desktopElectronVer)
}

func isLegacyGatewayUA(ua string) bool {
	return strings.HasPrefix(ua, "raccoon2api-go/") || strings.Contains(ua, "instance/")
}

var chromeMajor = regexp.MustCompile(`\bChrome/([0-9]+)\b`)

func uaPlatform(ua string) (secPlatform, secCH string) {
	major := "146"
	if match := chromeMajor.FindStringSubmatch(ua); match != nil {
		major = match[1]
	}
	secCH = `"Not_A Brand";v="8", "Chromium";v="` + major + `"`
	switch {
	case strings.Contains(ua, "Macintosh") || strings.Contains(ua, "Mac OS X"):
		return "macOS", secCH
	case strings.Contains(ua, "Linux"):
		return "Linux", secCH
	default:
		return "Windows", secCH
	}
}

// applyOfficialHeaders aligns outbound API requests with the official desktop
// client renderer running at raccoon-desktop://shell/ and fetching
// https://xiaohuanxiong.com cross-origin with credentials/headers from fetchWithAuth.
// Caller-supplied explicit headers are never overwritten.
func applyOfficialHeaders(req *http.Request, rt route) {
	if rt.ua != "" {
		req.Header.Set("User-Agent", rt.ua)
	}
	// devices_current_bind runs in the Electron main process (DesktopTrustedDeviceApi),
	// which only sends platform/device/version/request-id headers.
	isNativeBind := strings.HasSuffix(req.URL.Path, "/devices_current_bind")
	if isNativeBind {
		return
	}
	if req.Header.Get("X-Raccoon-Language") == "" {
		req.Header.Set("X-Raccoon-Language", "zh")
	}
	// Origin / Referer only if caller did not set them (e.g. community calls set their own).
	if req.Header.Get("Origin") == "" && req.Header.Get("Referer") == "" {
		req.Header.Set("Origin", desktopShellOrigin)
		req.Header.Set("Referer", desktopShellRefer)
	}
	secPlatform, secCH := uaPlatform(req.UserAgent())
	if req.Header.Get("Sec-CH-UA") == "" {
		req.Header.Set("Sec-CH-UA", secCH)
	}
	if req.Header.Get("Sec-CH-UA-Mobile") == "" {
		req.Header.Set("Sec-CH-UA-Mobile", "?0")
	}
	if req.Header.Get("Sec-CH-UA-Platform") == "" {
		req.Header.Set("Sec-CH-UA-Platform", `"`+secPlatform+`"`)
	}
	if req.Header.Get("Sec-Fetch-Site") == "" {
		req.Header.Set("Sec-Fetch-Site", "cross-site")
	}
	if req.Header.Get("Sec-Fetch-Mode") == "" {
		req.Header.Set("Sec-Fetch-Mode", "cors")
	}
	if req.Header.Get("Sec-Fetch-Dest") == "" {
		req.Header.Set("Sec-Fetch-Dest", "empty")
	}
	// Official renderer createHeaders() sets X-Client-Platform from UA-parsed info;
	// without Raccoon-Platform in UA it is "web" and version/deviceId stay unset.
	if req.Header.Get("X-Client-Platform") == "" {
		req.Header.Set("X-Client-Platform", "web")
	}
}
