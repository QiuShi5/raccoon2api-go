package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"maps"
	"math"
	"mime/multipart"
	"net"
	"net/http"
	"net/netip"
	"net/textproto"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Settle estimates against the same snapshot used by admission. Never mutate
// the shared balance map in place. An ambiguous result needs reconciliation.
func (g *gateway) settleImage(a *account, x *call, p *problem) {
	g.mu.Lock()
	defer g.mu.Unlock()
	a.imagePending = max(0, a.imagePending-x.imageCharge)
	a.imageReservations--
	if a.imageReservations == 0 {
		a.imagePending = 0
	}
	a.imageVersion++
	if !x.imageSubmitted || p != nil && (p.Local || p.Status < 499) {
		return
	}
	d := a.Account
	d.Balance = maps.Clone(d.Balance)
	d.Balance["available_points"] = max(0, number(d.Balance["available_points"])-x.imageCharge)
	if p != nil && d.Hold == "" {
		d.Hold = "credits"
		d.Reason = "image_cost_unconfirmed"
		d.HeldAt = time.Now().Unix()
	}
	if g.saveLocked(a, d) != nil {
		a.Account = d
	}
}

func (g *gateway) learnCost(ctx context.Context, a *account, before obj, n int) {
	after, p := g.balanceForce(ctx, a, true)
	if p != nil {
		return
	}
	cost := (number(before["available_points"]) - number(after["available_points"])) / float64(n)
	if cost <= 0 || cost > 100000 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cfg.Config.ImageCost != 0 || a.busy > 1 {
		return
	}
	next := g.cfg
	next.Config.ImageCost = cost
	if atomicSave(filepath.Join(g.dir, "settings.json"), next) == nil {
		g.cfg = next
	}
}

func validImageResponse(m obj) bool {
	for _, item := range list(m["data"]) {
		image := object(item)
		for _, key := range []string{"url", "b64_json"} {
			if value, ok := image[key].(string); ok && strings.TrimSpace(value) != "" {
				return true
			}
		}
	}
	return false
}

func clampSize(s string) string {
	var w, h int
	if _, e := fmt.Sscanf(s, "%dx%d", &w, &h); e != nil || w <= 0 || h <= 0 {
		return s
	}
	a, b := float64(w), float64(h)
	scale := min(1, 3840/max(a, b), math.Sqrt(3840*2160/(a*b)))
	dim := func(x float64) int {
		n := max(1, int(x*scale))
		if n > 8 {
			n = n / 8 * 8
		}
		return n
	}
	return fmt.Sprintf("%dx%d", dim(a), dim(b))
}
func publicIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
		return false
	}
	if ip.Is6() && !netip.MustParsePrefix("2000::/3").Contains(ip) {
		return false
	}
	for _, block := range []string{"100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4", "2001::/23", "2001:db8::/32", "2002::/16"} {
		if netip.MustParsePrefix(block).Contains(ip) {
			return false
		}
	}
	return true
}
func imageBytes(ctx context.Context, v string, limit int64) ([]byte, error) {
	if strings.HasPrefix(v, "https://") || strings.HasPrefix(v, "http://") {
		u, e := url.Parse(v)
		if e != nil || u.User != nil || u.Port() != "" || u.Hostname() == "" {
			return nil, fmt.Errorf("invalid URL")
		}
		ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
		defer cancel()
		ips, e := net.DefaultResolver.LookupNetIP(ctx, "ip", u.Hostname())
		if e != nil || len(ips) == 0 {
			return nil, fmt.Errorf("unresolvable image host")
		}
		for _, ip := range ips {
			if !publicIP(ip) {
				return nil, fmt.Errorf("non-public address")
			}
		}
		t := &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			_, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			return (&net.Dialer{}).DialContext(ctx, "tcp", net.JoinHostPort(ips[0].String(), port))
		}}
		req, e := http.NewRequestWithContext(ctx, "GET", v, nil)
		if e != nil {
			return nil, e
		}
		resp, e := t.RoundTrip(req)
		if e != nil {
			return nil, e
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			return nil, fmt.Errorf("image unavailable")
		}
		return io.ReadAll(io.LimitReader(resp.Body, limit+1))
	}
	if strings.HasPrefix(v, "data:") {
		_, v, _ = strings.Cut(v, ",")
	}
	return base64.RawStdEncoding.DecodeString(strings.NewReplacer("-", "+", "_", "/").Replace(strings.TrimRight(v, "=")))
}
func (g *gateway) prepareImage(w http.ResponseWriter, r *http.Request, path string) (*call, *problem) {
	edit := path == "/images/edits"
	maxBytes := int64(envInt("RACCOON_MAX_IMAGE_PAYLOAD_BYTES", 24<<20))
	total := int64(envInt("RACCOON_MAX_TOTAL_INPUT_IMAGE_BYTES", 12<<20))
	bad := func(msg string) (*call, *problem) { return nil, fail(400, "invalid_image", msg) }
	m := obj{}
	var imgs [][]byte
	if strings.HasPrefix(strings.ToLower(r.Header.Get("Content-Type")), "multipart/") {
		if !edit {
			return bad("multipart requires edits")
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
		reader, e := r.MultipartReader()
		if e != nil {
			return bad("invalid multipart")
		}
		for {
			part, e := reader.NextPart()
			if e == io.EOF {
				break
			}
			if e != nil {
				return bad("invalid multipart")
			}
			name := part.FormName()
			b, e := io.ReadAll(part)
			part.Close()
			if e != nil {
				return bad("invalid part")
			}
			if name == "image" || name == "image[]" {
				imgs = append(imgs, b)
				total -= int64(len(b))
			} else {
				m[name] = string(b)
			}
			if total < 0 || len(imgs) > 16 {
				return bad("too many or oversized images")
			}
		}
	} else {
		var p *problem
		m, p = readObj(w, r, maxBytes)
		if p != nil {
			return nil, p
		}
		if !edit && m["image"] != nil {
			return bad("use /v1/images/edits")
		}
		if edit {
			inputs := list(m["image"])
			if inputs == nil {
				inputs = []any{m["image"]}
			}
			if len(inputs) > 16 {
				return bad("maximum 16 images")
			}
			for _, v := range inputs {
				ctx := r.Context()
				var ticket *permit
				if strings.HasPrefix(str(v), "https://") || strings.HasPrefix(str(v), "http://") {
					var issue *problem
					ctx, ticket, issue = g.begin(ctx, route{}, "image_download")
					if issue != nil {
						return nil, issue
					}
				}
				b, e := imageBytes(ctx, str(v), total)
				if ticket != nil {
					if e != nil {
						ticket.finish(0)
					} else {
						ticket.finish(200)
					}
				}
				total -= int64(len(b))
				if e != nil || total < 0 {
					return bad("invalid or oversized image")
				}
				imgs = append(imgs, b)
			}
		}
	}
	if str(m["prompt"]) == "" {
		return bad("prompt required")
	}
	model := str(m["model"])
	if model == "" {
		model = imageModel
	}
	if !slices.Contains(images, model) {
		return bad("unknown image model")
	}
	x := &call{kind: "image", image: true, path: "/images/gen", model: imageModel, ct: "application/json", count: 1}
	x.clientModel, x.aliasType = str(m["model"]), "direct"
	if x.clientModel == "" {
		x.aliasType = "default"
	} else if model != imageModel {
		x.aliasRule, x.aliasType = model, "builtin"
	}
	fields := obj{"prompt": m["prompt"]}
	for _, k := range []string{"quality", "response_format"} {
		if m[k] != nil {
			fields[k] = str(m[k])
		}
	}
	if m["size"] != nil {
		fields["size"] = clampSize(str(m["size"]))
	}
	if m["n"] != nil {
		n, e := strconv.Atoi(str(m["n"]))
		if e != nil || n < 1 || n > 100 {
			return bad("invalid n")
		}
		fields["n"] = n
		x.count = n
	}
	if !edit {
		x.raw = encode(fields)
		return x, nil
	}
	if len(imgs) == 0 {
		return bad("image required")
	}
	var buf bytes.Buffer
	mp := multipart.NewWriter(&buf)
	for k, v := range fields {
		_ = mp.WriteField(k, str(v))
	}
	for i, b := range imgs {
		mime := http.DetectContentType(b)
		if !slices.Contains([]string{"image/png", "image/jpeg", "image/webp", "image/gif"}, mime) {
			return bad("expected PNG, JPEG, GIF or WebP")
		}
		part, e := mp.CreatePart(textproto.MIMEHeader{"Content-Disposition": {fmt.Sprintf(`form-data; name="image"; filename="image_%d.%s"`, i, strings.TrimPrefix(mime, "image/"))}, "Content-Type": {mime}})
		if e != nil {
			return bad("multipart creation failed")
		}
		_, _ = part.Write(b)
	}
	_ = mp.Close()
	x.raw = buf.Bytes()
	x.ct = mp.FormDataContentType()
	x.path = "/images/edits"
	x.kind = "image_edit"
	return x, nil
}
