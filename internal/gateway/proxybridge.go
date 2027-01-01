package gateway

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Local loopback HTTP proxy that bridges CONNECT tunnels through an upstream
// authenticated HTTP/HTTPS or SOCKS5/SOCKS5H proxy. Chromium uses
// --proxy-server=http://127.0.0.1:<port> so its traffic exits with the exact same
// IP as the server's send_sms call (required by Aliyun captcha verification).
type proxyBridge struct {
	mu     sync.Mutex
	ln     net.Listener
	conns  map[net.Conn]struct{}
	closed bool
	srv    *http.Server
	cancel context.CancelFunc
}

type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (conn *bufferedConn) Read(data []byte) (int, error) {
	if conn.reader.Buffered() > 0 {
		return conn.reader.Read(data)
	}
	return conn.Conn.Read(data)
}

func withBufferedBytes(conn net.Conn, reader *bufio.Reader) net.Conn {
	if reader.Buffered() == 0 {
		return conn
	}
	return &bufferedConn{conn, reader}
}

func bridgeDestinationAllowed(host, proxyHost string) bool {
	host = strings.ToLower(strings.TrimRight(host, "."))
	if host == "localhost" {
		return strings.EqualFold(host, proxyHost)
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return publicIP(ip) || ip.IsLoopback() && host == proxyHost
	}
	if host == "" || strings.HasSuffix(host, ".localhost") || strings.ContainsAny(host, "[]:%") {
		return false
	}
	for _, part := range strings.Split(host, ".") {
		if strings.HasPrefix(part, "0x") {
			part = part[2:]
			if strings.Trim(part, "0123456789abcdef") != "" {
				return true
			}
		} else if strings.Trim(part, "0123456789") != "" {
			return true
		}
	}
	return false
}

func startProxyBridge(rawProxyURL string) (*proxyBridge, error) {
	u, err := url.Parse(strings.TrimSpace(rawProxyURL))
	if err != nil || u.Hostname() == "" {
		return nil, errors.New("代理地址格式无效")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" && scheme != "socks5" && scheme != "socks5h" {
		return nil, fmt.Errorf("代理桥不支持协议 %s", u.Scheme)
	}
	b := &proxyBridge{conns: map[net.Conn]struct{}{}}
	srv := &http.Server{ReadHeaderTimeout: 15 * time.Second}
	srv.ConnState = func(c net.Conn, s http.ConnState) {
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			c.Close()
			return
		}
		if s == http.StateClosed {
			delete(b.conns, c)
		} else {
			b.conns[c] = struct{}{}
		}
		b.mu.Unlock()
	}
	srv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT only", http.StatusMethodNotAllowed)
			return
		}
		authority := r.Host
		if authority == "" {
			authority = r.URL.Host
		}
		host, portStr, err := net.SplitHostPort(authority)
		if err != nil {
			host = strings.TrimSuffix(strings.TrimPrefix(authority, "["), "]")
			portStr = "443"
		}
		port, err := strconv.Atoi(portStr)
		if err != nil || port < 1 || port > 65535 {
			http.Error(w, "bad port", http.StatusBadRequest)
			return
		}
		if !bridgeDestinationAllowed(host, u.Hostname()) {
			http.Error(w, "destination forbidden", http.StatusForbidden)
			return
		}
		b.mu.Lock()
		closed := b.closed
		b.mu.Unlock()
		if closed {
			return
		}
		upstream, err := dialProxyTunnel(r.Context(), u, host, port, 20*time.Second, nil)
		if err != nil {
			http.Error(w, "Bad Gateway", http.StatusBadGateway)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			upstream.Close()
			http.Error(w, "Hijacking unsupported", http.StatusInternalServerError)
			return
		}
		client, brw, err := hj.Hijack()
		if err != nil {
			upstream.Close()
			return
		}
		b.track(upstream)
		b.track(client)
		source := withBufferedBytes(client, brw.Reader)
		_, _ = client.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))
		defer func() {
			upstream.Close()
			client.Close()
			b.mu.Lock()
			delete(b.conns, upstream)
			delete(b.conns, client)
			b.mu.Unlock()
		}()
		go func() {
			defer upstream.Close()
			_, _ = io.Copy(upstream, source)
		}()
		_, _ = io.Copy(client, upstream)
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	base, cancel := context.WithCancel(context.Background())
	srv.BaseContext = func(net.Listener) context.Context { return base }
	b.cancel = cancel
	b.ln = ln
	b.srv = srv
	go func() { _ = srv.Serve(ln) }()
	return b, nil
}

func (b *proxyBridge) Port() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ln == nil {
		return 0
	}
	return b.ln.Addr().(*net.TCPAddr).Port
}

func (b *proxyBridge) track(c net.Conn) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		c.Close()
		return
	}
	b.conns[c] = struct{}{}
}

func (b *proxyBridge) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	if b.cancel != nil {
		b.cancel()
	}
	for c := range b.conns {
		_ = c.Close()
	}
	b.conns = map[net.Conn]struct{}{}
	ln := b.ln
	b.mu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
	if b.srv != nil {
		_ = b.srv.Close()
	}
}

func dialProxyTunnel(parent context.Context, proxy *url.URL, host string, port int, timeout time.Duration, roots *x509.CertPool) (net.Conn, error) {
	proxyPort := proxy.Port()
	if proxyPort == "" {
		switch strings.ToLower(proxy.Scheme) {
		case "https":
			proxyPort = "443"
		case "socks5", "socks5h":
			proxyPort = "1080"
		default:
			proxyPort = "80"
		}
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	d := net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "tcp", net.JoinHostPort(proxy.Hostname(), proxyPort))
	if err != nil {
		return nil, err
	}
	raw := conn
	stop := context.AfterFunc(ctx, func() { raw.Close() })
	defer stop()
	_ = conn.SetDeadline(time.Now().Add(timeout))
	defer conn.SetDeadline(time.Time{})
	// Authenticate the proxy before writing any CONNECT headers.
	if strings.EqualFold(proxy.Scheme, "https") {
		secure := tls.Client(conn, &tls.Config{ServerName: proxy.Hostname(), RootCAs: roots, MinVersion: tls.VersionTLS12})
		if err := secure.HandshakeContext(ctx); err != nil {
			conn.Close()
			return nil, fmt.Errorf("HTTPS proxy TLS handshake: %w", err)
		}
		conn = secure
	}

	switch strings.ToLower(proxy.Scheme) {
	case "http", "https":
		req := &http.Request{
			Method: http.MethodConnect,
			URL:    &url.URL{Opaque: net.JoinHostPort(host, strconv.Itoa(port))},
			Host:   net.JoinHostPort(host, strconv.Itoa(port)),
			Header: http.Header{},
		}
		if proxy.User != nil {
			pass, _ := proxy.User.Password()
			cred := base64.StdEncoding.EncodeToString([]byte(proxy.User.Username() + ":" + pass))
			req.Header.Set("Proxy-Authorization", "Basic "+cred)
		}
		if err := req.Write(conn); err != nil {
			conn.Close()
			return nil, err
		}
		reader := bufio.NewReader(conn)
		resp, err := http.ReadResponse(reader, req)
		if err != nil {
			conn.Close()
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			conn.Close()
			_ = resp.Body.Close()
			return nil, fmt.Errorf("上游代理 CONNECT 返回 %d", resp.StatusCode)
		}
		return withBufferedBytes(conn, reader), nil
	case "socks5", "socks5h":
		return dialSocks5Tunnel(conn, proxy, host, port)
	default:
		conn.Close()
		return nil, errors.New("不支持的代理协议")
	}
}

func dialSocks5Tunnel(conn net.Conn, proxy *url.URL, host string, port int) (net.Conn, error) {
	user := ""
	pass := ""
	if proxy.User != nil {
		user = proxy.User.Username()
		pass, _ = proxy.User.Password()
	}
	methods := []byte{0x00}
	if user != "" || pass != "" {
		methods = append(methods, 0x02)
	}
	if _, err := conn.Write(append([]byte{0x05, byte(len(methods))}, methods...)); err != nil {
		conn.Close()
		return nil, err
	}
	resp := make([]byte, 2)
	if _, err := io.ReadFull(conn, resp); err != nil || resp[0] != 0x05 {
		conn.Close()
		return nil, errors.New("SOCKS5 握手失败")
	}
	switch resp[1] {
	case 0x00:
	case 0x02:
		if len(user) > 255 || len(pass) > 255 {
			conn.Close()
			return nil, errors.New("SOCKS5 用户名或密码过长")
		}
		buf := []byte{0x01, byte(len(user))}
		buf = append(buf, user...)
		buf = append(buf, byte(len(pass)))
		buf = append(buf, pass...)
		if _, err := conn.Write(buf); err != nil {
			conn.Close()
			return nil, err
		}
		if _, err := io.ReadFull(conn, resp); err != nil || resp[0] != 0x01 || resp[1] != 0 {
			conn.Close()
			return nil, errors.New("SOCKS5 用户名密码认证失败")
		}
	default:
		conn.Close()
		return nil, errors.New("SOCKS5 无可用认证方式")
	}

	// ATYP=0x03 domain (remote DNS) matches socks5h semantics and avoids local DNS leaks.
	addrBytes := []byte(host)
	if ip := net.ParseIP(host); ip != nil {
		if v4 := ip.To4(); v4 != nil {
			buf := append([]byte{0x05, 0x01, 0x00, 0x01}, v4...)
			buf = append(buf, byte(port>>8), byte(port))
			_, err := conn.Write(buf)
			return readSocksReply(conn, err)
		}
		addrBytes = ip.To16()
		if _, err := conn.Write(append([]byte{0x05, 0x01, 0x00, 0x04}, append(addrBytes, byte(port>>8), byte(port))...)); err != nil {
			conn.Close()
			return nil, err
		}
		return readSocksReply(conn, nil)
	}
	if len(addrBytes) > 255 {
		conn.Close()
		return nil, errors.New("目标域名过长")
	}
	buf := []byte{0x05, 0x01, 0x00, 0x03, byte(len(addrBytes))}
	buf = append(buf, addrBytes...)
	buf = append(buf, byte(port>>8), byte(port))
	_, err := conn.Write(buf)
	return readSocksReply(conn, err)
}

func readSocksReply(conn net.Conn, writeErr error) (net.Conn, error) {
	if writeErr != nil {
		conn.Close()
		return nil, writeErr
	}
	head := make([]byte, 4)
	if _, err := io.ReadFull(conn, head); err != nil {
		conn.Close()
		return nil, err
	}
	if head[0] != 0x05 {
		conn.Close()
		return nil, errors.New("SOCKS5 响应版本无效")
	}
	if head[1] != 0 {
		conn.Close()
		return nil, fmt.Errorf("SOCKS5 连接失败（rep=%d）", head[1])
	}
	skip := 0
	switch head[3] {
	case 0x01:
		skip = 4
	case 0x04:
		skip = 16
	case 0x03:
		l := make([]byte, 1)
		if _, err := io.ReadFull(conn, l); err != nil {
			conn.Close()
			return nil, err
		}
		skip = int(l[0])
	default:
		conn.Close()
		return nil, errors.New("SOCKS5 响应地址类型无效")
	}
	buf := make([]byte, skip+2)
	if _, err := io.ReadFull(conn, buf); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}
