package gateway

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"
)

// Minimal zero-dependency Chrome DevTools Protocol client over RFC 6455 WebSocket.
// NOTE: never send Runtime.enable — Aliyun captcha SDK flags automation when it
// is enabled. Only Page.navigate, Network.setCookie, Runtime.evaluate and
// Input.dispatchMouseEvent are used.
type cdpClient struct {
	conn    net.Conn
	br      *bufio.Reader
	mu      sync.Mutex
	nextID  int
	pending map[int]chan cdpReply
	closed  chan struct{}
	once    sync.Once
}

type cdpReply struct {
	result json.RawMessage
	err    string
}

func dialCDP(ctx context.Context, wsURL string) (*cdpClient, error) {
	u, err := url.Parse(wsURL)
	if err != nil || u.Scheme != "ws" || u.User != nil || (u.Hostname() != "127.0.0.1" && u.Hostname() != "localhost") {
		return nil, errors.New("无效的 CDP WebSocket 地址")
	}
	port := u.Port()
	if port == "" {
		port = "80"
	}
	d := net.Dialer{Timeout: 10 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", net.JoinHostPort("127.0.0.1", port))
	if err != nil {
		return nil, err
	}
	keyRaw := make([]byte, 16)
	_, _ = rand.Read(keyRaw)
	key := base64.StdEncoding.EncodeToString(keyRaw)
	path := u.RequestURI()
	reqStr := "GET " + path + " HTTP/1.1\r\n" +
		"Host: " + u.Host + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	deadline := time.Now().Add(10 * time.Second)
	if end, ok := ctx.Deadline(); ok && end.Before(deadline) {
		deadline = end
	}
	_ = conn.SetDeadline(deadline)
	if _, err := io.WriteString(conn, reqStr); err != nil {
		conn.Close()
		return nil, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		conn.Close()
		return nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		conn.Close()
		return nil, fmt.Errorf("CDP WebSocket 握手失败（HTTP %d）", resp.StatusCode)
	}
	_ = conn.SetDeadline(time.Time{})
	c := &cdpClient{conn: conn, br: br, pending: map[int]chan cdpReply{}, closed: make(chan struct{})}
	go c.readLoop()
	return c, nil
}

func (c *cdpClient) Close() {
	c.once.Do(func() {
		close(c.closed)
		_ = c.conn.Close()
	})
}

func (c *cdpClient) writeFrame(opcode byte, payload []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	header := make([]byte, 0, 14)
	header = append(header, 0x80|(opcode&0x0F))
	n := len(payload)
	maskBit := byte(0x80)
	switch {
	case n < 126:
		header = append(header, maskBit|byte(n))
	case n <= 65535:
		header = append(header, maskBit|126, byte(n>>8), byte(n))
	default:
		header = append(header, maskBit|127)
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(n))
		header = append(header, b[:]...)
	}
	mask := make([]byte, 4)
	_, _ = rand.Read(mask)
	header = append(header, mask...)
	masked := make([]byte, n)
	for i := 0; i < n; i++ {
		masked[i] = payload[i] ^ mask[i%4]
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.conn.Write(header); err != nil {
		return err
	}
	_, err := c.conn.Write(masked)
	_ = c.conn.SetWriteDeadline(time.Time{})
	return err
}

func (c *cdpClient) readFrame() (byte, []byte, error) {
	fin, op, payload, err := c.readRawFrame()
	if err != nil || fin {
		return op, payload, err
	}
	data := append([]byte(nil), payload...)
	for {
		fin2, op2, part, err2 := c.readRawFrame()
		if err2 != nil {
			return 0, nil, err2
		}
		if op2 != 0 {
			return 0, nil, errors.New("unexpected frame during fragmentation")
		}
		data = append(data, part...)
		if fin2 {
			return op, data, nil
		}
	}
}

func (c *cdpClient) readRawFrame() (bool, byte, []byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return false, 0, nil, err
	}
	fin := hdr[0]&0x80 != 0
	op := hdr[0] & 0x0F
	masked := hdr[1]&0x80 != 0
	length := uint64(hdr[1] & 0x7F)
	if length == 126 {
		var b [2]byte
		if _, err := io.ReadFull(c.br, b[:]); err != nil {
			return false, 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(b[:]))
	} else if length == 127 {
		var b [8]byte
		if _, err := io.ReadFull(c.br, b[:]); err != nil {
			return false, 0, nil, err
		}
		length = binary.BigEndian.Uint64(b[:])
	}
	if length > 64<<20 {
		return false, 0, nil, errors.New("CDP frame too large")
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(c.br, mask[:]); err != nil {
			return false, 0, nil, err
		}
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(c.br, payload); err != nil {
		return false, 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return fin, op, payload, nil
}

func (c *cdpClient) readLoop() {
	defer c.Close()
	for {
		op, payload, err := c.readFrame()
		if err != nil {
			return
		}
		switch op {
		case 0x8: // close
			return
		case 0x9: // ping -> pong
			_ = c.writeFrame(0xA, payload)
			continue
		case 0xA: // pong
			continue
		}
		if len(payload) == 0 {
			continue
		}
		var msg struct {
			ID     int             `json:"id"`
			Result json.RawMessage `json:"result"`
			Error  *struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(payload, &msg) != nil || msg.ID == 0 {
			continue
		}
		c.mu.Lock()
		ch := c.pending[msg.ID]
		delete(c.pending, msg.ID)
		c.mu.Unlock()
		if ch != nil {
			r := cdpReply{result: msg.Result}
			if msg.Error != nil {
				r.err = msg.Error.Message
			}
			ch <- r
		}
	}
}

func (c *cdpClient) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	c.mu.Lock()
	c.nextID++
	id := c.nextID
	ch := make(chan cdpReply, 1)
	c.pending[id] = ch
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}()

	payload, err := json.Marshal(map[string]any{"id": id, "method": method, "params": params})
	if err != nil {
		return nil, err
	}
	if err := c.writeFrame(0x1, payload); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.closed:
		return nil, errors.New("CDP 连接已关闭")
	case r := <-ch:
		if r.err != "" {
			return nil, errors.New("浏览器调试命令失败")
		}
		return r.result, nil
	}
}

// evaluate runs JS in the page without needing Runtime.enable.
func (c *cdpClient) evaluate(ctx context.Context, expr string) (string, error) {
	raw, err := c.call(ctx, "Runtime.evaluate", map[string]any{
		"expression":    expr,
		"returnByValue": true,
		"awaitPromise":  true,
	})
	if err != nil {
		return "", err
	}
	var out struct {
		Result struct {
			Value any `json:"value"`
		} `json:"result"`
		Exception *struct {
			Text string `json:"text"`
		} `json:"exceptionDetails"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", err
	}
	if out.Exception != nil {
		return "", errors.New("页面脚本异常")
	}
	if out.Result.Value == nil {
		return "", nil
	}
	if s, ok := out.Result.Value.(string); ok {
		return s, nil
	}
	b, _ := json.Marshal(out.Result.Value)
	return string(b), nil
}

func (c *cdpClient) clickAt(ctx context.Context, x, y float64) error {
	steps := []map[string]any{
		{"type": "mouseMoved", "x": x, "y": y},
		{"type": "mousePressed", "x": x, "y": y, "button": "left", "clickCount": 1},
		{"type": "mouseReleased", "x": x, "y": y, "button": "left", "clickCount": 1},
	}
	for _, s := range steps {
		if _, err := c.call(ctx, "Input.dispatchMouseEvent", s); err != nil {
			return err
		}
	}
	return nil
}

func parseCDPList(raw []byte, port int) (string, error) {
	var list []struct {
		Type                 string `json:"type"`
		WebSocketDebuggerURL string `json:"webSocketDebuggerUrl"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		return "", err
	}
	var fallback string
	for _, item := range list {
		u, err := url.Parse(item.WebSocketDebuggerURL)
		if err != nil || u.Scheme != "ws" || u.User != nil || u.Hostname() != "127.0.0.1" || u.Port() != strconv.Itoa(port) {
			continue
		}
		if item.Type == "page" {
			return item.WebSocketDebuggerURL, nil
		}
		if fallback == "" {
			fallback = item.WebSocketDebuggerURL
		}
	}
	if fallback != "" {
		return fallback, nil
	}
	return "", errors.New("未找到 page 调试目标")
}

func cdpListURL(port int) string {
	return "http://127.0.0.1:" + strconv.Itoa(port) + "/json/list"
}

func freeTCPPort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	p := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	return p, nil
}
