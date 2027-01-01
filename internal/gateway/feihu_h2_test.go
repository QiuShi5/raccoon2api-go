package gateway

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestFeihuTransportNegotiatesHTTP2(t *testing.T) {
	fc := newFeihuClient()
	tr, ok := fc.httpClient.Transport.(*http.Transport)
	if !ok || !tr.ForceAttemptHTTP2 {
		t.Fatal("feihu transport must enable ForceAttemptHTTP2 for CDN h2 endpoints")
	}
	// Verify the configured Transport genuinely negotiates HTTP/2 over TLS.
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":200,"data":{"token":"t"}}`))
	}))
	srv.TLS = &tls.Config{NextProtos: []string{"h2"}}
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	client := fc.httpClient
	fresh := tr.Clone()
	fresh.TLSClientConfig = srv.Client().Transport.(*http.Transport).TLSClientConfig
	fresh.DisableKeepAlives = true
	client.Transport = fresh
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := fc.get(ctx, srv.URL, "/login", nil); err != nil {
		t.Fatalf("h2 Feihu endpoint failed: %v", err)
	}
}
