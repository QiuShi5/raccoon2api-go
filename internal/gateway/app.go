package gateway

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"
	"time"
)

type localKeys struct {
	Admin string `json:"RACCOON_ADMIN_PASSWORD"`
	API   string `json:"RACCOON_API_KEY"`
}

// Local launches use a separate per-user data directory. Never replace an
// existing secret file, including one left incomplete by another process.
func openLocal(dir string) (localKeys, error) {
	var keys localKeys
	if err := os.MkdirAll(dir, 0700); err != nil {
		return keys, err
	}
	path := filepath.Join(dir, "local-keys.json")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err == nil {
		keys = localKeys{nonce(16), "sk-" + nonce(32)}
		_, err = fmt.Fprintf(f, "{\n  \"RACCOON_ADMIN_PASSWORD\": %q,\n  \"RACCOON_API_KEY\": %q\n}\n", keys.Admin, keys.API)
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
		return keys, err
	}
	if !os.IsExist(err) {
		return keys, err
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return keys, err
	}
	if json.Unmarshal(b, &keys) != nil || keys.API == "" || keys.Admin == "" || keys.API == keys.Admin {
		return keys, fmt.Errorf("invalid local-keys.json")
	}
	return keys, nil
}

func applyGatewayCredentials(g *gateway, key, password string) {
	g.key, g.password = key, password
	g.loadAdminSessions()
}

// Main parses CLI flags and runs the gateway until SIGINT/SIGTERM.
func Main() {
	local := flag.Bool("local", runtime.GOOS == "windows" && len(os.Args) == 1 && os.Getenv("RACCOON_API_KEY") == "" && os.Getenv("RACCOON_ADMIN_PASSWORD") == "", "loopback with private per-user configuration")
	host := flag.String("host", base("RACCOON_HOST", "127.0.0.1"), "listen address")
	port := flag.Int("port", envInt("RACCOON_PORT", 8788), "listen port")
	healthcheck := flag.Bool("healthcheck", false, "check the local gateway health and exit")
	dir := flag.String("data-dir", base("RACCOON_DATA_DIR", "./data"), "writable data directory")
	key := flag.String("api-key", os.Getenv("RACCOON_API_KEY"), "gateway key (prefer environment)")
	pw := flag.String("admin-password", os.Getenv("RACCOON_ADMIN_PASSWORD"), "admin password (prefer environment)")
	flag.Parse()
	if *healthcheck {
		client := http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		resp, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/health", *port))
		if err != nil {
			log.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			log.Fatal(resp.Status)
		}
		return
	}
	if *local {
		root, e := os.UserConfigDir()
		if runtime.GOOS == "windows" {
			root, e = os.UserCacheDir()
		} // LocalAppData, not Roaming
		if e != nil {
			log.Fatal(e)
		}
		*host = "127.0.0.1"
		*dir = filepath.Join(root, "raccoon2api-go")
		keys, e := openLocal(*dir)
		if e != nil {
			log.Fatal(e)
		}
		*key, *pw = keys.API, keys.Admin
		log.Printf("Local login and API key file: %s", filepath.Join(*dir, "local-keys.json"))
	}
	if *key == "" || *pw == "" || *key == *pw {
		log.Fatal("provide distinct RACCOON_API_KEY and RACCOON_ADMIN_PASSWORD")
	}
	g, e := newGateway(*dir)
	if e != nil {
		log.Fatal(e)
	}
	applyGatewayCredentials(g, *key, *pw)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if e := Run(ctx, net.JoinHostPort(*host, fmt.Sprint(*port)), g); e != nil {
		log.Fatal(e)
	}
}
