package gateway

import (
	"bufio"
	"encoding/hex"
	"log"
	"os"
	"path/filepath"
	"time"
)

const (
	sessionJournalLimit = 16 << 20
	maxSessionSeen      = 16384
)

// persistSession appends only digest chains and an opaque random token. The
// journal is intentionally best-effort so a slow or read-only disk never
// delays an inference request or changes its outcome.
func (g *gateway) persistSession(keys []string, token string) {
	if g == nil || g.dir == "" || len(keys) == 0 || token == "" {
		return
	}
	row := obj{"v": 1, "ts": time.Now().Unix(), "token": token, "keys": keys}
	g.sessionFileMu.Lock()
	defer g.sessionFileMu.Unlock()
	path := filepath.Join(g.dir, "sessions.jsonl")
	if st, err := os.Stat(path); err == nil && st.Size() >= sessionJournalLimit {
		_ = os.Rename(path, path+".1")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return
	}
	_, _ = f.Write(append(encode(row), '\n'))
	_ = f.Close()
}

func validSessionDigest(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func (g *gateway) loadSessions() {
	if g == nil || g.dir == "" {
		return
	}
	g.convOnce.Do(func() { g.convs = newConvTracker() })
	for _, suffix := range []string{".1", ""} {
		f, err := os.Open(filepath.Join(g.dir, "sessions.jsonl"+suffix))
		if err != nil {
			continue
		}
		s := bufio.NewScanner(f)
		s.Buffer(make([]byte, 4096), 1<<20)
		for s.Scan() {
			var row obj
			if decode(s.Bytes(), &row) != nil || row == nil || number(row["v"]) != 1 {
				continue
			}
			token := str(row["token"])
			if len(token) < 16 || len(token) > 128 {
				continue
			}
			vals := list(row["keys"])
			keys := make([]string, 0, len(vals))
			valid := len(vals) > 0 && len(vals) <= convMaxNodes
			for _, v := range vals {
				key := str(v)
				if !validSessionDigest(key) {
					valid = false
					break
				}
				keys = append(keys, key)
			}
			if !valid {
				continue
			}
			seen := time.Unix(int64(number(row["ts"])), 0)
			if seen.IsZero() || time.Since(seen) >= convTTL {
				continue
			}
			if g.convs.restore(keys, token, seen) {
				g.observeSessionAt(token, seen)
			}
		}
		if err := s.Err(); err != nil {
			log.Printf("session journal read warning: %v", err)
		}
		_ = f.Close()
	}
}

// observeSession returns whether this token has already been seen by the
// gateway. It is used only for aggregate diagnostics and never for routing.
func (g *gateway) observeSession(token string) bool {
	return g.observeSessionAt(token, time.Now())
}

func (g *gateway) observeSessionAt(token string, seen time.Time) bool {
	if g == nil || token == "" {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.sessionSeen == nil {
		g.sessionSeen = map[string]time.Time{}
	}
	if previous, ok := g.sessionSeen[token]; ok {
		if seen.After(previous) {
			g.sessionSeen[token] = seen
		}
		return seen.Sub(previous) < convTTL
	}
	if len(g.sessionSeen) >= maxSessionSeen {
		now := time.Now()
		var oldest string
		var oldestAt time.Time
		for key, at := range g.sessionSeen {
			if now.Sub(at) >= convTTL {
				delete(g.sessionSeen, key)
			} else if oldest == "" || at.Before(oldestAt) {
				oldest, oldestAt = key, at
			}
		}
		if len(g.sessionSeen) >= maxSessionSeen {
			delete(g.sessionSeen, oldest)
		}
	}
	g.sessionSeen[token] = seen
	return false
}
