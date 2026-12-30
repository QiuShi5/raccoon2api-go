package gateway

import (
	"bufio"
	"context"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

func (g *gateway) callback(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	code := q.Get("code")
	if code == "" {
		code = q.Get("authorization_code")
	}
	_, e := g.authorization(r.Context(), "accounts/oauth/callback", obj{"session_id": q.Get("state"), "code": code})
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if e != nil {
		http.Error(w, "授权失败或链接已过期", 400)
		return
	}
	_, _ = io.WriteString(w, "授权成功，可以关闭此页面。")
}
func (g *gateway) checkin(ctx context.Context, a *account) (obj, *problem) {
	a.claimMu.Lock()
	defer a.claimMu.Unlock()
	status, m, p := g.dailyStatus(ctx, a)
	if p != nil {
		return nil, p
	}
	balance, p := g.balance(ctx, a)
	if p != nil {
		return nil, p
	}
	g.mu.Lock()
	if g.accounts[a.UID] == a {
		d := a.Account
		d.Claim = status
		if err := g.saveLocked(a, d); err != nil {
			log.Print(err)
		}
	}
	g.mu.Unlock()
	return obj{"status": status, "points": m["points"], "business_date": m["business_date"], "balance": balance, "claim_url": g.origin + "/work/home"}, nil
}

// One bounded worker prevents sweeps from overlapping each other or accumulating
// a goroutine per account. Recheck all switches after the job leaves the queue.
type maintenance struct {
	account *account
	name    string
}

func (g *gateway) maintain(ctx context.Context, job maintenance) {
	a := job.account
	g.mu.Lock()
	c := g.cfg.Config
	blocked := !c.Enabled || c.Stop || g.accounts[a.UID] != a || a.TasksOff || a.busy > 0 || a.active > 0 || a.blocked(time.Now().Unix(), false) != nil
	g.mu.Unlock()
	if blocked || ctx.Err() != nil {
		return
	}
	ctx = context.WithValue(ctx, backgroundKey{}, true)
	var p *problem
	switch job.name {
	case "keepalive":
		p = g.token(ctx, a, "")
	case "credits":
		if c.AutoClaim {
			_, p = g.balance(ctx, a)
		}
	case "checkin":
		if c.AutoClaim {
			_, p = g.checkin(ctx, a)
		}
	}
	g.penalize(a, p)
}
func (g *gateway) scheduler(ctx context.Context) {
	queue := make(chan maintenance, 16)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case job := <-queue:
				g.maintain(ctx, job)
			}
		}
	}()
	next := map[string]time.Time{}
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		g.mu.Lock()
		g.gcLoginLocked()
		c := g.cfg.Config
		g.mu.Unlock()
		if c.Enabled && !c.Stop {
			for _, name := range []string{"keepalive", "credits", "checkin"} {
				interval := min(envInt("RACCOON_KEEPALIVE_INTERVAL", 1800), max(15, min(c.Skew, 300)))
				if name != "keepalive" && !c.AutoClaim {
					continue
				}
				if name == "credits" {
					interval = envInt("RACCOON_CREDITS_INTERVAL", 3600)
				}
				if name == "checkin" {
					if time.Now().In(beijing).Hour() < 8 {
						continue
					}
					interval = envInt("RACCOON_CHECKIN_INTERVAL", 21600)
				}
				if next[name].After(time.Now()) {
					continue
				}
				for _, a := range g.all() {
					select {
					case queue <- maintenance{a, name}:
					case <-ctx.Done():
						return
					}
				}
				next[name] = time.Now().Add(seconds(interval))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
func (g *gateway) record(row obj) {
	g.journal.Lock()
	defer g.journal.Unlock()
	path := filepath.Join(g.dir, "usage.jsonl")
	if f, e := os.Stat(path); e == nil && f.Size() > 32<<20 {
		if e = os.Rename(path, path+".1"); e != nil {
			log.Print("usage rotation failed")
		}
	}
	f, e := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if e != nil {
		log.Print("usage journal unavailable")
		return
	}
	defer f.Close()
	if _, e = f.Write(append(encode(row), '\n')); e != nil {
		log.Print("usage write failed")
	}
}
func (g *gateway) usage(limit string) obj {
	n, e := strconv.Atoi(limit)
	if e != nil || n <= 0 {
		n = 200
	}
	n = min(n, 2000)
	g.journal.Lock()
	defer g.journal.Unlock()
	rows := []obj{}
	f, e := os.Open(filepath.Join(g.dir, "usage.jsonl"))
	if e == nil {
		defer f.Close()
		if info, e := f.Stat(); e == nil && info.Size() > int64(n)*4096 {
			_, _ = f.Seek(-int64(n)*4096, io.SeekEnd)
		}
		s := bufio.NewScanner(f)
		for s.Scan() {
			var row obj
			if decode(s.Bytes(), &row) == nil && row != nil {
				rows = append(rows, row)
			}
		}
	}
	if len(rows) > n {
		rows = rows[len(rows)-n:]
	}
	var total, failed int
	byModel, byAccount := map[string]int{}, map[string]int{}
	for _, row := range rows {
		if number(row["status"]) >= 400 {
			failed++
		}
		u := object(row["usage"])
		if n, err := strconv.Atoi(str(u["total_tokens"])); err == nil && n >= 0 {
			total += n
		} else {
			total += int(number(first(u, "input_tokens", "prompt_tokens")) + number(first(u, "output_tokens", "completion_tokens")))
		}
		byModel[str(row["model"])]++
		byAccount[str(row["account"])]++
	}
	return obj{"ok": true, "rows": rows, "summary": obj{"requests": len(rows), "failed": failed, "total_tokens": total, "by_model": byModel, "by_account": byAccount}}
}
