package gateway

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func reserveForTest(t *testing.T, g *gateway, rt route, kind string) *permit {
	t.Helper()
	_, ticket, p := g.begin(context.Background(), rt, kind)
	if p != nil {
		t.Fatal(p)
	}
	return ticket
}

func TestControlSlotsAndStrictCap(t *testing.T) {
	g := localAccounts(t)
	rt, p := g.route(g.accounts["one"])
	if p != nil {
		t.Fatal(p)
	}
	check(t, request(g, "/admin/settings", obj{"global_max_concurrent": 2, "max_concurrent": 2, "busy_wait_seconds": 0, "control_reserve": 1}), 200)
	a := reserveForTest(t, g, rt, "inference")
	b := reserveForTest(t, g, rt, "inference")
	defer a.finish(200)
	defer b.finish(200)
	for _, kind := range []string{"refresh", "catalog", "points"} {
		c := reserveForTest(t, g, rt, kind)
		for _, blocked := range []string{"refresh", "inference", "image"} {
			if _, ticket, p := g.begin(context.Background(), rt, blocked); p == nil || p.Status != 429 || ticket != nil {
				t.Fatal("exceeded slot limit", blocked, p)
			}
		}
		c.finish(200)
	}
	check(t, request(g, "/admin/settings", obj{"control_reserve": 0}), 200)
	if _, _, p := g.begin(context.Background(), rt, "refresh"); p == nil || p.Code != "account_busy" {
		t.Fatal("strict limit not honored", p)
	}
	check(t, request(g, "/admin/settings", obj{"busy_wait_seconds": 3}), 200)
	result := make(chan *problem, 1)
	go func() {
		_, ticket, p := g.begin(context.Background(), rt, "refresh")
		if ticket != nil {
			ticket.finish(200)
		}
		result <- p
	}()
	select {
	case p := <-result:
		t.Fatal("expected wait", p)
	case <-time.After(50 * time.Millisecond):
	}
	b.finish(200)
	select {
	case p := <-result:
		if p != nil {
			t.Fatal(p)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waiter was not woken")
	}
	a.finish(200)
	if g.controls != 0 || g.active != 0 || g.limits[""].Today != 6 || g.limits["one"].Refresh != 2 {
		t.Fatal("incorrect ticket accounting")
	}
}

func TestBudgetReplayAndCheckpoint(t *testing.T) {
	g := localAccounts(t)
	rt, _ := g.route(g.accounts["one"])
	path := filepath.Join(g.dir, "limits.wal")
	var old []byte
	for i := 1; i <= checkpointEvery+1; i++ {
		reserveForTest(t, g, rt, "refresh").finish(200)
		switch i {
		case checkpointEvery - 1:
			var e error
			old, e = os.ReadFile(path)
			if e != nil {
				t.Fatal(e)
			}
		case checkpointEvery:
			if _, e := os.Stat(path); !os.IsNotExist(e) {
				t.Fatal("checkpoint did not retire journal")
			}
			// A crash after checkpoint rename but before journal removal.
			if e := os.WriteFile(path, old, 0600); e != nil {
				t.Fatal(e)
			}
		}
	}
	next, e := newGateway(g.dir)
	if e != nil {
		t.Fatal(e)
	}
	for _, id := range []string{"", "one"} {
		if c := next.limits[id]; c == nil || c.Today != checkpointEvery+1 || c.Refresh != checkpointEvery+1 {
			t.Fatalf("incorrect replay %q: %+v", id, c)
		}
	}
	if next.limits[""].Sequence != checkpointEvery+1 {
		t.Fatal("sequence did not survive restart")
	}
	entry := encode(budgetEntry{Seq: checkpointEvery + 2, At: time.Now().UnixMilli(), Kind: "refresh"})
	for _, bad := range [][]byte{[]byte("invalid\n"), entry, append(entry, '\n')} {
		if e := os.WriteFile(path, bad, 0600); e != nil {
			t.Fatal(e)
		}
		if _, e := newGateway(g.dir); e == nil {
			t.Fatal("corrupt, partial or discontinuous journal accepted")
		}
	}
}

func TestBudgetAppendFailureRollsBack(t *testing.T) {
	g := localAccounts(t)
	rt, _ := g.route(g.accounts["one"])
	reserveForTest(t, g, rt, "inference").finish(200)
	wal := filepath.Join(g.dir, "limits.wal")
	if e := os.Mkdir(wal, 0700); e != nil {
		t.Fatal(e)
	}
	if _, ticket, p := g.begin(context.Background(), rt, "refresh"); ticket != nil || p == nil || p.Code != "budget_storage" {
		t.Fatal("storage failure did not fail closed", p)
	}
	if !g.budgetError || g.active != 0 || g.controls != 0 || len(g.outbound) != 0 || g.limits["one"].Today != 1 || g.limits[""].Sequence != 1 {
		t.Fatal("failed reservation leaked")
	}
	if e := os.Remove(wal); e != nil {
		t.Fatal(e)
	}
	reserveForTest(t, g, rt, "points").finish(200)
	next, e := newGateway(g.dir)
	if e != nil || next.limits["one"].Today != 2 || next.limits[""].Refresh != 0 || g.budgetError {
		t.Fatal("budget did not recover", e)
	}
}

func TestBindingRecoveryAcrossCommitPoint(t *testing.T) {
	for _, commit := range []bool{false, true} {
		t.Run(fmt.Sprint(commit), func(t *testing.T) {
			g := localAccounts(t)
			next := g.cfg
			next.Slots = []Slot{{ID: "proxy", URL: "https://127.0.0.1:1234", Enabled: true}}
			plan := bindingPlan{digest(string(encode(next.Slots))), map[string]string{"one": "proxy"}}
			d := g.accounts["one"].Account
			d.Slot = "proxy"
			if e := atomicSave(g.bindingPath(), plan); e != nil {
				t.Fatal(e)
			}
			if e := atomicSave(g.path("one"), d); e != nil {
				t.Fatal(e)
			}
			if commit {
				if e := atomicSave(filepath.Join(g.dir, "settings.json"), next); e != nil {
					t.Fatal(e)
				}
			}
			recovered, e := newGateway(g.dir)
			if e != nil {
				t.Fatal(e)
			}
			if (recovered.accounts["one"].Slot == "proxy") != commit || (len(recovered.cfg.Slots) > 0) != commit {
				t.Fatal("inconsistent recovery")
			}
			if _, e := os.Stat(g.bindingPath()); !os.IsNotExist(e) {
				t.Fatal("transaction marker still present")
			}
		})
	}
}

func TestBindingFailureAfterStaging(t *testing.T) {
	g := localAccounts(t)
	settings := filepath.Join(g.dir, "settings.json")
	if e := os.Rename(settings, settings+".bak"); e != nil {
		t.Fatal(e)
	}
	if e := os.Mkdir(settings, 0700); e != nil {
		t.Fatal(e)
	}
	if e := g.settings(obj{"proxy_slots": []Slot{{ID: "proxy", URL: "http://localhost:1234", Enabled: true}}}); e == nil {
		t.Fatal("expected settings write error")
	}
	var d Account
	raw, e := os.ReadFile(g.path("one"))
	if e != nil || decode(raw, &d) != nil || d.Slot != "" || len(g.cfg.Slots) > 0 || g.accounts["one"].Slot != "" {
		t.Fatal("failed to undo staged writes")
	}
}

func TestRiskTailRotation(t *testing.T) {
	g := localAccounts(t)
	g.audit(obj{"event": "review", "account": "one"})
	g.audit(obj{"event": "request", "account": "one"})
	restarted, e := newGateway(g.dir)
	if e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(g.dir, "audit.jsonl")
	for _, event := range []string{"recovered", "outbound"} {
		if e := os.Truncate(path, 32<<20); e != nil {
			t.Fatal(e)
		}
		restarted.audit(obj{"event": event})
	}
	rows := restarted.auditRows(true, "20")["rows"].([]obj)
	if len(rows) != 2 || rows[0]["event"] != "outbound" || rows[1]["event"] != "recovered" {
		t.Fatal("wrong rotation", rows)
	}
}
