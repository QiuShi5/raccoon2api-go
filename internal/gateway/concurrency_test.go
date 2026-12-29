package gateway

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestLiveConcurrencyLimits(t *testing.T) {
	started := make(chan string, 8)
	finish := make(chan struct{})
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == catalogPath {
			models(w)
			return
		}
		started <- r.Header.Get("Authorization")
		select {
		case <-finish:
		case <-r.Context().Done():
			return
		case <-time.After(5 * time.Second):
			return
		}
		fmt.Fprint(w, complete)
	})
	done := make(chan *httptest.ResponseRecorder, 8)
	pending := 0
	defer func() {
		close(finish)
		for ; pending > 0; pending-- {
			<-done
		}
	}()
	admit := func(want string) {
		t.Helper()
		pending++
		go func() { done <- request(g, "/v1/chat/completions", sample) }()
		select {
		case got := <-started:
			if got != "Bearer "+want {
				t.Fatalf("wrong account: %s", got)
			}
		case w := <-done:
			pending--
			t.Fatalf("unexpected early response %d: %s", w.Code, w.Body)
		case <-time.After(3 * time.Second):
			t.Fatal("request did not reach upstream")
		}
	}
	config := func(total, per int) {
		t.Helper()
		check(t, request(g, "/admin/settings", obj{"raccoon": obj{"global_max_concurrent": total, "max_concurrent": per, "busy_wait_seconds": 0}}), 200)
	}
	accountCap := func(uid string, n int) {
		t.Helper()
		check(t, request(g, "/admin/accounts/max-concurrent", obj{"uid": uid, "max_concurrent": n}), 200)
	}
	config(2, 1)
	check(t, request(g, "/admin/accounts/import", obj{"uid": "two", "access_token": "token-two", "max_concurrent": 2}), 200)
	admit("up-token")
	admit("token-two")
	// One account still has room, but global admission must win even across protocols.
	check(t, request(g, "/v1/messages", sample), 429)
	check(t, request(g, "/v1/images/generations", obj{"prompt": "test"}), 429)
	config(4, 1)
	admit("token-two")
	check(t, request(g, "/v1/chat/completions", sample), 429)
	accountCap("two", 1)
	accountCap("one", 2)
	admit("up-token")
	config(1, 3)
	check(t, request(g, "/v1/chat/completions", sample), 429)
	state := g.state()
	if state["global_inflight"] != 4 {
		t.Fatalf("active count %v", state["global_inflight"])
	}
	rows := state["accounts"].([]obj)
	if rows[0]["inflight"] != 2 || rows[1]["inflight"] != 2 || rows[1]["effective_max_concurrent"] != 1 {
		t.Fatalf("incorrect usage %v", rows)
	}
	accountCap("one", 0)
	if g.state()["accounts"].([]obj)[0]["effective_max_concurrent"] != 3 {
		t.Fatal("default not restored")
	}
	for ; pending > 0; pending-- {
		finish <- struct{}{}
		check(t, <-done, 200)
	}
	if g.state()["global_inflight"] != 0 {
		t.Fatal("global slots leaked")
	}
	for _, a := range g.all() {
		if a.busy != 0 {
			t.Fatal("account slot leaked")
		}
	}
	next, e := newGateway(g.dir)
	if e != nil {
		t.Fatal(e)
	}
	if next.config().GlobalConcurrent != 1 || next.config().Concurrent != 3 || next.all()[0].Concurrent != 0 || next.all()[1].Concurrent != 1 {
		t.Fatal("limits did not survive restart")
	}
}

func TestConcurrencyValidationAndMigration(t *testing.T) {
	t.Setenv("RACCOON_MAX_CONCURRENT_CHAT", "7")
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream") })
	if g.config().GlobalConcurrent != 7 || g.all()[0].concurrencyLimit(g.config()) != 2 {
		t.Fatal("legacy limits")
	}
	for _, n := range []any{-1, 1001, 1.5, nil, "2", true} {
		check(t, request(g, "/admin/accounts/max-concurrent", obj{"uid": "one", "max_concurrent": n}), 400)
		check(t, request(g, "/admin/accounts/import", obj{"uid": "two", "access_token": "tok-two", "max_concurrent": n}), 400)
		for _, k := range []string{"global_max_concurrent", "max_concurrent"} {
			check(t, request(g, "/admin/settings", obj{"raccoon": obj{k: n}}), 400)
		}
	}
	for _, k := range []string{"global_max_concurrent", "max_concurrent"} {
		check(t, request(g, "/admin/settings", obj{k: 0}), 400)
	}
	check(t, request(g, "/admin/accounts/max-concurrent", obj{"uid": "one"}), 400)
	if len(g.all()) != 1 || g.all()[0].Concurrent != 0 || g.config().GlobalConcurrent != 7 || g.config().Concurrent != 2 {
		t.Fatal("invalid values changed settings")
	}
	check(t, request(g, "/admin/accounts/max-concurrent", obj{"uid": "one", "max_concurrent": 4}), 200)
	check(t, request(g, "/admin/accounts/import", obj{"uid": "one", "access_token": "updated"}), 200)
	if g.all()[0].Concurrent != 4 {
		t.Fatal("reimport reset override")
	}
}
