package gateway

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"
)

type reservation struct {
	ctx     context.Context
	rt      route
	kind    string
	ticket  *permit
	issue   *problem
	done    chan struct{}
	changed <-chan struct{}
}

func controlRequest(rt route, kind string) bool {
	return rt.owner != nil && (rt.reauth || kind == "refresh" || kind == "catalog" || kind == "points" || kind == "activity" || kind == "draw" || kind == "auth")
}

func (g *gateway) begin(ctx context.Context, rt route, kind string) (context.Context, *permit, *problem) {
	var deadline time.Time
	if controlRequest(rt, kind) && ctx.Value(backgroundKey{}) != true {
		deadline = time.Now().Add(seconds(g.config().Busy))
	}
	for {
		r := g.enqueueBudget(ctx, rt, kind)
		if r.changed == nil || !time.Now().Before(deadline) {
			return r.ctx, r.ticket, r.issue
		}
		timer := time.NewTimer(time.Until(deadline))
		select {
		case <-r.changed:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
			return ctx, nil, netProblem(ctx.Err())
		case <-timer.C:
			return ctx, nil, r.issue
		}
	}
}

// The first waiter starts a writer. Requests arriving during a sync share
// the next sync, without a permanent worker or an artificial batching delay.
func (g *gateway) enqueueBudget(ctx context.Context, rt route, kind string) *reservation {
	r := &reservation{ctx: ctx, rt: rt, kind: kind, done: make(chan struct{})}
	g.queueMu.Lock()
	g.budgetQueue = append(g.budgetQueue, r)
	if !g.flushing {
		g.flushing = true
		go g.flushBudgets()
	}
	g.queueMu.Unlock()
	<-r.done
	return r
}

func (g *gateway) flushBudgets() {
	for {
		g.queueMu.Lock()
		batch := g.budgetQueue
		g.budgetQueue = nil
		if len(batch) == 0 {
			g.flushing = false
			g.queueMu.Unlock()
			return
		}
		g.queueMu.Unlock()
		// Prioritize credential rotations within each group of contenders.
		slices.SortStableFunc(batch, func(a, b *reservation) int {
			if (a.kind == "refresh") == (b.kind == "refresh") {
				return 0
			}
			if a.kind == "refresh" {
				return -1
			}
			return 1
		})
		g.commitBudgetBatch(batch)
		for _, r := range batch {
			close(r.done)
		}
	}
}

// Sequence numbers make replay idempotent if a crash leaves both a new
// snapshot and the previous journal. Only the global counter owns Sequence.
type budgetEntry struct {
	Seq  uint64
	At   int64
	UID  string
	Kind string
}

const checkpointEvery = 128

func (rt route) accountBlockLocked(ctx context.Context, cfg Config, now time.Time, kind string) *problem {
	acct := rt.owner
	issue := acct.outboundBlock(ctx, cfg, now.Unix(), kind)
	if rt.reauth && issue != nil && issue.Code == "login_required" {
		issue = acct.cooldownBlock(now.Unix())
	}
	if issue != nil {
		return issue
	}
	if acct.modelCoolingLocked(rt.model, now) {
		return rateError("model_cooldown", acct.modelCooldowns[modelKey(rt.model)]-now.Unix())
	}
	return nil
}

func (g *gateway) commitBudgetBatch(batch []*reservation) {
	g.budgetMu.Lock()
	defer g.budgetMu.Unlock()
	prev := make(map[string]counter)
	var log bytes.Buffer
	g.mu.Lock()
	for _, r := range batch {
		r.ctx, r.ticket, r.issue = g.reserveLocked(r.ctx, r.rt, r.kind, prev)
		if p := r.issue; p != nil && (p.Code == "account_busy" || p.Code == "global_busy") && controlRequest(r.rt, r.kind) {
			if g.capacityChanged == nil {
				g.capacityChanged = make(chan struct{})
			}
			r.changed = g.capacityChanged
		}
		if t := r.ticket; t != nil {
			uid := ""
			if t.a != nil {
				uid = t.a.UID
			}
			log.Write(encode(budgetEntry{g.limits[""].Sequence, t.start.UnixMilli(), uid, t.kind}))
			log.WriteByte('\n')
		}
	}
	if log.Len() == 0 {
		g.mu.Unlock()
		return
	}
	var snapshot map[string]counter
	seq := prev[""].Sequence
	if g.checkpointPending || seq == 0 || seq/checkpointEvery != g.limits[""].Sequence/checkpointEvery || g.budgetError {
		snapshot = make(map[string]counter, len(g.limits))
		// The sole writer is serialized by budgetMu. Readers can trim the
		// slice header but cannot change the timestamps in this snapshot.
		for k, v := range g.limits {
			snapshot[k] = *v
		}
	}
	g.mu.Unlock()
	err := g.writeBudget(snapshot, log.Bytes())
	g.mu.Lock()
	defer g.mu.Unlock()
	g.budgetError = err != nil
	if err == nil {
		now := time.Now()
		// A stop or credential change may have raced the disk sync. A
		// durable reservation remains charged, but must never go on the wire.
		for _, r := range batch {
			if r.ticket == nil {
				continue
			}
			a := r.rt.owner
			switch {
			case g.cfg.Config.Stop:
				r.issue = localFailure(503, "outbound_stopped", "所有出站请求已停止")
			case r.ctx.Err() != nil:
				r.issue = netProblem(r.ctx.Err())
			case a != nil && (g.accounts[a.UID] != a || a.version != r.rt.version || !r.rt.reauth && a.Access != r.rt.access):
				r.issue = localFailure(409, "changed", "账号已变更")
			case a != nil && a.Disabled:
				r.issue = localFailure(503, "disabled", "账号已停用")
			case r.ticket.background && (!g.cfg.Config.Enabled || a != nil && a.TasksOff):
				r.issue = localFailure(503, "paused", "后台任务暂停")
			case a != nil:
				a.active--
				r.issue = r.rt.accountBlockLocked(r.ctx, g.cfg.Config, now, r.kind)
				a.active++
			}
			if r.issue == nil {
				continue
			}
			r.ticket.dropLocked()
			r.ticket = nil
		}
	}
	if err != nil {
		for k, v := range prev {
			*g.limits[k] = v
		}
		for _, r := range batch {
			if r.ticket != nil {
				r.ticket.dropLocked()
				r.ticket = nil
				r.issue = localFailure(503, "budget_storage", "请求预算无法保存，已拒绝出站")
			}
		}
	}
}

func (g *gateway) writeBudget(snapshot map[string]counter, data []byte) error {
	path := filepath.Join(g.dir, "limits.json")
	wal := filepath.Join(g.dir, "limits.wal")
	if snapshot != nil {
		if info, e := os.Lstat(wal); e == nil && !info.Mode().IsRegular() || e != nil && !os.IsNotExist(e) {
			return errors.New("invalid budget journal path")
		}
		if err := atomicSave(path, snapshot); err != nil {
			return err
		}
		// The snapshot rename committed the counters. Never roll them back
		// on a cleanup failure. Retry with another snapshot before appending.
		err := os.Remove(wal)
		g.checkpointPending = err != nil && !os.IsNotExist(err)
		return nil
	}
	if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
		return errors.New("missing budget checkpoint")
	}
	f, err := os.OpenFile(wal, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	off, err := f.Seek(0, io.SeekEnd)
	if err == nil {
		if _, err = f.Write(data); err == nil {
			err = f.Sync()
		}
		if err != nil {
			_ = f.Truncate(off)
		}
	}
	if e := f.Close(); err == nil {
		err = e
	}
	return err
}

func (g *gateway) replayBudget() error {
	f, err := os.Open(filepath.Join(g.dir, "limits.wal"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	global := g.limits[""]
	if global == nil {
		return errors.New("missing global budget checkpoint")
	}
	// A partial final entry cannot safely be joined to a later append.
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Size() > 0 {
		var last [1]byte
		if _, err := f.ReadAt(last[:], info.Size()-1); err != nil || last[0] != '\n' {
			return errors.New("incomplete budget journal")
		}
	}
	base := global.Sequence
	s := bufio.NewScanner(f)
	for s.Scan() {
		var e budgetEntry
		if decode(s.Bytes(), &e) != nil || e.Seq == 0 || e.At <= 0 || e.Kind == "" || e.UID != "" && !validID.MatchString(e.UID) {
			return errors.New("invalid budget journal")
		}
		if e.Seq <= base {
			continue
		}
		if e.Seq != global.Sequence+1 {
			return errors.New("budget journal sequence gap")
		}
		at := time.UnixMilli(e.At)
		g.countLocked("", at).charge(at, e.Kind)
		global.Sequence = e.Seq
		if e.UID != "" {
			g.countLocked(e.UID, at).charge(at, e.Kind)
		}
	}
	return s.Err()
}
