package gateway

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
)

// One worker, at most eight outstanding batches, and no restart of old work.
type jobCenter struct {
	mu               sync.Mutex
	history          []*adminJob
	queue            []*adminJob
	running, closing bool
}
type adminJob struct {
	ID       string   `json:"id"`
	Action   string   `json:"action"`
	State    string   `json:"state"`
	Total    int      `json:"total"`
	Created  int64    `json:"created_at"`
	Finished int64    `json:"finished_at,omitempty"`
	Results  []obj    `json:"results"`
	Skipped  []string `json:"skipped,omitempty"`
	ctx      context.Context
	cancel   context.CancelFunc
	targets  []*account
}

func (j *adminJob) view() adminJob {
	v := *j
	v.ctx, v.cancel, v.targets = nil, nil, nil
	v.Results = slices.Clone(j.Results)
	return v
}
func (g *gateway) listJobs() obj {
	c := &g.jobs
	c.mu.Lock()
	jobs := []adminJob{}
	for i := len(c.history) - 1; i >= 0; i-- {
		jobs = append(jobs, c.history[i].view())
	}
	c.mu.Unlock()
	return obj{"ok": true, "jobs": jobs, "schedule": g.maintenanceSchedule()}
}
func (g *gateway) startJob(m obj) (obj, error) {
	action := str(m["action"])
	if !slices.Contains([]string{"test", "keepalive", "credits/refresh", "checkin", "probe-recover"}, action) {
		return nil, errors.New("unsupported job action")
	}
	targets, e := g.selected(m, false)
	if e != nil {
		return nil, e
	}
	if len(targets) > 500 {
		return nil, errors.New("每个任务最多选择 500 个账号")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cfg.Config.Stop {
		return nil, localFailure(503, "outbound_stopped", "所有出站请求已停止")
	}
	c := &g.jobs
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing || len(c.queue) >= 7 && c.running {
		return nil, localFailure(503, "jobs_busy", "任务队列已满或服务正在关闭")
	}
	ctx, cancel := context.WithCancel(context.Background())
	j := &adminJob{ID: nonce(12), Action: action, Created: time.Now().Unix(), Total: len(targets), State: "queued", targets: targets, ctx: ctx, cancel: cancel, Results: []obj{}}
	c.queue = append(c.queue, j)
	c.history = append(c.history, j)
	if len(c.history) > 32 {
		c.history = c.history[1:]
	}
	if !c.running {
		c.running = true
		go g.drainJobs()
	}
	return obj{"ok": true, "job": j.view()}, nil
}
func (c *jobCenter) stop(id string, closing bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if closing {
		c.closing = true
	}
	found := false
	for _, j := range c.history {
		if id != "" && id != j.ID {
			continue
		}
		found = true
		if j.Finished == 0 {
			j.State = "cancelling"
			j.cancel()
		}
	}
	return found
}
func (g *gateway) drainJobs() {
	c := &g.jobs
	for {
		c.mu.Lock()
		if len(c.queue) == 0 {
			c.running = false
			c.mu.Unlock()
			return
		}
		j := c.queue[0]
		c.queue[0] = nil
		c.queue = c.queue[1:]
		if j.ctx.Err() == nil {
			j.State = "running"
		}
		c.mu.Unlock()
		state := "completed"
		for _, a := range j.targets {
			if j.ctx.Err() != nil {
				break
			}
			out, e := g.runSelected(j.ctx, j.Action, nil, []*account{a})
			row := obj{"uid": a.UID, "ok": out["ok"] == true}
			stop := false
			if e != nil || out["ok"] != true {
				state = "failed"
				row["error"] = out["error"]
				if p, ok := e.(*problem); ok {
					row["error"] = p.Code
					if p.Wait > 0 {
						row["retry_after"] = p.Wait
					}
					stop = batchStopProblem(p)
				} else if e != nil {
					if row["error"] == nil {
						row["error"] = e.Error()
					}
					stop = true
				}
			} else if j.Action == "checkin" {
				row["status"] = object(out["data"])["status"]
			}
			c.mu.Lock()
			j.Results = append(j.Results, row)
			c.mu.Unlock()
			if stop {
				break
			}
		}
		c.mu.Lock()
		if j.ctx.Err() != nil {
			state = "cancelled"
		}
		j.State, j.Finished = state, time.Now().Unix()
		j.cancel()
		for _, a := range j.targets[len(j.Results):] {
			j.Skipped = append(j.Skipped, a.UID)
		}
		j.targets = nil
		c.mu.Unlock()
	}
}
