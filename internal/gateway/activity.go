package gateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const activityPath = "/api/web/community/v1/activities/2026-winter"
const activityPage = "https://community.xiaohuanxiong.com/2026-winter"

type activityWorker struct {
	run  sync.Mutex
	mu   sync.Mutex
	last obj
}
type drawRecord struct {
	UID     string `json:"uid"`
	Day     string `json:"day"`
	Request string `json:"request_id"`
	State   string `json:"state"`
	Prize   string `json:"prize,omitempty"`
}

func (g *gateway) drawPath(uid string) string {
	return filepath.Join(g.dir, "winter-"+digest(uid)+".json")
}
func (g *gateway) lastDraw(uid string) (drawRecord, error) {
	b, err := os.ReadFile(g.drawPath(uid))
	var d drawRecord
	if os.IsNotExist(err) {
		return d, nil
	}
	if err != nil || decode(b, &d) != nil || d.UID != uid || d.Day == "" || d.Request == "" || (d.State != "pending" && d.State != "confirmed" && d.State != "reviewed") {
		return d, errors.New("无法读取抽奖记录，自动抽奖已暂停")
	}
	return d, nil
}
func (g *gateway) activityView() obj {
	c := g.config()
	a := &g.activity
	a.mu.Lock()
	last := a.last
	a.mu.Unlock()
	out := obj{"ok": true, "uid": c.ActivityUID, "auto_draw": c.AutoDraw, "page": activityPage}
	if c.ActivityUID != "" {
		if last["uid"] == c.ActivityUID {
			out["last"] = last
		}
		if d, e := g.lastDraw(c.ActivityUID); e != nil {
			out["draw_error"] = e.Error()
		} else if d.Day != "" {
			out["draw"] = d
		}
	}
	return out
}
func (g *gateway) resolveDraw(m obj) (obj, error) {
	if !g.activity.run.TryLock() {
		return nil, errors.New("活动检查进行中")
	}
	defer g.activity.run.Unlock()
	uid := g.config().ActivityUID
	if uid == "" || m["uid"] != uid || m["confirm"] != true {
		return nil, errors.New("请核对官方抽奖记录并确认")
	}
	d, e := g.lastDraw(uid)
	if e != nil || d.State != "pending" || d.Request != str(m["request_id"]) {
		return nil, errors.New("待核对记录已变更")
	}
	d.State = "reviewed"
	if atomicSave(g.drawPath(uid), d) != nil {
		return nil, errors.New("无法保存核对记录")
	}
	g.audit(obj{"event": "draw_reviewed", "account": uid, "request_id": d.Request})
	return g.activityView(), nil
}

func (g *gateway) activityLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	var next time.Time
	var prev string
	for {
		c := g.config()
		if c.Enabled && !c.Stop && c.ActivityUID != "" && (prev != c.ActivityUID || !time.Now().Before(next)) && time.Now().In(beijing).Hour() >= 8 {
			_, _ = g.checkActivity(context.WithValue(ctx, backgroundKey{}, true), c.ActivityUID)
			prev, next = c.ActivityUID, time.Now().Add(30*time.Minute)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// The signed-in desktop app owns participation and consent. Only a confirmed
// calendar entry for today's business date can unlock a free draw.
func calendarStatus(m obj, day string) string {
	for _, v := range list(m["cycles"]) {
		for _, d := range list(object(v)["days"]) {
			if object(d)["date"] == day {
				switch object(d)["status"] {
				case "checked", "checked_auto", "checked_makeup":
					return "checked"
				default:
					return "manual_required"
				}
			}
		}
	}
	return "inactive"
}

func (g *gateway) checkActivity(ctx context.Context, uid string) (obj, error) {
	worker := &g.activity
	if !worker.run.TryLock() {
		return nil, localFailure(409, "activity_busy", "活动检查进行中")
	}
	defer worker.run.Unlock()
	g.mu.Lock()
	a := g.accounts[uid]
	cfg := g.cfg.Config
	if ctx.Value(backgroundKey{}) == true && (!cfg.Enabled || a == nil || a.TasksOff || a.busy > 0 || a.active > 0) {
		g.mu.Unlock()
		return nil, localFailure(409, "paused", "后台任务暂停或账号正忙")
	}
	g.mu.Unlock()
	if cfg.Stop {
		return nil, localFailure(503, "outbound_stopped", "所有出站请求已停止")
	}
	if a == nil || uid == "" || uid != cfg.ActivityUID {
		return nil, errors.New("请选择已授权的活动账号")
	}
	now := time.Now().In(beijing)
	day := now.Format(time.DateOnly)
	status := obj{"uid": uid, "day": day, "checked_at": now.Unix()}
	finish := func(p *problem) (obj, error) {
		if p != nil {
			status["error"] = p.Code
		}
		worker.mu.Lock()
		worker.last = status
		worker.mu.Unlock()
		if p != nil {
			return nil, p
		}
		return g.activityView(), nil
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	if p := g.token(ctx, a, ""); p != nil {
		return finish(p)
	}
	rt, p := g.routeFor(ctx, a)
	if p != nil {
		return finish(p)
	}
	calendar, p := g.communityCall(ctx, rt, "/checkin/calendar", nil)
	if p != nil {
		return finish(p)
	}
	status["status"] = calendarStatus(calendar, day)
	if status["status"] == "inactive" {
		return finish(nil)
	}
	assets, p := g.communityCall(ctx, rt, "/me/assets", nil)
	if p != nil {
		return finish(p)
	}
	var left int
	if assets["draw_count"] == nil || decode(encode(assets["draw_count"]), &left) != nil || left < 0 {
		return finish(fail(502, "activity_assets", "活动剩余次数无效"))
	}
	status["draw_count"] = left
	status["days"] = int(number(assets["total_checkin_days"]))
	status["nuts"] = number(assets["nut_balance"])
	if status["status"] != "checked" || left == 0 || !cfg.AutoDraw {
		return finish(nil)
	}
	d, err := g.lastDraw(uid)
	if err != nil {
		return finish(localFailure(503, "draw_storage", err.Error()))
	}
	if d.State == "pending" || d.Day >= day {
		return finish(nil)
	}
	current := g.config()
	if !current.AutoDraw || current.ActivityUID != uid || current.Stop || ctx.Err() != nil || time.Now().In(beijing).Format(time.DateOnly) != day {
		return finish(localFailure(409, "changed", "活动配置或日期已变化"))
	}
	// Persist before dispatch. Even a crash between the POST and its reply
	// requires reconciliation. A new request ID is never generated as a retry.
	id := nonce(16)
	id = fmt.Sprintf("%s-%s-4%s-8%s-%s", id[:8], id[8:12], id[13:16], id[17:20], id[20:])
	previous := d
	d = drawRecord{UID: uid, Day: day, Request: id, State: "pending"}
	if atomicSave(g.drawPath(uid), d) != nil {
		return finish(localFailure(503, "draw_storage", "无法保存抽奖记录，已停止"))
	}
	result, p := g.communityCall(ctx, rt, "/lottery/draw", obj{"request_id": id})
	var after int
	if p == nil && (result["draw_count"] == nil || decode(encode(result["draw_count"]), &after) != nil || after != left-1) {
		p = fail(502, "draw_uncertain", "抽奖结果未知，请核对官方记录")
	}
	if p != nil {
		if p.Local || p.unsent {
			// Never submitted. Restore the prior record if there was one.
			if previous.Day == "" {
				_ = os.Remove(g.drawPath(uid))
			} else {
				_ = atomicSave(g.drawPath(uid), previous)
			}
		} else {
			g.audit(obj{"event": "draw_uncertain", "account": uid, "request_id": id, "code": p.Code})
		}
		return finish(p)
	}
	d.State = "confirmed"
	if prize, ok := result["prize_name"].(string); ok && len(prize) <= 128 {
		d.Prize = prize
	}
	if atomicSave(g.drawPath(uid), d) != nil {
		return finish(localFailure(503, "draw_storage", "结果保存失败，请核对官方记录"))
	}
	status["draw_count"] = after
	g.audit(obj{"event": "draw_confirmed", "account": uid, "request_id": id})
	return finish(nil)
}

// Unlike ordinary control calls, never automatically resubmit a draw on a 401.
func (g *gateway) communityCall(ctx context.Context, rt route, path string, in obj) (obj, *problem) {
	ctx, cancel := context.WithTimeout(ctx, seconds(g.config().Timeout))
	defer cancel()
	var body []byte
	if in != nil {
		body = encode(in)
	}
	h := http.Header{"Referer": {activityPage}, "Origin": {"https://community.xiaohuanxiong.com"}}
	resp, p := g.send(ctx, rt, g.community+activityPath+path, "application/json", body, h)
	if p != nil {
		return nil, p
	}
	_, m, p := readJSON(resp, 2<<20)
	if p != nil {
		return nil, p
	}
	if m["biz_code"] != "success" || object(m["data"]) == nil {
		return nil, fail(502, "activity_response", "活动接口未确认成功，请在官方页面核对")
	}
	return object(m["data"]), nil
}
