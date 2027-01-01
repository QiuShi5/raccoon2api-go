package gateway

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const activityPath = "/api/web/community/v1/activities/2026-winter"
const activityPage = "https://community.xiaohuanxiong.com/2026-winter"
const maxDailyDraws = 10
const maxPrizes = 200

func normalizeActivityIDs(raw []string) []string {
	ids := make([]string, 0, len(raw))
	seen := make(map[string]bool, len(raw))
	for _, value := range raw {
		uid := strings.TrimSpace(value)
		if uid != "" && !seen[uid] {
			ids = append(ids, uid)
			seen[uid] = true
		}
	}
	return ids
}

func (cfg Config) activityIDs() []string {
	return normalizeActivityIDs(append([]string{cfg.ActivityUID}, cfg.ActivityUIDs...))
}

func (cfg Config) hasActivityUID(uid string) bool {
	return uid != "" && (uid == cfg.ActivityUID || slices.Contains(cfg.ActivityUIDs, uid))
}

type activityWorker struct {
	run  sync.Mutex
	mu   sync.Mutex
	last map[string]obj
}
type drawKey struct{}
type drawRecord struct {
	UID     string `json:"uid"`
	Day     string `json:"day"`
	Request string `json:"request_id"`
	State   string `json:"state"`
	Prize   string `json:"prize"`
	Count   int    `json:"count,omitempty"`
	At      int64  `json:"at"`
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
	if err != nil || decode(b, &d) != nil || d.UID != uid || d.Day == "" || d.Request == "" || d.Count < 0 || d.Count > maxDailyDraws || (d.State != "pending" && d.State != "confirmed" && d.State != "reviewed") {
		return d, errors.New("无法读取抽奖记录，自动抽奖已暂停")
	}
	return d, nil
}

func (g *gateway) prizeHistory() ([]drawRecord, error) {
	data, err := os.ReadFile(filepath.Join(g.dir, "winter-prizes.json"))
	if os.IsNotExist(err) {
		return []drawRecord{}, nil
	}
	var prizes []drawRecord
	if err != nil || decode(data, &prizes) != nil || prizes == nil {
		return []drawRecord{}, errors.New("无法读取中奖历史")
	}
	return prizes[:min(len(prizes), maxPrizes)], nil
}

func (g *gateway) saveDrawOutcome(record drawRecord) error {
	if record.At == 0 {
		record.At = time.Now().Unix()
	}
	if err := atomicSave(g.drawPath(record.UID), record); err != nil {
		return err
	}
	prizes, err := g.prizeHistory()
	if err != nil {
		log.Printf("winter-prizes.json: %v", err)
		return nil
	}
	for index, prize := range prizes {
		if prize.UID == record.UID && prize.Request == record.Request {
			record.Prize = prize.Prize
			prizes = slices.Delete(prizes, index, index+1)
			break
		}
	}
	prizes = append([]drawRecord{record}, prizes[:min(len(prizes), maxPrizes-1)]...)
	if err := atomicSave(filepath.Join(g.dir, "winter-prizes.json"), prizes); err != nil {
		log.Printf("winter-prizes.json: %v", err)
	}
	return nil
}

func (g *gateway) activityView() obj {
	g.mu.Lock()
	cfg := g.cfg.Config
	ids := cfg.activityIDs()
	accounts := make([]obj, 0, len(ids))
	for _, uid := range ids {
		name := ""
		if account := g.accounts[uid]; account != nil {
			name = account.Name
		}
		accounts = append(accounts, obj{"uid": uid, "nickname": name, "draw": nil})
	}
	g.mu.Unlock()
	g.activity.mu.Lock()
	last := maps.Clone(g.activity.last)
	g.activity.mu.Unlock()
	prizes, err := g.prizeHistory()
	out := obj{"ok": true, "uid": "", "uids": ids, "accounts": accounts, "prizes": prizes, "auto_draw": cfg.AutoDraw, "auto_draw_all": cfg.ActivityAutoDrawAll, "page": activityPage}
	out["today"] = time.Now().In(beijing).Format(time.DateOnly)
	if err != nil {
		out["prizes_error"] = err.Error()
	}
	for index, uid := range ids {
		row := accounts[index]
		row["last"] = last[uid]
		if draw, err := g.lastDraw(uid); err != nil {
			row["draw_error"] = err.Error()
		} else if draw.Day != "" {
			row["draw"] = draw
		}
		if index == 0 {
			out["uid"], out["last"], out["draw"] = uid, row["last"], row["draw"]
			if row["draw_error"] != nil {
				out["draw_error"] = row["draw_error"]
			}
		}
	}
	return out
}
func (g *gateway) resolveDraw(m obj) (obj, error) {
	if !g.activity.run.TryLock() {
		return nil, errors.New("活动检查进行中")
	}
	defer g.activity.run.Unlock()
	uid, _ := m["uid"].(string)
	if !g.config().hasActivityUID(uid) || m["confirm"] != true {
		return nil, errors.New("请核对官方抽奖记录并确认")
	}
	d, e := g.lastDraw(uid)
	if e != nil || d.State != "pending" || d.Request != str(m["request_id"]) {
		return nil, errors.New("待核对记录已变更")
	}
	d.State = "reviewed"
	if g.saveDrawOutcome(d) != nil {
		return nil, errors.New("无法保存核对记录")
	}
	g.audit(obj{"event": "draw_reviewed", "account": uid, "request_id": d.Request})
	return g.activityView(), nil
}

func (g *gateway) activityLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	var next time.Time
	var prev []string
	ctx = context.WithValue(ctx, backgroundKey{}, true)
	for {
		c := g.config()
		ids := c.activityIDs()
		if c.Enabled && !c.Stop && len(ids) > 0 && (!slices.Equal(prev, ids) || !time.Now().Before(next)) && time.Now().In(beijing).Hour() >= 8 {
			for index, uid := range ids {
				if index > 0 {
					select {
					case <-ctx.Done():
						return
					case <-time.After(2 * time.Second):
					}
				}
				if ctx.Err() != nil || time.Now().In(beijing).Hour() < 8 {
					break
				}
				_, _ = g.checkActivity(ctx, uid)
			}
			prev, next = ids, time.Now().Add(30*time.Minute)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (g *gateway) checkActivities(ctx context.Context, input obj) (obj, error) {
	cfg := g.config()
	uid, single := input["uid"]
	values, multiple := input["uids"]
	all := input["all"] == true
	if single && (multiple || all) || multiple && all {
		return nil, errors.New("请选择一种活动核对方式")
	}
	if single {
		if _, err := g.checkActivity(ctx, str(uid)); err != nil {
			return nil, err
		}
		return g.activityView(), nil
	}
	var ids []string
	if all {
		ids = cfg.activityIDs()
	} else if multiple && decode(encode(values), &ids) == nil {
		ids = normalizeActivityIDs(ids)
	} else {
		return nil, errors.New("请指定 uid、uids 或 all:true")
	}
	if len(ids) == 0 {
		return nil, errors.New("请选择活动账号")
	}
	for _, id := range ids {
		if !cfg.hasActivityUID(id) {
			return nil, errors.New("请选择已授权的活动账号")
		}
	}
	results := make([]obj, 0, len(ids))
	ok := true
	for _, id := range ids {
		if ctx.Err() != nil {
			return nil, netProblem(ctx.Err())
		}
		_, err := g.checkActivity(ctx, id)
		row := obj{"uid": id, "ok": err == nil}
		if err != nil {
			ok = false
			row["error"] = err.Error()
			if issue, isProblem := err.(*problem); isProblem {
				row["error"] = issue.Code
				if issue.Code == "outbound_stopped" || issue.Status == 429 {
					return nil, issue
				}
			}
		}
		results = append(results, row)
	}
	view := g.activityView()
	view["ok"], view["results"] = ok, results
	return view, nil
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
	if ctx.Value(backgroundKey{}) == true && (!cfg.Enabled || a == nil || a.TasksOff || a.busy > 0 || a.active > 0 || a.Hold != "" || a.blocked(time.Now().Unix(), false) != nil) {
		g.mu.Unlock()
		return nil, localFailure(409, "paused", "后台任务暂停或账号正忙")
	}
	g.mu.Unlock()
	if cfg.Stop {
		return nil, localFailure(503, "outbound_stopped", "所有出站请求已停止")
	}
	if a == nil || !cfg.hasActivityUID(uid) {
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
		if worker.last == nil {
			worker.last = make(map[string]obj)
		}
		worker.last[uid] = status
		worker.mu.Unlock()
		if p != nil {
			return nil, p
		}
		return status, nil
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
	rt, p = g.routeFor(ctx, a)
	if p != nil {
		return finish(p)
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
	rt, p = g.routeFor(ctx, a)
	if p != nil {
		return finish(p)
	}
	limit := 1
	if cfg.ActivityAutoDrawAll {
		limit = maxDailyDraws
	}
	for left > 0 {
		previous, err := g.lastDraw(uid)
		if err != nil {
			return finish(localFailure(503, "draw_storage", err.Error()))
		}
		if previous.State == "pending" || previous.Day > day {
			break
		}
		count := 0
		if previous.Day == day {
			count = max(1, previous.Count)
			if previous.State == "reviewed" || count >= limit {
				break
			}
		}
		order := drawRecord{UID: uid, Day: day, State: "pending", Count: count + 1, At: time.Now().Unix()}
		if !order.allowed(g.config()) || ctx.Err() != nil {
			return finish(localFailure(409, "changed", "活动配置或日期已变化"))
		}
		result, issue := g.submitDraw(ctx, rt, previous, order, left)
		if issue != nil {
			return finish(issue)
		}
		left--
		status["draw_count"] = left
		if result["nut_balance"] != nil {
			status["nuts"] = number(result["nut_balance"])
		}
	}
	return finish(nil)
}

func (order drawRecord) allowed(cfg Config) bool {
	return order.State == "pending" && order.Count >= 1 && order.Count <= maxDailyDraws &&
		!cfg.Stop && cfg.AutoDraw && cfg.hasActivityUID(order.UID) && (order.Count == 1 || cfg.ActivityAutoDrawAll) &&
		time.Now().In(beijing).Format(time.DateOnly) == order.Day
}

func (g *gateway) submitDraw(ctx context.Context, rt route, previous, order drawRecord, left int) (obj, *problem) {
	// Persist before dispatch. Even a crash between the POST and its reply
	// requires reconciliation. A new request ID is never generated as a retry.
	id := nonce(16)
	id = fmt.Sprintf("%s-%s-4%s-8%s-%s", id[:8], id[8:12], id[13:16], id[17:20], id[20:])
	order.Request = id
	path := g.drawPath(order.UID)
	if atomicSave(path, order) != nil {
		return nil, localFailure(503, "draw_storage", "无法保存抽奖记录，已停止")
	}
	ctx = context.WithValue(ctx, drawKey{}, order)
	result, p := g.communityCall(ctx, rt, "/lottery/draw", obj{"request_id": id})
	var after int
	if p == nil && (result["draw_count"] == nil || decode(encode(result["draw_count"]), &after) != nil || after != left-1) {
		p = fail(502, "draw_uncertain", "抽奖结果未知，请核对官方记录")
	}
	if p != nil {
		if p.Local || p.unsent {
			// Never submitted. Restore the prior record if there was one.
			if previous.Day == "" {
				_ = os.Remove(path)
			} else {
				_ = atomicSave(path, previous)
			}
		} else {
			g.audit(obj{"event": "draw_uncertain", "account": order.UID, "request_id": id, "code": p.Code})
		}
		return nil, p
	}
	order.State = "confirmed"
	if prize, ok := result["prize_name"].(string); ok && len(prize) <= 128 {
		order.Prize = prize
	}
	if g.saveDrawOutcome(order) != nil {
		return nil, localFailure(503, "draw_storage", "结果保存失败，请核对官方记录")
	}
	g.audit(obj{"event": "draw_confirmed", "account": order.UID, "request_id": id})
	return result, nil
}

// Unlike ordinary control calls, never automatically resubmit a draw on a 401.
func (g *gateway) communityCall(ctx context.Context, rt route, path string, in obj) (out obj, issue *problem) {
	defer func() {
		if rt.owner != nil && issue != nil && !issue.Local && (issue.Status == 401 || issue.Status == 403 || issue.Status == 429 || issue.Status >= 500) {
			g.penalize(rt.owner, issue)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, seconds(g.config().Timeout))
	defer cancel()
	var body []byte
	if in != nil {
		body = encode(in)
	}
	h := http.Header{"Referer": {activityPage}, "Origin": {"https://community.xiaohuanxiong.com"}}
	readOnly := in == nil && (path == "/checkin/calendar" || path == "/me/assets")
	for attempt := 0; ; attempt++ {
		resp, p := g.send(ctx, rt, g.community+activityPath+path, "application/json", body, h)
		if p != nil {
			return nil, p
		}
		_, m, p := readJSON(resp, 2<<20)
		if p == nil {
			if m["biz_code"] != "success" || object(m["data"]) == nil {
				return nil, fail(502, "activity_response", "活动接口未确认成功，请在官方页面核对")
			}
			return object(m["data"]), nil
		}
		if !readOnly || attempt != 0 || p.Status != 401 || p.Handled || rt.owner == nil {
			return nil, p
		}
		if p = g.token(ctx, rt.owner, rt.access); p != nil {
			return nil, p
		}
		fresh, p := g.routeFor(ctx, rt.owner)
		if p != nil {
			return nil, p
		}
		rt = fresh
	}
}
