package gateway

import (
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

type persistedCheckinRecord struct {
	Day    string  `json:"day"`
	Tries  int     `json:"tries"`
	LastAt int64   `json:"last_at"`
	Done   bool    `json:"done"`
	Status string  `json:"status"`
	Points float64 `json:"points"`
	Error  string  `json:"error"`
}

type checkinAccountSummary struct {
	UID       string  `json:"uid"`
	Nickname  string  `json:"nickname"`
	Status    string  `json:"status"`
	Points    float64 `json:"points"`
	Attempts  int     `json:"attempts"`
	UpdatedAt int64   `json:"updated_at"`
	Error     string  `json:"error"`
}

type checkinDaySummary struct {
	Date     string                  `json:"date"`
	Accounts []checkinAccountSummary `json:"accounts"`
}

type checkinHistoryFile struct {
	Track map[string]persistedCheckinRecord `json:"track"`
	Days  []checkinDaySummary               `json:"days"`
}

func (cfg Config) historyDays() int {
	if cfg.CheckinHistoryDays == 0 {
		return 14
	}
	return cfg.CheckinHistoryDays
}

func (g *gateway) trimCheckinHistoryLocked(now time.Time) {
	cutoff := now.In(beijing).AddDate(0, 0, 1-g.cfg.Config.historyDays()).Format(time.DateOnly)
	g.checkinDays = slices.DeleteFunc(g.checkinDays, func(day checkinDaySummary) bool { return day.Date < cutoff })
	for uid, track := range g.checkinTrack {
		if track.day < cutoff {
			delete(g.checkinTrack, uid)
		}
	}
}

func (g *gateway) loadCheckinHistory() {
	g.checkinTrack = make(map[string]checkinRecord)
	data, err := os.ReadFile(filepath.Join(g.dir, "checkin-history.json"))
	if os.IsNotExist(err) {
		return
	}
	var history checkinHistoryFile
	if err == nil {
		err = decode(data, &history)
	}
	if err != nil {
		log.Printf("checkin-history.json: 无法载入签到记录，使用空历史: %v", err)
		return
	}
	if history.Track == nil || history.Days == nil {
		log.Print("checkin-history.json: 签到记录格式无效，使用空历史")
		return
	}
	for uid, record := range history.Track {
		track := checkinRecord{day: record.Day, tries: record.Tries, done: record.Done, status: record.Status, points: record.Points, err: record.Error}
		if record.LastAt > 0 {
			track.last = time.Unix(record.LastAt, 0)
		}
		g.checkinTrack[uid] = track
	}
	g.checkinDays = history.Days
	g.trimCheckinHistoryLocked(time.Now())
}

func (g *gateway) checkinSnapshotLocked(now time.Time) checkinHistoryFile {
	g.trimCheckinHistoryLocked(now)
	history := checkinHistoryFile{Track: make(map[string]persistedCheckinRecord, len(g.checkinTrack)), Days: append([]checkinDaySummary{}, g.checkinDays...)}
	for uid, track := range g.checkinTrack {
		record := persistedCheckinRecord{Day: track.day, Tries: track.tries, Done: track.done, Status: track.status, Points: track.points, Error: track.err}
		if !track.last.IsZero() {
			record.LastAt = track.last.Unix()
		}
		history.Track[uid] = record
	}
	return history
}

func (g *gateway) writeCheckinHistory(history checkinHistoryFile) {
	if g.dir == "" {
		return
	}
	if err := atomicSave(filepath.Join(g.dir, "checkin-history.json"), history); err != nil {
		log.Printf("checkin-history.json: 无法保存签到记录: %v", err)
	}
}

func (g *gateway) saveCheckinHistoryLocked(now time.Time) {
	g.trimCheckinHistoryLocked(now)
	if g.dir != "" {
		go g.saveCheckinHistory(now)
	}
}

func (g *gateway) saveCheckinHistory(now time.Time) {
	g.checkinWriter.Lock()
	defer g.checkinWriter.Unlock()
	g.mu.Lock()
	history := g.checkinSnapshotLocked(now)
	g.mu.Unlock()
	g.writeCheckinHistory(history)
}

func (g *gateway) recordCheckin(at time.Time, row checkinAccountSummary, automatic bool) {
	g.mu.Lock()
	g.recordCheckinLocked(at, row, automatic)
	g.mu.Unlock()
	g.saveCheckinHistory(at)
}

func (g *gateway) recordAutoCheckin(uid string, at time.Time, status string) {
	g.recordCheckin(at, checkinAccountSummary{UID: uid, Status: status, Attempts: 1}, true)
}

func (g *gateway) markCheckinDoneLocked(uid string, at time.Time) {
	g.recordCheckinLocked(at, checkinAccountSummary{UID: uid, Status: "claimed"}, false)
	if g.dir != "" {
		g.mu.Unlock()
		defer g.mu.Lock()
		g.saveCheckinHistory(at)
	}
}

func (g *gateway) recordCheckinLocked(at time.Time, row checkinAccountSummary, automatic bool) {
	if g.checkinTrack == nil {
		g.checkinTrack = make(map[string]checkinRecord)
	}
	day := at.In(beijing).Format(time.DateOnly)
	track := g.checkinTrack[row.UID]
	if track.day != day {
		track = checkinRecord{day: day}
	}
	if automatic {
		track.tries++
		track.last = at
	}
	if row.Status == "" {
		row.Status = "failed"
	}
	if track.done && row.Status != "claimed" {
		row.Status, row.Points = "claimed", track.points
	}
	if row.Status == "claimed" {
		row.Error = ""
		track.done = true
		if track.last.IsZero() {
			track.last = at
		}
		if row.Points == 0 {
			row.Points = track.points
		}
	}
	track.status, track.points, track.err = row.Status, row.Points, row.Error
	g.checkinTrack[row.UID] = track
	if account := g.accounts[row.UID]; account != nil {
		row.Nickname = account.Name
	}
	row.UpdatedAt = at.Unix()
	index, found := slices.BinarySearchFunc(g.checkinDays, day, func(summary checkinDaySummary, date string) int {
		return strings.Compare(date, summary.Date)
	})
	if !found {
		g.checkinDays = slices.Insert(g.checkinDays, index, checkinDaySummary{Date: day})
	}
	summary := &g.checkinDays[index]
	summary.Accounts = slices.Clone(summary.Accounts)
	position := slices.IndexFunc(summary.Accounts, func(entry checkinAccountSummary) bool { return entry.UID == row.UID })
	if position < 0 {
		summary.Accounts = append(summary.Accounts, row)
	} else {
		row.Attempts += summary.Accounts[position].Attempts
		summary.Accounts[position] = row
	}
}

func (g *gateway) checkinHistory() obj {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now().In(beijing)
	today := now.Format(time.DateOnly)
	g.trimCheckinHistoryLocked(now)
	days := append([]checkinDaySummary{}, g.checkinDays...)
	byUID := make(map[string]checkinAccountSummary)
	for _, day := range days {
		if day.Date == today {
			for _, row := range day.Accounts {
				byUID[row.UID] = row
			}
		}
	}
	accounts := make([]checkinAccountSummary, 0, len(g.accounts))
	for uid, account := range g.accounts {
		row, found := byUID[uid]
		if !found {
			row = checkinAccountSummary{UID: uid, Status: "pending"}
		}
		row.Nickname = account.Name
		accounts = append(accounts, row)
	}
	slices.SortFunc(accounts, func(left, right checkinAccountSummary) int { return strings.Compare(left.UID, right.UID) })
	return obj{"ok": true, "today": today, "daily_time": g.cfg.Config.CheckinDailyTime, "days": days, "accounts": accounts}
}
