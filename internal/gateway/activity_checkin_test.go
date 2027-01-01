package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func restartForCheckin(t *testing.T, original *gateway) *gateway {
	t.Helper()
	next, err := newGateway(original.dir)
	if err != nil {
		t.Fatal(err)
	}
	next.password = "admin"
	return next
}

func TestCheckinHistoryRestartAndRetention(t *testing.T) {
	service := localAccounts(t)
	now := time.Now().In(beijing).Truncate(time.Second)
	service.recordAutoCheckin("one", now.AddDate(0, 0, -2), "claimed")
	service.recordAutoCheckin("one", now.AddDate(0, 0, -1), "manual_required")
	service.recordAutoCheckin("one", now, "manual_required")
	service.recordAutoCheckin("one", now, "pending")
	service = restartForCheckin(t, service)
	track := service.checkinTrack["one"]
	if track.tries != 2 || track.done || !track.last.Equal(now) || service.checkinDueLocked("one", now) {
		t.Fatalf("lost retry state: %+v", track)
	}
	service.mu.Lock()
	service.markCheckinDoneLocked("one", now)
	service.mu.Unlock()
	check(t, request(service, "/admin/settings", obj{"checkin_history_days": 2, "checkin_daily_time": "08:30"}), 200)
	for deadline := time.Now().Add(2 * time.Second); ; {
		service.checkinWriter.Lock()
		raw, err := os.ReadFile(filepath.Join(service.dir, "checkin-history.json"))
		service.checkinWriter.Unlock()
		var history checkinHistoryFile
		if err == nil && decode(raw, &history) == nil && len(history.Days) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("retention change not persisted", err)
		}
		time.Sleep(time.Millisecond)
	}
	service = restartForCheckin(t, service)
	if track = service.checkinTrack["one"]; !track.done || track.tries != 2 || service.checkinDueLocked("one", now) {
		t.Fatalf("lost completion: %+v", track)
	}
	view := decoded(t, request(service, "/admin/checkin/history", nil))
	days, accounts := list(view["days"]), list(view["accounts"])
	if view["today"] != now.Format(time.DateOnly) || view["daily_time"] != "08:30" || len(days) != 2 || len(accounts) != 1 {
		t.Fatal(view)
	}
	row := object(accounts[0])
	if row["uid"] != "one" || row["status"] != "claimed" || number(row["attempts"]) != 2 || int64(number(row["updated_at"])) != now.Unix() {
		t.Fatal(row)
	}
	if object(days[0])["date"] != view["today"] || object(days[1])["date"] != now.AddDate(0, 0, -1).Format(time.DateOnly) || len(list(object(days[0])["accounts"])) != 1 {
		t.Fatal(days)
	}
	path := filepath.Join(service.dir, "checkin-history.json")
	info, err := os.Stat(path)
	if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Fatal(info, err)
	}
	if err := os.WriteFile(path, []byte("{broken"), 0600); err != nil {
		t.Fatal(err)
	}
	service = restartForCheckin(t, service)
	view = decoded(t, request(service, "/admin/checkin/history", nil))
	if len(service.checkinTrack) != 0 || len(list(view["days"])) != 0 || len(list(view["accounts"])) != 1 {
		t.Fatal(view)
	}
}

func TestManualCheckinHistory(t *testing.T) {
	service := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case bearer(r) == "other":
			http.Error(w, "upstream unavailable", 503)
		case strings.HasSuffix(r.URL.Path, "/bills"):
			fmt.Fprintf(w, `{"data":{"items":[{"biz_type":"daily_grant","points":37,"created_at":%q}]}}`, time.Now().In(beijing).Format(time.DateOnly))
		case strings.HasSuffix(r.URL.Path, "/balance"):
			fmt.Fprint(w, `{"data":{"available_points":102}}`)
		default:
			t.Error(r.URL.Path)
		}
	})
	if _, err := service.importOne(obj{"uid": "two", "access_token": "other"}); err != nil {
		t.Fatal(err)
	}
	check(t, request(service, "/admin/accounts/checkin", obj{"uids": []string{"one", "two"}}), 200)
	service = restartForCheckin(t, service)
	view := decoded(t, request(service, "/admin/checkin/history", nil))
	rows := list(view["accounts"])
	if len(rows) != 2 || !service.checkinTrack["one"].done || number(object(rows[0])["points"]) != 37 || number(object(rows[0])["attempts"]) != 1 {
		t.Fatal(view)
	}
	if object(rows[1])["status"] != "failed" || str(object(rows[1])["error"]) == "" || service.checkinTrack["two"].tries != 0 {
		t.Fatal(view)
	}
}

func TestCheckinScheduleValidation(t *testing.T) {
	service := localAccounts(t)
	for _, value := range []string{"25:99", "24:00", "08:60", "8:30", "08:30:00", " 08:30"} {
		check(t, request(service, "/admin/settings", obj{"checkin_daily_time": value}), 400)
	}
	for _, days := range []int{-1, 91} {
		check(t, request(service, "/admin/settings", obj{"checkin_history_days": days}), 400)
	}
	for _, value := range []string{"00:00", "23:59", "", "08:30"} {
		check(t, request(service, "/admin/settings", obj{"checkin_daily_time": value, "checkin_history_days": 0}), 200)
	}
}

func TestCheckinBeijingWindow(t *testing.T) {
	for _, test := range []struct {
		value string
		utc   time.Time
	}{
		{"", time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)},
		{"08:30", time.Date(2026, 12, 31, 0, 30, 0, 0, time.UTC)},
		{"03:05", time.Date(2026, 12, 30, 19, 5, 0, 0, time.UTC)},
		{"23:59", time.Date(2026, 12, 31, 15, 59, 0, 0, time.UTC)},
	} {
		cfg := Config{CheckinDailyTime: test.value}
		if cfg.checkinWindowOpen(test.utc.Add(-time.Second)) || !cfg.checkinWindowOpen(test.utc) || cfg.checkinWindowOpen(time.Date(2026, 12, 31, 16, 0, 0, 0, time.UTC)) {
			t.Fatalf("wrong Beijing boundary for %q", test.value)
		}
	}
	if !(Config{CheckinDailyTime: "00:00"}).checkinWindowOpen(time.Date(2026, 12, 31, 16, 0, 0, 0, time.UTC)) {
		t.Fatal("midnight should be allowed")
	}
	cfg := Config{CheckinDailyTime: "08:30"}
	late := time.Date(2026, 12, 31, 23, 59, 45, 0, beijing)
	morning := time.Date(2027, 1, 1, 8, 30, 0, 0, beijing)
	if !cfg.nextCheckinScan(late, late, 60).Equal(morning) || !cfg.nextCheckinScan(morning, late, 86400).Equal(morning) || !cfg.nextCheckinScan(morning, morning, 60).Equal(morning.Add(time.Minute)) {
		t.Fatal("scan interval must respect Beijing day rollover")
	}
}

func TestActivityMultipleAccounts(t *testing.T) {
	var primary, secondary atomic.Int32
	service := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != activityPath+"/checkin/calendar" {
			t.Error(r.Method, r.URL.Path)
		}
		switch bearer(r) {
		case "up-token":
			primary.Add(1)
		case "other":
			secondary.Add(1)
		default:
			t.Error("unexpected token")
		}
		fmt.Fprint(w, `{"biz_code":"success","data":{"cycles":[]}}`)
	})
	if _, err := service.importOne(obj{"uid": "two", "access_token": "other", "nickname": "second"}); err != nil {
		t.Fatal(err)
	}
	check(t, request(service, "/admin/settings", obj{"activity_uid": "one", "activity_auto_draw": true}), 200)
	check(t, request(service, "/admin/settings", obj{"activity_uids": []string{" two ", "one", "two"}}), 200)
	check(t, request(service, "/admin/settings", obj{"activity_uids": []string{"missing"}}), 400)
	check(t, request(service, "/admin/accounts/delete", obj{"uid": "two"}), 400)
	check(t, request(service, "/admin/activity/check", obj{"uids": []string{"one", "missing"}}), 400)
	view := decoded(t, request(service, "/admin/activity/check", obj{"all": true}))
	rows := list(view["accounts"])
	if view["uid"] != "one" || string(encode(view["uids"])) != `["one","two"]` || view["auto_draw"] != false || view["auto_draw_all"] != false || len(rows) != 2 {
		t.Fatal(view)
	}
	if object(view["last"])["uid"] != "one" || object(object(rows[1])["last"])["uid"] != "two" || object(rows[1])["nickname"] != "second" {
		t.Fatal(view)
	}
	check(t, request(service, "/admin/activity/check", obj{"uids": []string{"two", "two"}}), 200)
	if primary.Load() != 1 || secondary.Load() != 2 {
		t.Fatal(primary.Load(), secondary.Load())
	}
	service.accounts["two"].Hold = "review"
	_, _ = service.checkActivity(context.WithValue(context.Background(), backgroundKey{}, true), "two")
	if secondary.Load() != 2 {
		t.Fatal("held account checked")
	}
	check(t, request(service, "/admin/settings", obj{"activity_uids": nil}), 200)
	check(t, request(service, "/admin/activity/check", obj{"uid": "two"}), 400)
}

func TestActivityDrainAndJournal(t *testing.T) {
	for _, scenario := range []string{"drain", "uncertain", "cap", "older_pending"} {
		t.Run(scenario, func(t *testing.T) {
			var posts atomic.Int32
			var service *gateway
			initial := 3
			if scenario == "cap" {
				initial = 14
			}
			service = setup(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case activityPath + "/checkin/calendar":
					fmt.Fprintf(w, `{"biz_code":"success","data":{"cycles":[{"days":[{"date":%q,"status":"checked"}]}]}}`, time.Now().In(beijing).Format(time.DateOnly))
				case activityPath + "/me/assets":
					fmt.Fprintf(w, `{"biz_code":"success","data":{"draw_count":%d}}`, initial-int(posts.Load()))
				case activityPath + "/lottery/draw":
					var order obj
					record, err := service.lastDraw("one")
					if err != nil || r.Method != "POST" || json.NewDecoder(r.Body).Decode(&order) != nil || record.State != "pending" || record.Request != order["request_id"] {
						t.Error("POST without matching durable pending record", record, err)
					}
					count := int(posts.Add(1))
					if scenario == "uncertain" && count == 2 {
						fmt.Fprint(w, `{"biz_code":"success","data":{"draw_count":11}}`)
						return
					}
					fmt.Fprintf(w, `{"biz_code":"success","data":{"prize_name":"gift%d","draw_count":%d,"redeem_code":"secret"}}`, count, initial-count)
				default:
					t.Error(r.URL.Path)
				}
			})
			check(t, request(service, "/admin/settings", obj{"activity_uids": []string{"one"}, "activity_auto_draw": true, "activity_auto_draw_all": true}), 200)
			if scenario == "older_pending" {
				if err := atomicSave(service.drawPath("one"), drawRecord{UID: "one", Day: "2025-01-01", Request: "old", State: "pending"}); err != nil {
					t.Fatal(err)
				}
				check(t, request(service, "/admin/activity/check", obj{"uid": "one"}), 200)
				if posts.Load() != 0 {
					t.Fatal("unresolved previous day order replayed")
				}
				return
			}
			wantStatus, wantCount := 200, min(10, initial)
			if scenario == "uncertain" {
				wantStatus, wantCount = 502, 2
			}
			check(t, request(service, "/admin/activity/check", obj{"uid": "one"}), wantStatus)
			next := restartForCheckin(t, service)
			view := decoded(t, request(next, "/admin/activity/check", obj{"uid": "one"}))
			if int(posts.Load()) != wantCount || strings.Contains(string(encode(view)), "secret") {
				t.Fatal(posts.Load(), view)
			}
			prizes := list(view["prizes"])
			if len(prizes) == 0 || object(prizes[len(prizes)-1])["prize"] != "gift1" || number(object(prizes[0])["at"]) == 0 {
				t.Fatal(prizes)
			}
			if scenario != "uncertain" {
				if len(prizes) != wantCount || object(view["draw"])["state"] != "confirmed" {
					t.Fatal(view)
				}
				return
			}
			draw := object(view["draw"])
			if draw["state"] != "pending" {
				t.Fatal(draw)
			}
			check(t, request(next, "/admin/activity/resolve", obj{"uid": "one", "request_id": draw["request_id"], "confirm": true}), 200)
			check(t, request(next, "/admin/activity/check", obj{"all": true}), 200)
			if posts.Load() != 2 {
				t.Fatal("reviewed draw replayed")
			}
		})
	}
}

func TestActivityPendingIsAccountScoped(t *testing.T) {
	var posts atomic.Int32
	service := setup(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case activityPath + "/checkin/calendar":
			fmt.Fprintf(w, `{"biz_code":"success","data":{"cycles":[{"days":[{"date":%q,"status":"checked_makeup"}]}]}}`, time.Now().In(beijing).Format(time.DateOnly))
		case activityPath + "/me/assets":
			fmt.Fprint(w, `{"biz_code":"success","data":{"draw_count":2}}`)
		case activityPath + "/lottery/draw":
			if bearer(r) != "up-token" {
				t.Error("secondary account has an unresolved order")
			}
			fmt.Fprintf(w, `{"biz_code":"success","data":{"prize_name":"nuts","draw_count":%d}}`, 2-posts.Add(1))
		default:
			t.Error(r.URL.Path)
		}
	})
	if _, err := service.importOne(obj{"uid": "two", "access_token": "other"}); err != nil {
		t.Fatal(err)
	}
	check(t, request(service, "/admin/settings", obj{"activity_uid": "one", "activity_uids": []string{"two"}, "activity_auto_draw": true, "activity_auto_draw_all": true}), 200)
	pending := drawRecord{UID: "two", Day: time.Now().In(beijing).Format(time.DateOnly), State: "pending", Request: "uncertain"}
	if err := atomicSave(service.drawPath("two"), pending); err != nil {
		t.Fatal(err)
	}
	prizes := make([]drawRecord, 200)
	for index := range prizes {
		prizes[index] = drawRecord{UID: "one", Day: "2025-12-31", Request: fmt.Sprint(index), State: "confirmed"}
	}
	if err := atomicSave(filepath.Join(service.dir, "winter-prizes.json"), prizes); err != nil {
		t.Fatal(err)
	}
	view := decoded(t, request(service, "/admin/activity/check", obj{"all": true}))
	if posts.Load() != 2 || len(list(view["accounts"])) != 2 || object(view["draw"])["state"] != "confirmed" || object(object(list(view["accounts"])[1])["draw"])["state"] != "pending" {
		t.Fatal("incorrect account draw states", view["accounts"])
	}
	check(t, request(service, "/admin/activity/resolve", obj{"uid": "two", "request_id": "stale", "confirm": true}), 400)
	check(t, request(service, "/admin/activity/resolve", obj{"uid": "two", "request_id": pending.Request, "confirm": true}), 200)
	service = restartForCheckin(t, service)
	view = decoded(t, request(service, "/admin/activity", nil))
	history := list(view["prizes"])
	if len(history) != 200 || object(history[0])["state"] != "reviewed" || object(history[0])["uid"] != "two" || object(history[199])["request_id"] != "196" {
		t.Fatal("unexpected prize retention or ordering")
	}
}

func TestCheckinAutomaticFailurePersists(t *testing.T) {
	service := setup(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unavailable", 503)
	})
	ctx := context.WithValue(context.Background(), backgroundKey{}, true)
	if _, issue := service.checkin(ctx, service.accounts["one"]); issue == nil {
		t.Fatal("expected upstream error")
	}
	service = restartForCheckin(t, service)
	track := service.checkinTrack["one"]
	if track.tries != 1 || track.done || track.status != "failed" || track.err == "" || service.checkinDueLocked("one", track.last) {
		t.Fatalf("unexpected automatic failure: %+v", track)
	}
}

func TestCheckinConcurrentHistorySnapshots(t *testing.T) {
	service := localAccounts(t)
	check(t, request(service, "/admin/settings", obj{"checkin_history_days": 0}), 200)
	now := time.Now().In(beijing)
	service.recordAutoCheckin("one", now.AddDate(0, 0, -14), "claimed")
	service.recordAutoCheckin("one", now.AddDate(0, 0, -13), "claimed")
	service.recordAutoCheckin("one", now, "pending")
	before := service.checkinHistory()
	var group sync.WaitGroup
	for index := range 8 {
		group.Add(1)
		go func() {
			defer group.Done()
			service.recordAutoCheckin(fmt.Sprint(index), now, "claimed")
			service.recordAutoCheckin("one", now, "manual_required")
			_ = encode(service.checkinHistory())
		}()
	}
	group.Wait()
	if before["days"].([]checkinDaySummary)[0].Accounts[0].Status != "pending" {
		t.Fatal("subsequent updates mutated a published history snapshot")
	}
	service = restartForCheckin(t, service)
	if len(service.checkinDays) != 2 || len(service.checkinDays[0].Accounts) != 9 || service.checkinTrack["one"].tries != 9 {
		t.Fatal("lost concurrent updates or retention boundary", service.checkinDays)
	}
}
