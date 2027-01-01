package gateway

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
)

// Only the on-disk representation has access to opaque extensions. The
// ordinary Account serialization is also used by exports and the admin API.
type accountDisk struct {
	Account
	RefreshPending string `json:"refresh_uncertain_digest,omitempty"`
	RefreshAt      int64  `json:"refresh_uncertain_at,omitempty"`
	Rejected       string `json:"refresh_rejected_access_digest,omitempty"`
}

func jsonFields(t reflect.Type) map[string]bool {
	fields := map[string]bool{}
	for _, f := range reflect.VisibleFields(t) {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name != "" && name != "-" {
			fields[name] = true
		}
	}
	return fields
}

var accountKeys = jsonFields(reflect.TypeOf(accountDisk{}))

func decodeAccountFile(b []byte, d *Account) error {
	var disk accountDisk
	if err := decode(b, &disk); err != nil {
		return err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	for k := range raw {
		if accountKeys[strings.ToLower(k)] {
			delete(raw, k)
		}
	}
	*d = disk.Account
	if len(raw) > 0 {
		d.extra = raw
	}
	if d.Refresh != "" && disk.RefreshPending == digest(d.Refresh) {
		d.pending = disk.RefreshPending
		d.pendingAt = disk.RefreshAt
		if disk.Rejected == digest(d.Access) {
			d.rejected = disk.Rejected
		}
	}
	return nil
}

func saveAccountFile(path string, d Account) error {
	disk := accountDisk{Account: d, RefreshPending: d.pending, RefreshAt: d.pendingAt, Rejected: d.rejected}
	if len(d.extra) == 0 {
		return atomicSave(path, disk)
	}
	var fields map[string]json.RawMessage
	if e := json.Unmarshal(encode(disk), &fields); e != nil {
		return e
	}
	for k, v := range d.extra {
		if !accountKeys[strings.ToLower(k)] {
			fields[k] = v
		}
	}
	return atomicSave(path, fields)
}

var configKeys = jsonFields(reflect.TypeOf(Config{}))
var modelLimitKeys = jsonFields(reflect.TypeOf(ModelLimit{}))
var proxyKeys = jsonFields(reflect.TypeOf(Slot{}))
var settingsKeys = jsonFields(reflect.TypeOf(Settings{}))
var feihuKeys = jsonFields(reflect.TypeOf(feihuConfig{}))

func checkKeys(m obj, keys map[string]bool, prefix string) error {
	for k := range m {
		if !keys[k] {
			return fmt.Errorf("unknown setting %q", prefix+k)
		}
	}
	return nil
}

func checkSettingsKeys(m obj) error {
	if err := checkKeys(m, settingsKeys, ""); err != nil {
		return err
	}
	if v, ok := m["raccoon"]; ok {
		if object(v) == nil {
			return fmt.Errorf("raccoon must be an object")
		}
		for k, val := range object(v) {
			if val == nil && k != "chat_extra_fields" && k != "model_aliases" && k != "disabled_models" && k != "model_limits" && k != "activity_uids" {
				return fmt.Errorf("raccoon.%s must not be null", k)
			}
		}
		for id, limit := range object(object(v)["model_limits"]) {
			if object(limit) == nil {
				return fmt.Errorf("model_limits.%s must be an object", id)
			}
			if err := checkKeys(object(limit), modelLimitKeys, "model_limits."+id+"."); err != nil {
				return err
			}
			for key, value := range object(limit) {
				if value == nil {
					return fmt.Errorf("model_limits.%s.%s must not be null", id, key)
				}
			}
		}
		if err := checkKeys(object(v), configKeys, "raccoon."); err != nil {
			return err
		}
	}
	if v, ok := m["proxy_slots"]; ok {
		var slots []obj
		if decode(encode(v), &slots) != nil || slots == nil {
			return fmt.Errorf("proxy_slots must be an array")
		}
		for i, slot := range slots {
			for k, val := range slot {
				if val == nil {
					return fmt.Errorf("proxy_slots[%d].%s must not be null", i, k)
				}
			}
			if err := checkKeys(slot, proxyKeys, fmt.Sprintf("proxy_slots[%d].", i)); err != nil {
				return err
			}
		}
	}
	return nil
}
