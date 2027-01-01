package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const jetFormat = "dsh-codearts-auth/backup"
const goFormat = "raccoon2api-go/accounts"

var raccoonRef = regexp.MustCompile(`^RACCOON_ACCOUNT_[A-Za-z0-9_]+$`)

// Export the account configuration and current credentials, never proxy passwords,
// usage history, balance snapshots or transient health counters.
func portable(d Account) obj {
	var m obj
	_ = decode(encode(d), &m)
	for _, k := range []string{"balance", "credit_at", "checkin_status", "login_bonus_status", "cooldown_until", "reason", "failures", "hold", "held_at", "rate_until"} {
		delete(m, k)
	}
	m["refresh_token"] = d.Refresh
	return m
}
func makeBackup(accounts []Account, kind string) (any, error) {
	rows := []obj{}
	refs := obj{}
	ids := map[string]bool{}
	now := time.Now()
	for _, d := range accounts {
		switch kind {
		case "go", "":
			rows = append(rows, portable(d))
		case "codearts":
			suffix := digest(d.UID)[:16]
			ref, id := d.JetRef, d.JetID
			if ref == "" {
				ref = "RACCOON_ACCOUNT_" + strings.ToUpper(suffix)
			}
			if id == "" {
				id = "raccoon-" + suffix
			}
			if ids[id] || refs[ref] != nil {
				return nil, errors.New("duplicate codearts2api identity")
			}
			ids[id] = true
			cred := obj{"user_id": d.UID, "access_token": d.Access, "refresh_token": d.Refresh, "nickname": d.Name}
			if d.Office != "" {
				cred["office_identity"] = d.Office
			}
			if d.Phone != "" {
				cred["phone"] = d.Phone
			}
			entry := obj{"id": id, "provider": "raccoon", "credentialRef": ref, "nickname": d.Name, "enabled": !d.Disabled, "refreshable": d.Refresh != "", "createdAt": d.Created}
			if d.Exp > 0 {
				entry["expiresAt"] = d.Exp * 1000
				cred["expires_at"] = strconv.FormatInt(d.Exp*1000, 10)
			}
			refs[ref] = string(encode(cred))
			rows = append(rows, entry)
		default:
			return nil, errors.New("format must be go or codearts")
		}
	}
	if kind == "codearts" {
		return obj{"format": jetFormat, "version": 1, "exportedAt": now.UTC().Format(time.RFC3339Nano), "accounts": rows, "credentials": refs, "disabledModels": obj{}}, nil
	}
	if len(rows) == 1 {
		return rows[0], nil
	}
	return obj{"format": goFormat, "version": 1, "exportedAt": now.UTC().Format(time.RFC3339Nano), "accounts": rows}, nil
}

func (g *gateway) exportAccounts(w http.ResponseWriter, r *http.Request) {
	m, p := readObj(w, r, 1<<20)
	if p != nil {
		writeProblem(w, p, false)
		return
	}
	// Never turn an empty selection into an all-account export.
	all := m["all"] == true
	if all && (m["uid"] != nil || m["uids"] != nil) || m["uid"] != nil && m["uids"] != nil {
		writeProblem(w, fail(400, "scope", "choose uid, uids or all"), false)
		return
	}
	selected, err := g.selected(m, all)
	if err != nil || len(selected) == 0 {
		writeProblem(w, fail(400, "scope", "select at least one existing account"), false)
		return
	}
	g.mu.Lock()
	snapshot := make([]Account, 0, len(selected))
	for _, a := range selected {
		if g.accounts[a.UID] == a {
			snapshot = append(snapshot, a.Account)
		}
	}
	g.mu.Unlock()
	if len(snapshot) != len(selected) {
		writeProblem(w, fail(409, "changed", "account list changed"), false)
		return
	}
	data, e := makeBackup(snapshot, str(m["format"]))
	if e != nil {
		writeProblem(w, fail(400, "export", e.Error()), false)
		return
	}
	b, e := json.MarshalIndent(data, "", "  ")
	if e != nil || len(b) > 32<<20 {
		writeProblem(w, fail(413, "size", "export fewer accounts at a time"), false)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="raccoon-accounts-`+time.Now().UTC().Format("20060102-150405")+`.json"`)
	w.Header().Set("Cache-Control", "private, no-store")
	_, _ = w.Write(b)
}

// Resolve only the selected provider's references. The Jet Hub v1 format
// encodes each credential as a JSON string, independently of the account list.
func jetAccounts(m obj) ([]obj, int, error) {
	refs := object(m["credentials"])
	if refs == nil || list(m["accounts"]) == nil {
		return nil, 0, errors.New("invalid codearts2api backup")
	}
	var out []obj
	skipped := 0
	used := map[string]bool{}
	for i, v := range list(m["accounts"]) {
		a := object(v)
		if a["provider"] != "raccoon" {
			skipped++
			continue
		}
		ref, id := str(a["credentialRef"]), str(a["id"])
		if !raccoonRef.MatchString(ref) || !validID.MatchString(id) || used[ref] || used[id] {
			return nil, 0, fmt.Errorf("entry %d: invalid or duplicate raccoon reference", i+1)
		}
		used[ref], used[id] = true, true
		cred := object(refs[ref])
		if s, ok := refs[ref].(string); ok {
			if decode([]byte(s), &cred) != nil {
				cred = nil
			}
		}
		if cred == nil || str(cred["access_token"]) == "" {
			return nil, 0, fmt.Errorf("entry %d: missing or invalid credential", i+1)
		}
		d := obj{"jet_id": id, "jet_ref": ref, "uid": first(cred, "user_id", "uid"), "nickname": first(a, "nickname"), "disabled": a["enabled"] == false, "created_at": a["createdAt"]}
		if d["nickname"] == "" {
			d["nickname"] = str(cred["nickname"])
		}
		for _, k := range []string{"access_token", "refresh_token", "expires_at", "office_identity", "phone"} {
			if cred[k] != nil {
				d[k] = cred[k]
			}
		}
		if d["expires_at"] == nil {
			d["expires_at"] = a["expiresAt"]
		}
		if d["uid"] == "" {
			d["uid"] = first(jwt(str(cred["access_token"])), "user_id", "uid", "sub")
			if d["uid"] == "" {
				d["uid"] = id
			}
		}
		for model, disabled := range object(object(m["disabledModels"])["raccoon"]) {
			if disabled == true {
				d["disabled_models"] = append(list(d["disabled_models"]), model)
			}
		}
		out = append(out, d)
	}
	if len(out) == 0 {
		return nil, skipped, errors.New("no Raccoon accounts in backup")
	}
	return out, skipped, nil
}

func parseImport(m obj) ([]obj, int, error) {
	for _, k := range []string{"input", "text", "raw", "credentials"} {
		if raw, ok := m[k].(string); ok {
			s := strings.TrimSpace(raw)
			if strings.HasPrefix(s, "[") || strings.HasPrefix(s, "{") {
				var v any
				if decode([]byte(s), &v) != nil {
					return nil, 0, errors.New("invalid credential JSON")
				}
				if a := object(v); a != nil {
					m = a
				} else {
					m = obj{"accounts": v}
				}
			} else {
				m = obj{"access_token": s}
			}
			break
		}
	}
	if format := str(m["format"]); format != "" {
		if str(m["version"]) != "1" {
			return nil, 0, errors.New("unsupported backup version")
		}
		switch format {
		case jetFormat:
			return jetAccounts(m)
		case goFormat:
		default:
			return nil, 0, errors.New("unsupported backup format")
		}
	}
	inputs := list(m["accounts"])
	if inputs == nil {
		inputs = list(m["credentials"])
	}
	if inputs == nil {
		if a := object(m["credentials"]); a != nil {
			m = a
		}
		inputs = []any{m}
	}
	if len(inputs) == 0 {
		return nil, 0, errors.New("empty import")
	}
	var out []obj
	for i, v := range inputs {
		a := object(v)
		if raw, ok := v.(string); ok {
			if strings.HasPrefix(strings.TrimSpace(raw), "{") {
				if decode([]byte(raw), &a) != nil {
					return nil, 0, errors.New("invalid credential JSON")
				}
			} else {
				a = obj{"access_token": raw}
			}
		}
		if a == nil {
			return nil, 0, fmt.Errorf("entry %d: invalid account", i+1)
		}
		for _, k := range []string{"auth", "data", "credential"} {
			if nested := object(a[k]); nested != nil {
				maps.Copy(a, nested)
			}
		}
		if provider := str(a["provider"]); provider != "" && provider != "raccoon" {
			return nil, 0, fmt.Errorf("entry %d: wrong provider", i+1)
		}
		out = append(out, a)
	}
	return out, 0, nil
}
func accountIdentity(m obj) (string, string, error) {
	var token string
	for _, k := range []string{"access_token", "token", "accessToken"} {
		if s, ok := m[k].(string); ok {
			token = strings.TrimSpace(strings.TrimPrefix(s, "Bearer "))
			if token != "" {
				break
			}
		}
	}
	if token == "" || strings.ContainsAny(token, " \t\n\r") {
		return "", "", errors.New("missing or invalid access_token")
	}
	id := first(m, "uid", "user_id", "userId")
	if id == "" {
		id = first(jwt(token), "user_id", "uid", "userId", "sub")
	}
	if id == "" {
		id = "pu-" + digest(token)[:16]
	}
	if !consistentIdentity(id, m, token) {
		return "", "", errors.New("account identity mismatch")
	}
	if !validID.MatchString(id) {
		return "", "", errors.New("invalid uid")
	}
	return id, token, nil
}

func parseExpiry(v any) (int64, error) {
	if v == nil || v == "" {
		return 0, nil
	}
	s := str(v)
	if n, e := strconv.ParseInt(s, 10, 64); e == nil && n >= 0 && n < 1e14 {
		return expiry(n, ""), nil
	}
	if t, e := time.Parse(time.RFC3339, s); e == nil {
		return t.Unix(), nil
	}
	return 0, errors.New("invalid expires_at")
}

// A short-lived index for bulk validation. It never outlives the locked
// startup/import pass, so regular account edits need no index maintenance.
type accountIndex struct {
	owner map[[2]string]string
	slots map[string]int
}

func newAccountIndex(accounts map[string]*account) *accountIndex {
	idx := &accountIndex{owner: make(map[[2]string]string), slots: make(map[string]int)}
	for _, a := range accounts {
		idx.add(a.Account)
	}
	return idx
}
func indexKeys(d Account) [5][2]string {
	return [5][2]string{{"id", strings.ToLower(d.UID)}, {"ua", strings.ToLower(strings.TrimSpace(d.UA))}, {"token", d.Access}, {"ref", d.JetRef}, {"jet", d.JetID}}
}
func (idx *accountIndex) add(d Account) {
	for _, k := range indexKeys(d) {
		if k[1] != "" {
			idx.owner[k] = d.UID
		}
	}
	if !d.Disabled {
		idx.slots[d.Slot]++
	}
}
func (idx *accountIndex) remove(d Account) {
	for _, k := range indexKeys(d) {
		delete(idx.owner, k)
	}
	if !d.Disabled {
		idx.slots[d.Slot]--
	}
}
func (idx *accountIndex) conflicts(field, value, id string) bool {
	owner := idx.owner[[2]string{field, value}]
	return owner != "" && owner != id
}

func (g *gateway) prepareAccountLocked(m obj, id, token string) (Account, error) {
	d := Account{UID: id, Weight: 1}
	if a := g.accounts[id]; a != nil {
		d = a.Account
		d.Block = slices.Clone(d.Block)
	}
	d.Access = token
	normalized := obj{}
	for _, k := range []string{"rpm", "daily_limit"} {
		if n, ok := m[k]; ok {
			if n == nil {
				return d, errors.New("invalid request limit")
			}
			normalized[k] = n
		}
	}
	if d.Hold == "login" && g.accounts[id] != nil && g.accounts[id].Access != token {
		d.Hold, d.Reason, d.HeldAt, d.Until, d.Failures = "", "", 0, 0, 0
	}
	for _, k := range []string{"refresh_token", "nickname", "office_identity", "phone", "user_agent", "proxy_slot", "group", "weight", "disabled", "tasks_disabled", "note", "disabled_models", "reserve_credits", "jet_ref", "jet_id", "created_at"} {
		if v, ok := m[k]; ok {
			normalized[k] = v
		}
	}
	for k, keys := range map[string][]string{"refresh_token": {"refreshToken"}, "nickname": {"name", "office_org_name"}, "user_agent": {"ua"}, "proxy_slot": {"slot_id"}} {
		if s := first(m, keys...); normalized[k] == nil && s != "" {
			normalized[k] = s
		}
	}
	if m["enabled"] != nil && m["disabled"] == nil {
		normalized["disabled"] = m["enabled"] == false
	}
	if decode(encode(normalized), &d) != nil {
		return d, errors.New("invalid account field type")
	}
	if d.JetRef != "" && !raccoonRef.MatchString(d.JetRef) || d.JetID != "" && !validID.MatchString(d.JetID) {
		return d, errors.New("invalid channel identifier")
	}
	exp, e := parseExpiry(m["expires_at"])
	if e != nil {
		return d, e
	}
	// Metadata-only updates must not erase an opaque token's explicit expiry.
	_, explicit := m["expires_at"]
	if old := g.accounts[id]; explicit || old == nil || old.Access != token {
		d.Exp = exp
	}
	if val, ok := m["max_concurrent"]; ok {
		n, e := accountLimit(val)
		if e != nil {
			return d, e
		}
		d.Concurrent = n
	}
	if idx := g.usageIndex; idx != nil {
		if idx.conflicts("token", token, id) || idx.conflicts("ref", d.JetRef, id) || idx.conflicts("jet", d.JetID, id) {
			return d, errors.New("credential already assigned to another account")
		}
	} else {
		for other, a := range g.accounts {
			if other != id && (a.Access == token || d.JetRef != "" && a.JetRef == d.JetRef || d.JetID != "" && a.JetID == d.JetID) {
				return d, errors.New("credential already assigned to another account")
			}
		}
	}
	e = g.validateAccountLocked(&d)
	return d, e
}
func (g *gateway) importOne(m obj) (string, error) {
	id, token, e := accountIdentity(m)
	if e != nil {
		return "", e
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	d, e := g.prepareAccountLocked(m, id, token)
	if e != nil {
		return "", e
	}
	return id, g.commitAccountLocked(d)
}
func (g *gateway) imports(ctx context.Context, m obj, mode string, preview bool) (obj, error) {
	inputs, skipped, e := parseImport(m)
	if e != nil {
		return nil, e
	}
	if mode != "" && mode != "skip" && mode != "update" {
		return nil, errors.New("invalid import mode")
	}
	if len(inputs) == 1 && !preview && mode == "" {
		a := inputs[0]
		if link := first(a, "callback_url", "callback"); link != "" {
			u, e := url.Parse(link)
			if e != nil {
				return nil, errors.New("invalid callback")
			}
			return g.authorization(ctx, "accounts/oauth/callback", obj{"session_id": u.Query().Get("state"), "callback_url": link})
		}
		if code := first(a, "authorization_code", "code"); code != "" && code != "0" && a["access_token"] == nil {
			id, e := g.exchange(ctx, code, first(a, "proxy_slot", "slot_id"))
			if e != nil {
				return nil, e
			}
			return obj{"ok": true, "uids": []string{id}, "imported": 1}, nil
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	// Validate the entire batch against a staged index before the first disk write.
	stage := gateway{cfg: g.cfg, accounts: maps.Clone(g.accounts), usageIndex: newAccountIndex(g.accounts)}
	seen := map[string]bool{}
	rows := []obj{}
	plan := []Account{}
	ids := []string{}
	updated := 0
	for i, a := range inputs {
		id, token, e := accountIdentity(a)
		if e != nil {
			return nil, fmt.Errorf("entry %d: %w", i+1, e)
		}
		if seen[id] {
			return nil, fmt.Errorf("entry %d: duplicate uid in input", i+1)
		}
		seen[id] = true
		op := "add"
		if stage.accounts[id] != nil {
			if mode == "skip" {
				skipped++
				rows = append(rows, obj{"uid": id, "action": "skip"})
				continue
			}
			op = "update"
			updated++
		}
		d, e := stage.prepareAccountLocked(a, id, token)
		if e != nil {
			return nil, fmt.Errorf("entry %d: %w", i+1, e)
		}
		if old := stage.accounts[id]; old != nil {
			stage.usageIndex.remove(old.Account)
		}
		stage.usageIndex.add(d)
		stage.accounts[id] = &account{UID: id, Account: d}
		rows = append(rows, obj{"uid": id, "nickname": d.Name, "action": op})
		ids = append(ids, id)
		plan = append(plan, d)
	}
	written := 0
	if !preview {
		for _, d := range plan {
			if e := g.commitAccountLocked(d); e != nil {
				return nil, fmt.Errorf("saved %d accounts before storage error", written)
			}
			written++
		}
	}
	return obj{"ok": true, "preview": preview, "uids": ids, "accounts": rows, "imported": written, "added": len(plan) - updated, "updated": updated, "skipped": skipped}, nil
}
