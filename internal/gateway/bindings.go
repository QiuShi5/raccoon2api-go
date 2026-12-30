package gateway

import (
	"errors"
	"os"
	"path/filepath"
)

// Proxy setup only assigns previously unbound accounts. The settings rename
// is the commit point. Keep just the assignment plan (no credentials) so an
// interrupted operation can be rolled back before loading accounts on boot.
type bindingPlan struct {
	SlotsDigest string
	Assignments map[string]string
}

func (g *gateway) bindingPath() string { return filepath.Join(g.dir, ".binding-plan.json") }

func (g *gateway) recoverBindings() error {
	path := g.bindingPath()
	raw, e := os.ReadFile(path)
	if os.IsNotExist(e) {
		return nil
	}
	var plan bindingPlan
	if e != nil || decode(raw, &plan) != nil || plan.SlotsDigest == "" || len(plan.Assignments) == 0 {
		return errors.New("invalid pending proxy assignments")
	}
	if plan.SlotsDigest != digest(string(encode(g.cfg.Slots))) {
		for uid, target := range plan.Assignments {
			if !validID.MatchString(uid) || !filepath.IsLocal(uid+".json") {
				return errors.New("invalid pending account id")
			}
			var d Account
			b, e := os.ReadFile(g.path(uid))
			if e != nil || decodeAccountFile(b, &d) != nil || d.UID != uid {
				return errors.New("cannot read account during proxy rollback")
			}
			if d.Slot == target {
				d.Slot = ""
				if err := saveAccountFile(g.path(uid), d); err != nil {
					return err
				}
			}
		}
	}
	return os.Remove(path)
}

func (g *gateway) commitSettingsLocked(next Settings, ids []string, changes map[string]string) error {
	if err := g.recoverBindings(); err != nil {
		return errors.New("unresolved proxy assignment transaction")
	}
	if len(ids) > 0 {
		for _, id := range ids {
			if info, err := os.Stat(g.path(id)); err != nil || !info.Mode().IsRegular() {
				return errors.New("cannot stage account binding")
			}
		}
		plan := bindingPlan{digest(string(encode(next.Slots))), changes}
		if err := atomicSave(g.bindingPath(), plan); err != nil {
			return errors.New("cannot persist proxy assignment plan")
		}
	}
	rollback := func() error {
		if err := g.recoverBindings(); err != nil {
			for _, id := range ids {
				g.accounts[id].storageError = true
			}
			return errors.New("proxy rollback pending, check storage before restart")
		}
		return errors.New("cannot save proxy settings and bindings")
	}
	for _, uid := range ids {
		d := g.accounts[uid].Account
		d.Slot = changes[uid]
		if err := saveAccountFile(g.path(uid), d); err != nil {
			return rollback()
		}
	}
	if err := atomicSave(filepath.Join(g.dir, "settings.json"), next); err != nil {
		return rollback()
	}
	if len(ids) > 0 {
		// A stale marker is safe: recovery checks the committed slots digest.
		_ = os.Remove(g.bindingPath())
	}
	return nil
}
