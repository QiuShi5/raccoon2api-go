package gateway

import (
	"net/http"
	"slices"
	"sync"
	"time"
)

// Only explicit store:true responses retain conversation content. Immutable
// bytes let GET and continuation read outside the lock, even during eviction.
const (
	responseTTL      = 30 * time.Minute
	maxResponses     = 128
	maxResponseBytes = 64 << 20
)

type savedResponse struct {
	body, history []byte
	id, session   string
	expires       time.Time
}

type responseCache struct {
	mu      sync.Mutex
	entries []savedResponse // Oldest first, including insertions within the same clock tick.
	size    int
	timer   *time.Timer
}

func (c *responseCache) remove(index int) {
	e := c.entries[index]
	c.size -= len(e.body) + len(e.history)
	c.entries = slices.Delete(c.entries, index, index+1)
	if len(c.entries) == 0 && c.timer != nil && c.timer.Stop() {
		c.timer = nil
	}
}

// Schedule one cleanup even when no more requests arrive.
func (c *responseCache) prune() {
	now := time.Now()
	for len(c.entries) > 0 && !now.Before(c.entries[0].expires) {
		c.remove(0)
	}
	if len(c.entries) > 0 && c.timer == nil {
		c.timer = time.AfterFunc(time.Until(c.entries[0].expires), func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.timer = nil
			c.prune()
		})
	}
}

func (c *responseCache) put(id string, e savedResponse) *problem {
	n := len(e.body) + len(e.history)
	if n > maxResponseBytes {
		return fail(502, "response_too_large", "response exceeds local storage limit")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.entries) >= maxResponses || c.size+n > maxResponseBytes {
		c.remove(0)
	}
	e.id = id
	e.expires = time.Now().Add(responseTTL)
	c.entries = append(c.entries, e)
	c.size += n
	c.prune()
	return nil
}

func (c *responseCache) get(id string, remove bool) (savedResponse, *problem) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.prune()
	for i, e := range c.entries {
		if e.id == id {
			if remove {
				c.remove(i)
			}
			return e, nil
		}
	}
	return savedResponse{}, fail(404, "response_not_found", "response not stored, expired or deleted")
}

func (c *responseCache) serve(w http.ResponseWriter, id string, remove bool) {
	e, p := c.get(id, remove)
	if p != nil {
		writeProblem(w, p, false)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if remove {
		writeJSON(w, 200, obj{"id": id, "object": "response.deleted", "deleted": true})
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = w.Write(e.body)
}
