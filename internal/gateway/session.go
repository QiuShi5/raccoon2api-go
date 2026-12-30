package gateway

import (
	"sort"
	"strings"
	"sync"
	"time"
)

// Implicit session tracking: infer a stable per-conversation token from the
// message prefix chain without relying on the first user message alone.
// Two unrelated conversations often start with the same greeting; hashing that
// greeting alone collapses both onto one upstream X-Raccoon-Session-ID.
//
// The tracker is a bounded message-prefix trie with a digest index for
// truncated sliding windows:
//   - Extending an existing branch (or adding its first child continuation)
//     inherits that branch's token, preserving multi-turn continuity.
//   - Extending an already-branched node along a previously unseen child edge
//     is a fork: it gets a fresh random token, which its descendants keep.
//   - The original branch keeps its own child nodes and original token, so
//     returning to it later restores its original upstream session.
//   - When the cache is full, the least recently used root branch is evicted.

const (
	convMaxNodes   = 16384
	convTTL        = 2 * time.Hour
	convMaxRecords = 32768
)

type convNode struct {
	token    string
	children map[string]*convNode
	lastSeen time.Time
}

type convTracker struct {
	mu        sync.Mutex
	root      *convNode
	nodes     int // non-root nodes currently stored
	lastPrune time.Time
	records   map[string]*convRecord
	order     []*convRecord
}

// convRecord stores only message digests. It deliberately never retains
// message text, credentials, or client supplied session identifiers.
type convRecord struct {
	keys     []string
	token    string
	lastSeen time.Time
}

func newConvTracker() *convTracker {
	now := time.Now()
	return &convTracker{root: newConvNode("", now), lastPrune: now, records: map[string]*convRecord{}}
}

func newConvNode(token string, now time.Time) *convNode {
	return &convNode{token: token, children: map[string]*convNode{}, lastSeen: now}
}

func convSubtreeSize(n *convNode) int {
	count := 0
	stack := []*convNode{n}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		count++
		for _, ch := range cur.children {
			stack = append(stack, ch)
		}
	}
	return count
}

// Caller holds t.mu.
func (t *convTracker) pruneExpired(now time.Time) {
	t.lastPrune = now
	stack := []*convNode{t.root}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for k, ch := range cur.children {
			if now.Sub(ch.lastSeen) >= convTTL {
				t.nodes -= convSubtreeSize(ch)
				delete(cur.children, k)
			} else {
				stack = append(stack, ch)
			}
		}
	}
	if t.nodes < 0 {
		t.nodes = 0
	}
	for k, r := range t.records {
		if now.Sub(r.lastSeen) >= convTTL {
			delete(t.records, k)
		}
	}
	t.compactOrder()
}

func conversationKeys(messages []any) []string {
	keys := make([]string, 0, len(messages))
	for _, m := range messages {
		// System/developer prompts are commonly rewritten by clients for every
		// turn. They carry policy and formatting instructions, but do not form
		// a safe conversation identity. Volatile cache metadata is omitted too.
		v := object(m)
		role := strings.ToLower(str(v["role"]))
		if role == "system" || role == "developer" {
			continue
		}
		if v != nil {
			v = cloneConversationMessage(v)
		}
		// Each edge is an independent digest so the same stable message can
		// match when a client sends a truncated sliding window. The trie path
		// still preserves message order and branch isolation.
		keys = append(keys, digest("conv-message\n"+string(encode(v))))
	}
	return keys
}

func cloneConversationMessage(m obj) obj {
	clean, _ := cleanConversationValue(m, false).(obj)
	return clean
}

func cleanConversationValue(v any, inMetadata bool) any {
	switch x := v.(type) {
	case obj:
		out := obj{}
		for k, value := range x {
			lk := strings.ToLower(k)
			if lk == "cache_control" || lk == "cachecontrol" || inMetadata && (lk == "session_id" || lk == "conversation_id" || lk == "user_id") {
				continue
			}
			out[k] = cleanConversationValue(value, inMetadata || lk == "metadata")
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, value := range x {
			out[i] = cleanConversationValue(value, inMetadata)
		}
		return out
	default:
		return v
	}
}

func convRecordKey(keys []string) string { return strings.Join(keys, "\x00") }

func (t *convTracker) compactOrder() {
	if len(t.order) <= convMaxRecords*2 {
		return
	}
	kept := make([]*convRecord, 0, len(t.records))
	for _, r := range t.records {
		kept = append(kept, r)
	}
	sort.Slice(kept, func(i, j int) bool { return kept[i].lastSeen.Before(kept[j].lastSeen) })
	if len(kept) > convMaxRecords {
		for _, r := range kept[:len(kept)-convMaxRecords] {
			delete(t.records, convRecordKey(r.keys))
		}
		kept = kept[len(kept)-convMaxRecords:]
	}
	t.order = kept
}

func (t *convTracker) remember(keys []string, token string, now time.Time) {
	if len(keys) == 0 || token == "" {
		return
	}
	key := convRecordKey(keys)
	if r := t.records[key]; r != nil {
		r.token, r.lastSeen = token, now
		return
	}
	r := &convRecord{keys: append([]string(nil), keys...), token: token, lastSeen: now}
	t.records[key] = r
	t.order = append(t.order, r)
	t.compactOrder()
}

func (t *convTracker) touchRecord(keys []string, now time.Time) (string, bool) {
	r := t.records[convRecordKey(keys)]
	if r == nil {
		return "", false
	}
	if now.Sub(r.lastSeen) >= convTTL {
		delete(t.records, convRecordKey(keys))
		return "", false
	}
	r.lastSeen = now
	return r.token, true
}

func (t *convTracker) touchPath(keys []string, now time.Time) {
	cur := t.root
	cur.lastSeen = now
	for _, key := range keys {
		next := cur.children[key]
		if next == nil {
			return
		}
		next.lastSeen = now
		cur = next
	}
}

// slidingToken finds a unique suffix-to-prefix overlap. A one-message
// overlap is accepted only for a multi-message request, which keeps the
// common "latest user message only" shape from accidentally joining sessions.
func (t *convTracker) slidingToken(keys []string, now time.Time, minimumOverlap int) (string, bool) {
	if len(keys) < 2 {
		return "", false
	}
	var token string
	best := 0
	ambiguous := false
	for _, r := range t.records {
		if now.Sub(r.lastSeen) >= convTTL || len(r.keys) == 0 {
			continue
		}
		max := len(r.keys)
		if len(keys) < max {
			max = len(keys)
		}
		overlap := 0
		for n := max; n > 0; n-- {
			match := true
			for i := 0; i < n; i++ {
				if r.keys[len(r.keys)-n+i] != keys[i] {
					match = false
					break
				}
			}
			if match {
				overlap = n
				break
			}
		}
		if overlap < minimumOverlap {
			continue
		}
		if overlap > best {
			best, token, ambiguous = overlap, r.token, false
		} else if overlap == best && token != r.token {
			ambiguous = true
		}
	}
	if best == 0 || ambiguous {
		return "", false
	}
	for _, r := range t.records {
		if r.token == token {
			r.lastSeen = now
		}
	}
	return token, true
}

func (t *convTracker) evictLRU(needed int, protect *convNode) bool {
	for t.nodes+needed > convMaxNodes {
		var victimKey string
		var victim *convNode
		for k, ch := range t.root.children {
			if ch == protect {
				continue
			}
			if victim == nil || ch.lastSeen.Before(victim.lastSeen) {
				victimKey, victim = k, ch
			}
		}
		if victim == nil {
			return false
		}
		removed := convSubtreeSize(victim)
		stack := []*convNode{victim}
		tokens := map[string]bool{}
		for len(stack) > 0 {
			n := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if n.token != "" {
				tokens[n.token] = true
			}
			for _, ch := range n.children {
				stack = append(stack, ch)
			}
		}
		delete(t.root.children, victimKey)
		t.nodes -= removed
		for k, r := range t.records {
			if tokens[r.token] {
				delete(t.records, k)
			}
		}
	}
	if t.nodes < 0 {
		t.nodes = 0
	}
	return true
}

func (t *convTracker) tokenEvent(messages []any) (string, []string, bool) {
	if len(messages) == 0 {
		return nonce(16), nil, true
	}
	keys := conversationKeys(messages)
	if len(keys) == 0 {
		return nonce(16), nil, true
	}
	now := time.Now()

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.root == nil {
		t.root = newConvNode("", now)
	}
	if t.records == nil {
		t.records = map[string]*convRecord{}
	}
	if len(keys) > 0 {
		if rootChild := t.root.children[keys[0]]; rootChild != nil && now.Sub(rootChild.lastSeen) >= convTTL {
			delete(t.records, convRecordKey(keys))
		}
	}
	if tok, ok := t.touchRecord(keys, now); ok {
		t.touchPath(keys, now)
		return tok, keys, false
	}

	cur := t.root
	cur.lastSeen = now
	depth := 0
	for depth < len(keys) {
		next := cur.children[keys[depth]]
		if next == nil {
			break
		}
		if now.Sub(next.lastSeen) >= convTTL {
			t.nodes -= convSubtreeSize(next)
			delete(cur.children, keys[depth])
			break
		}
		cur = next
		cur.lastSeen = now
		depth++
	}
	if depth == len(keys) {
		// Exact prefix already recorded: reuse its token unchanged.
		if cur.token == "" {
			cur.token = nonce(16)
		}
		t.remember(keys, cur.token, now)
		return cur.token, keys, false
	}
	minimumOverlap := 1
	if depth > 0 {
		// A one-message overlap after an existing root edge is commonly just
		// two unrelated conversations sharing a greeting. Require two stable
		// messages in that case to preserve branch isolation.
		minimumOverlap = 2
	}
	if tok, ok := t.slidingToken(keys, now, minimumOverlap); ok {
		// The sequence can be a window that conflicts with an existing root
		// edge. Keep it in the digest index even when no trie edge is added.
		t.remember(keys, tok, now)
		return tok, keys, false
	}

	needed := len(keys) - depth
	if t.nodes+needed > convMaxNodes && now.Sub(t.lastPrune) >= time.Minute {
		// Full-tree sweep is rate-limited so overflow traffic cannot force an
		// O(tree) walk on every request. Directly matched expired nodes are
		// already removed during the prefix walk above.
		t.pruneExpired(now)
		t.lastPrune = now
	}
	if t.nodes+needed > convMaxNodes {
		// Reclaim the least recently used root branches. This keeps a stable
		// mapping for a session that is actively extending instead of changing
		// its token on every request once the cache is full.
		if !t.evictLRU(needed, func() *convNode {
			if depth > 0 {
				return t.root.children[keys[0]]
			}
			return nil
		}()) {
			return "mem-" + digest(strings.Join(keys[:min(len(keys), 4)], "\x00"))[:32], keys, true
		}
	}

	// Root's children are independent opening prompts (always a fresh token).
	// Below root, inherit the parent token only for its first continuation;
	// any sibling continuation added after that is a branch fork.
	tok := cur.token
	if cur == t.root || tok == "" || len(cur.children) > 0 {
		tok = nonce(16)
	}
	for i := depth; i < len(keys); i++ {
		n := newConvNode(tok, now)
		if cur.children == nil {
			cur.children = map[string]*convNode{}
		}
		cur.children[keys[i]] = n
		cur = n
		t.nodes++
	}
	t.remember(keys, tok, now)
	return tok, keys, true
}

func (t *convTracker) token(messages []any) string {
	tok, _, _ := t.tokenEvent(messages)
	return tok
}

// restore installs a previously persisted digest sequence. Invalid or stale
// rows are ignored by the caller, and capacity is enforced by the same LRU
// path used for live requests.
func (t *convTracker) restore(keys []string, token string, seen time.Time) bool {
	if len(keys) == 0 || token == "" {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.root == nil {
		t.root = newConvNode("", seen)
	}
	if t.records == nil {
		t.records = map[string]*convRecord{}
	}
	if old, ok := t.records[convRecordKey(keys)]; ok {
		if old.lastSeen.After(seen) {
			return true
		}
	}
	cur := t.root
	cur.lastSeen = seen
	for i, key := range keys {
		n := cur.children[key]
		if n == nil {
			if t.nodes+len(keys)-i > convMaxNodes && !t.evictLRU(len(keys)-i, cur) {
				break
			}
			n = newConvNode(token, seen)
			cur.children[key] = n
			t.nodes++
		}
		n.token = token
		n.lastSeen = seen
		cur = n
	}
	t.remember(keys, token, seen)
	return true
}

func (g *gateway) sessionToken(messages []any) string {
	g.convOnce.Do(func() { g.convs = newConvTracker() })
	tok, keys, _ := g.convs.tokenEvent(messages)
	if len(keys) > 0 {
		g.persistSession(keys, tok)
	}
	return tok
}
