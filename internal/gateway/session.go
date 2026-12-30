package gateway

import (
	"sync"
	"time"
)

// Implicit session tracking: infer a stable per-conversation token from the
// message prefix chain without relying on the first user message alone.
// Two unrelated conversations often start with the same greeting; hashing that
// greeting alone collapses both onto one upstream X-Raccoon-Session-ID.
//
// The tracker is a bounded message-prefix trie:
//   - Extending an existing branch (or adding its first child continuation)
//     inherits that branch's token, preserving multi-turn continuity.
//   - Extending an already-branched node along a previously unseen child edge
//     is a fork: it gets a fresh random token, which its descendants keep.
//   - The original branch keeps its own child nodes and original token, so
//     returning to it later restores its original upstream session.

const (
	convMaxNodes = 16384
	convTTL      = 2 * time.Hour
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
}

func newConvTracker() *convTracker {
	now := time.Now()
	return &convTracker{root: newConvNode("", now), lastPrune: now}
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
}

func (t *convTracker) token(messages []any) string {
	if len(messages) == 0 {
		return nonce(16)
	}
	// Hash chain per position: identical message bodies at different positions
	// map to different edges, and no raw message text is retained in memory.
	keys := make([]string, len(messages))
	prev := "conv"
	for i, m := range messages {
		prev = digest(prev + "\n" + string(encode(m)))
		keys[i] = prev
	}
	now := time.Now()

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.root == nil {
		t.root = newConvNode("", now)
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
		return cur.token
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
		// All slots held by live branches: degrade to a stateless hash of the
		// chain rather than evicting active conversations or blocking requests.
		return "mem-" + keys[len(keys)-1]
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
	return tok
}

func (g *gateway) sessionToken(messages []any) string {
	g.convOnce.Do(func() { g.convs = newConvTracker() })
	return g.convs.token(messages)
}
