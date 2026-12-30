package gateway

import (
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

type sessionContextUsage struct {
	totalTokens int
	estTokens   int
	textBytes   int
	at          time.Time
}

const (
	contextUsageTTL        = 2 * time.Hour
	contextUsageMaxEntries = 8192
	imageEstimateTokens    = 1024
)

var compactionPromptMarkers = []string{
	"create a detailed summary of the conversation",
	"summarize the conversation so far",
	"summarize our conversation",
	"provide a summary of the conversation",
	"compact the conversation",
	"conversation compaction",
	"summary of our conversation",
	"总结以上对话",
	"压缩对话",
	"压缩上下文",
}

func effectiveContextSoftLimit(c Config, contextWindow int) int {
	limit := 0
	if c.ContextSoftLimitPct > 0 && contextWindow > 0 {
		limit = contextWindow * c.ContextSoftLimitPct / 100
	}
	if c.ContextSoftLimitTokens > 0 && (limit == 0 || c.ContextSoftLimitTokens < limit) {
		limit = c.ContextSoftLimitTokens
	}
	return limit
}

// estimateTextTokens estimates token count for mixed ASCII/CJK text.
// ASCII averages ~4 bytes/token while CJK/non-ASCII UTF-8 averages ~2 bytes/token.
func estimateTextTokens(s string) (tokens, textBytes int) {
	if s == "" {
		return 0, 0
	}
	asciiBytes := 0
	nonASCIIBytes := 0
	for i := 0; i < len(s); {
		if s[i] < utf8.RuneSelf {
			asciiBytes++
			i++
			continue
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		nonASCIIBytes += size
		i += size
	}
	return (asciiBytes+3)/4 + (nonASCIIBytes+1)/2, len(s)
}

func estimateValueTokens(v any) (tokens, textBytes int) {
	switch x := v.(type) {
	case string:
		return estimateTextTokens(x)
	case []any:
		for _, item := range x {
			t, b := estimateValueTokens(item)
			tokens += t
			textBytes += b
		}
	case []obj:
		for _, item := range x {
			t, b := estimateValueTokens(item)
			tokens += t
			textBytes += b
		}
	case map[string]any:
		if str(x["type"]) == "image_url" || x["image_url"] != nil {
			return imageEstimateTokens, 0
		}
		for k, val := range x {
			if k == "image_url" || k == "data" && str(x["type"]) == "base64" {
				continue
			}
			t, b := estimateValueTokens(val)
			tokens += t
			textBytes += b
		}
	}
	return tokens, textBytes
}

// estimateChatTokens estimates prompt tokens for normalized OpenAI chat payloads,
// avoiding base64 image inflation while accounting for CJK density and tool schemas.
func estimateChatTokens(data obj) (tokens, textBytes int) {
	for _, key := range []string{"messages", "tools"} {
		t, b := estimateValueTokens(data[key])
		tokens += t
		textBytes += b
	}
	// Small per-message framing overhead.
	tokens += len(list(data["messages"])) * 4
	return max(1, tokens), textBytes
}

// isCompactionRequest detects summarization/compaction calls so proactive context
// guards never deadlock a client attempting to compact its conversation history.
func isCompactionRequest(data obj) bool {
	for _, key := range []string{"compact_context", "context_compaction", "summarize_context"} {
		if b, ok := data[key].(bool); ok && b {
			return true
		}
	}
	msgs := list(data["messages"])
	checkText := func(raw string) bool {
		lower := strings.ToLower(raw)
		for _, marker := range compactionPromptMarkers {
			if strings.Contains(lower, marker) {
				return true
			}
		}
		return strings.Contains(lower, "<analysis>") && strings.Contains(lower, "<summary>")
	}
	// Check the last user message (and leading system prompt if present).
	for i := len(msgs) - 1; i >= 0; i-- {
		m := object(msgs[i])
		if m != nil && strings.EqualFold(str(m["role"]), "user") {
			if checkText(anthTextOf(m["content"])) {
				return true
			}
			break
		}
	}
	if len(msgs) > 0 {
		if m := object(msgs[0]); m != nil && strings.EqualFold(str(m["role"]), "system") {
			if checkText(anthTextOf(m["content"])) {
				return true
			}
		}
	}
	return false
}

// contextConversationLineage identifies the beginning of a conversation so
// reusing a transport session ID for a separate conversation cannot inherit
// the previous conversation's token total.
func contextConversationLineage(data obj) string {
	msgs := list(data["messages"])
	for _, raw := range msgs {
		m := object(raw)
		if m == nil || !strings.EqualFold(str(m["role"]), "user") {
			continue
		}
		content := strings.TrimSpace(anthTextOf(m["content"]))
		if content != "" {
			return digest("user\x00" + content)
		}
	}
	for _, raw := range msgs {
		m := object(raw)
		if m == nil || !strings.EqualFold(str(m["role"]), "system") {
			continue
		}
		content := strings.TrimSpace(anthTextOf(m["content"]))
		if content != "" {
			return digest("system\x00" + content)
		}
	}
	return ""
}

func contextUsageKey(session, model string, parts ...string) string {
	lineage, scope := "", ""
	if len(parts) > 0 {
		lineage = parts[0]
	}
	if len(parts) > 1 {
		scope = parts[1]
	}
	key := session + "\x00" + strings.ToLower(model)
	if lineage != "" {
		key += "\x00" + lineage
	}
	if scope != "" {
		key += "\x00" + scope
	}
	return key
}

func contextClientScope(r *http.Request) string {
	for _, header := range []string{"X-Raccoon-Client-ID", "X-Client-ID"} {
		if value := safeSessionCandidate(r.Header.Get(header)); value != "" {
			return digest("header\x00" + value)
		}
	}
	if value := safeSessionCandidate(r.UserAgent()); value != "" {
		return digest("user-agent\x00" + value)
	}
	return ""
}

func (g *gateway) modelContextWindow(a *account, model string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if a == nil || a.models == nil {
		return 0
	}
	m := a.models[strings.ToLower(model)]
	if m == nil {
		return 0
	}
	return int(number(m["context_window"]))
}

func (g *gateway) observedSessionTokens(session, model string, estTokens, textBytes int, contextParts ...string) int {
	if session == "" {
		return estTokens
	}
	key := contextUsageKey(session, model, contextParts...)
	g.mu.Lock()
	prev, ok := g.sessionUsage[key]
	g.mu.Unlock()
	if !ok || time.Since(prev.at) >= contextUsageTTL || prev.totalTokens <= 0 {
		return estTokens
	}
	// If payload text shrank materially (e.g. client just compacted history),
	// trust the fresh estimate instead of the stale pre-compaction total.
	if prev.textBytes > 0 && textBytes < prev.textBytes*85/100 {
		return estTokens
	}
	delta := max(0, estTokens-prev.estTokens)
	return max(estTokens, prev.totalTokens+delta)
}

func (g *gateway) recordSessionTokens(session, model string, usage obj, estTokens, textBytes int, contextParts ...string) {
	if session == "" || usage == nil {
		return
	}
	u := usageDetails(usage)
	in := int(number(first(u, "prompt_tokens", "input_tokens")))
	if in <= 0 {
		return
	}
	out := int(number(first(u, "completion_tokens", "output_tokens")))
	total := in + max(0, out)
	key := contextUsageKey(session, model, contextParts...)
	now := time.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.sessionUsage == nil {
		g.sessionUsage = map[string]sessionContextUsage{}
	}
	if len(g.sessionUsage) >= contextUsageMaxEntries {
		for k, v := range g.sessionUsage {
			if now.Sub(v.at) >= contextUsageTTL {
				delete(g.sessionUsage, k)
			}
		}
	}
	if _, exists := g.sessionUsage[key]; !exists && len(g.sessionUsage) >= contextUsageMaxEntries {
		oldestKey := ""
		var oldestAt time.Time
		for k, v := range g.sessionUsage {
			if oldestKey == "" || v.at.Before(oldestAt) {
				oldestKey, oldestAt = k, v.at
			}
		}
		if oldestKey != "" {
			delete(g.sessionUsage, oldestKey)
		}
	}
	g.sessionUsage[key] = sessionContextUsage{
		totalTokens: total,
		estTokens:   estTokens,
		textBytes:   textBytes,
		at:          now,
	}
}

func (g *gateway) checkContextSoftLimit(a *account, x *call, model string, c Config) (estTokens, textBytes int, p *problem) {
	if x.image {
		return 0, 0, nil
	}
	limit := effectiveContextSoftLimit(c, g.modelContextWindow(a, model))
	if limit <= 0 {
		return 0, 0, nil
	}
	estTokens, textBytes = estimateChatTokens(x.data)
	if isCompactionRequest(x.data) {
		return estTokens, textBytes, nil
	}
	lineage := x.contextLineage
	if lineage == "" {
		lineage = contextConversationLineage(x.data)
	}
	effective := g.observedSessionTokens(x.session, model, estTokens, textBytes, lineage, x.contextScope)
	if effective > limit {
		return estTokens, textBytes, localFailure(400, "context_length_exceeded",
			fmt.Sprintf("prompt is too long: %d tokens > %d maximum context length", effective, limit))
	}
	return estTokens, textBytes, nil
}
