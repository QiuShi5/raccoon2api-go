package gateway

import (
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

type sessionContextUsage struct {
	promptTokens int
	estTokens    int
	textBytes    int
	at           time.Time
}

const (
	contextUsageTTL        = 2 * time.Hour
	contextUsageMaxEntries = 8192
	imageEstimateTokens    = 1024
)

var compactionPrompt = regexp.MustCompile(`(?i)^((please |your task is to )?` +
	`((summarize|compact) |(create|provide) a (detailed )?summary of )(our|the|this) conversation( so far)?` +
	`|请?(总结|压缩)(以上|当前|这段)?(对话|上下文))[.!。！]?$`)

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
		if x["type"] == "image_url" || x["image_url"] != nil || x["type"] == "image" && object(x["source"]) != nil {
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

// estimateChatTokens estimates prompt tokens for Anthropic and OpenAI payloads,
// avoiding base64 image inflation while accounting for CJK density and tool schemas.
func estimateChatTokens(data obj) (tokens, textBytes int) {
	for _, key := range []string{"system", "messages", "tools"} {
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
	if hasCompactionFlag(data) {
		return true
	}
	tools, _ := data["tools"].([]obj)
	if len(tools) > 0 || len(list(data["tools"])) > 0 {
		return false
	}
	msgs := list(data["messages"])
	if len(msgs) == 0 {
		return false
	}
	last := object(msgs[len(msgs)-1])
	role := str(last["role"])
	if !strings.EqualFold(role, "user") && !strings.EqualFold(role, "system") {
		return false
	}
	return compactionPrompt.MatchString(strings.TrimSpace(anthTextOf(last["content"])))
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
	if !ok || time.Since(prev.at) >= contextUsageTTL || prev.promptTokens <= 0 {
		return estTokens
	}
	// If payload text shrank materially (e.g. client just compacted history),
	// trust the fresh estimate instead of the stale pre-compaction total.
	if prev.textBytes > 0 && textBytes < prev.textBytes*85/100 {
		return estTokens
	}
	delta := max(0, estTokens-prev.estTokens)
	return max(estTokens, prev.promptTokens+delta)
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
		promptTokens: in,
		estTokens:    estTokens,
		textBytes:    textBytes,
		at:           now,
	}
}

func (x *call) isCompaction() bool {
	return x.compaction || isCompactionRequest(x.data)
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
	if x.isCompaction() {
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
