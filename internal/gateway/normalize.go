package gateway

import (
	"regexp"
	"slices"
	"strings"
)

var functionName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func hasCompactionFlag(data obj) bool {
	return data["compact_context"] == true || data["context_compaction"] == true || data["summarize_context"] == true
}

// This only touches the OpenAI dialect. Native Anthropic content blocks and
// input_schema must retain their original structure.
func normalizeOpenAI(m obj, c Config) {
	for _, v := range list(m["messages"]) {
		msg := object(v)
		if msg["role"] == "developer" {
			msg["role"] = "system"
		}
	}
	if v, ok := m["stop"].(string); ok {
		m["stop"] = []any{v}
	}
	stops := []string{}
	for _, v := range list(m["stop"]) {
		if s, ok := v.(string); ok && s != "" {
			stops = append(stops, s)
		}
	}
	if len(stops) > 0 {
		m["stop"] = stops
	} else {
		delete(m, "stop")
	}
	tools := list(m["tools"])
	if tools == nil {
		tools = list(m["functions"])
	}
	clean := []obj{}
	seen := map[string]bool{}
	for _, x := range tools {
		fn := object(object(x)["function"])
		if fn == nil {
			fn = object(x)
		}
		name := str(fn["name"])
		if !functionName.MatchString(name) || seen[name] {
			continue
		}
		seen[name] = true
		params := object(fn["parameters"])
		if params == nil {
			params = obj{}
			fn["parameters"] = params
		}
		if params["type"] == nil {
			params["type"] = "object"
		}
		if params["type"] == "object" && params["properties"] == nil {
			params["properties"] = obj{}
		}
		clean = append(clean, obj{"type": "function", "function": fn})
	}
	if len(clean) > 0 {
		m["tools"] = clean
		if m["tool_choice"] == nil {
			if v := m["function_call"]; v != nil {
				m["tool_choice"] = v
			}
		}
		if v := object(m["tool_choice"]); v != nil && v["name"] != nil {
			m["tool_choice"] = obj{"type": "function", "function": obj{"name": v["name"]}}
		}
	} else {
		delete(m, "tools")
		delete(m, "tool_choice")
	}
	allowed := strings.Fields("model messages stream stream_options temperature max_tokens tools tool_choice stop extra_body top_p response_format n seed presence_penalty frequency_penalty logit_bias user parallel_tool_calls logprobs top_logprobs service_tier store metadata modalities audio prediction")
	for k := range m {
		if !slices.Contains(allowed, k) && !slices.Contains(c.Extra, k) {
			delete(m, k)
		}
	}
}
