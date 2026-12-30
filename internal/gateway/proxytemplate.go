package gateway

import (
	"errors"
	"net/url"
	"regexp"
	"strings"
)

// Proxy sticky-session templates: {uid} or {session} inside the userinfo part
// (before '@') expand to a deterministic 12-hex token so one account keeps one
// residential exit IP without leaking its raw UID to the proxy provider.
var proxyTemplateEncoded = regexp.MustCompile(`(?i)%7b(?:uid|session)%7d`)

func proxyTemplateToken(seed string) string {
	seed = strings.TrimSpace(seed)
	if seed == "" {
		seed = "probe"
	}
	return digest("wb-sticky:" + seed)[:12]
}

func replaceProxyPlaceholders(userinfo, token string) string {
	s := strings.NewReplacer("{uid}", token, "{session}", token).Replace(userinfo)
	return proxyTemplateEncoded.ReplaceAllString(s, token)
}

func hasBraceToken(s string) bool {
	return strings.ContainsAny(s, "{}") || containsEncodedBrace(s)
}

func containsEncodedBrace(s string) bool {
	l := strings.ToLower(s)
	return strings.Contains(l, "%7b") || strings.Contains(l, "%7d")
}

// expandProxyUserinfo substitutes placeholders only in the userinfo segment and
// rejects leftover/unknown placeholders anywhere else (host, path, query, etc.).
func expandProxyUserinfo(raw, token string) (string, error) {
	i := strings.Index(raw, "://")
	if i < 0 {
		return "", errors.New("invalid proxy URL template")
	}
	rest := raw[i+3:]
	slash := strings.IndexByte(rest, '/')
	auth, tail := rest, ""
	if slash >= 0 {
		auth, tail = rest[:slash], rest[slash:]
	}
	if strings.ContainsAny(auth, "{}") || containsEncodedBrace(auth) {
		at := strings.LastIndexByte(auth, '@')
		if at < 0 {
			return "", errors.New("proxy placeholders are only allowed in userinfo")
		}
		user := replaceProxyPlaceholders(auth[:at], token)
		suffix := auth[at:] + tail
		if hasBraceToken(user) || hasBraceToken(suffix) {
			return "", errors.New("unsupported or misplaced proxy placeholder")
		}
		return raw[:i+3] + user + suffix, nil
	}
	if hasBraceToken(raw) {
		return "", errors.New("proxy placeholders are only allowed in userinfo")
	}
	return raw, nil
}

func parseExpandedProxyURL(raw, seed string) (*url.URL, error) {
	expanded, err := expandProxyUserinfo(raw, proxyTemplateToken(seed))
	if err != nil {
		return nil, err
	}
	return url.Parse(expanded)
}

// maskProxyURLString redacts userinfo without calling url.Parse on raw template
// strings (which contain braces that net/url rejects in userinfo).
func maskProxyURLString(raw string) string {
	i := strings.Index(raw, "://")
	if i < 0 {
		return raw
	}
	rest := raw[i+3:]
	slash := strings.IndexByte(rest, '/')
	auth, tail := rest, ""
	if slash >= 0 {
		auth, tail = rest[:slash], rest[slash:]
	}
	at := strings.LastIndexByte(auth, '@')
	if at < 0 {
		return raw
	}
	return raw[:i+3] + "***:***@" + auth[at+1:] + tail
}
