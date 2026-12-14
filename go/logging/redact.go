package logging

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"regexp"
	"strings"
)

const redactedPlaceholder = "[redacted]"

var (
	// Credential query parameters (AWS/GCP/Azure signed URLs and OAuth/API key query params).
	sensitiveQueryParamRegexp = regexp.MustCompile(
		`(?i)([?&](?:X-Amz-Security-Token|X-Amz-Signature|X-Amz-Credential|AWSAccessKeyId|X-Goog-Signature|X-Goog-Credential|access_token|refresh_token|id_token|client_secret|api_key|apikey|sig)=)([^&\s"'` + "`" + `<>\\)\]}]+)`,
	)

	// Embedded URL userinfo credentials: scheme://user:password@host.
	urlUserinfoRegexp = regexp.MustCompile(
		`([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s:?#@"'` + "`" + `<>]+):([^/\s?#@"'` + "`" + `<>]+)@`,
	)

	// HTTP Authorization credentials (token length >= 16 avoids plain English phrases like "Basic auth").
	authHeaderRegexp = regexp.MustCompile(
		`(?i)\b((?:Bearer|Basic)\s+)[A-Za-z0-9._~+/-]{16,}=*`,
	)

	// Standard 3-segment JSON Web Tokens (JSON header starts with {" -> eyJ).
	jwtRegexp = regexp.MustCompile(
		`\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}`,
	)

	// Unambiguous prefixed provider secrets (AWS, Stripe, GitHub, Slack, Anthropic/OpenAI).
	prefixedSecretRegexp = regexp.MustCompile(
		`\b(?:(?:AKIA|ASIA)[0-9A-Z]{16}\b|(?:sk|rk)_(?:live|test)_[A-Za-z0-9]{16,}|whsec_[A-Za-z0-9]{16,}|(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{20,}|xox[bpoea]-[A-Za-z0-9-]{10,}|sk-(?:ant|proj)-[A-Za-z0-9_-]{20,})`,
	)

	// PEM-encoded private key blocks (complete or truncated).
	pemPrivateKeyRegexp = regexp.MustCompile(
		`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----(?:[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----|[\s\S]*)`,
	)

	sensitiveAttrKeySet = map[string]struct{}{
		"authorization":  {},
		"password":       {},
		"passwd":         {},
		"api_key":        {},
		"apikey":         {},
		"x_api_key":      {},
		"access_token":   {},
		"refresh_token":  {},
		"id_token":       {},
		"client_secret":  {},
		"secret_key":     {},
		"signing_secret": {},
		"webhook_secret": {},
		"private_key":    {},
		"cookie":         {},
		"set_cookie":     {},
	}
)

// IsSensitiveKey reports whether a structured log attribute key names a credential
// whose value should always be masked (matching the leaf segment of dotted keys).
func IsSensitiveKey(key string) bool {
	if dot := strings.LastIndexByte(key, '.'); dot >= 0 {
		key = key[dot+1:]
	}
	if key == "" {
		return false
	}
	normalized := strings.ReplaceAll(strings.ToLower(key), "-", "_")
	_, ok := sensitiveAttrKeySet[normalized]
	return ok
}

// Redact masks URL credentials, authorization tokens, JWTs, prefixed provider keys,
// and PEM private keys in s.
func Redact(s string) string {
	if len(s) < 12 {
		return s
	}
	if strings.ContainsRune(s, '=') && strings.ContainsAny(s, "?&") {
		s = sensitiveQueryParamRegexp.ReplaceAllString(s, "${1}"+redactedPlaceholder)
	}
	if strings.Contains(s, "://") && strings.ContainsRune(s, '@') {
		s = urlUserinfoRegexp.ReplaceAllString(s, "${1}${2}:"+redactedPlaceholder+"@")
	}
	if strings.Contains(s, "PRIVATE KEY") {
		s = pemPrivateKeyRegexp.ReplaceAllString(s, redactedPlaceholder)
	}
	if len(s) >= 22 && containsAuthScheme(s) {
		s = authHeaderRegexp.ReplaceAllString(s, "${1}"+redactedPlaceholder)
	}
	if strings.Contains(s, "eyJ") {
		s = jwtRegexp.ReplaceAllString(s, redactedPlaceholder)
	}
	if len(s) >= 15 && containsSecretPrefixHint(s) {
		s = prefixedSecretRegexp.ReplaceAllString(s, redactedPlaceholder)
	}
	return s
}

func containsAuthScheme(s string) bool {
	return strings.Contains(s, "Bearer ") || strings.Contains(s, "bearer ") || strings.Contains(s, "BEARER ") ||
		strings.Contains(s, "Basic ") || strings.Contains(s, "basic ") || strings.Contains(s, "BASIC ")
}

func containsSecretPrefixHint(s string) bool {
	return strings.ContainsRune(s, '_') || strings.Contains(s, "xox") ||
		strings.Contains(s, "sk-") || strings.Contains(s, "AKIA") || strings.Contains(s, "ASIA")
}

// SanitizeError strips userinfo, query strings, and fragments from any *url.Error
// in err's chain and redacts credentials from the error string.
// It returns (err, false) unchanged when no redaction was needed.
func SanitizeError(err error) (error, bool) {
	if err == nil {
		return nil, false
	}
	var urlError *url.Error
	if errors.As(err, &urlError) {
		if direct, ok := err.(*url.Error); ok {
			if direct == nil {
				return err, false
			}
			sanitized, changed := sanitizeURLError(direct)
			if !changed {
				return err, false
			}
			return sanitized, true
		}
		raw := err.Error()
		redacted := Redact(redactURLErrors(err, raw))
		if redacted == raw {
			return err, false
		}
		return errors.New(redacted), true
	}
	raw := err.Error()
	redacted := Redact(raw)
	if redacted == raw {
		return err, false
	}
	return errors.New(redacted), true
}

func sanitizeURLError(urlError *url.Error) (*url.Error, bool) {
	redactedURL := redactURL(urlError.URL)
	inner, innerChanged := SanitizeError(urlError.Err)
	if redactedURL == urlError.URL && !innerChanged {
		return urlError, false
	}
	return &url.Error{
		Op:  urlError.Op,
		URL: redactedURL,
		Err: inner,
	}, true
}

func redactURLErrors(err error, text string) string {
	if err == nil {
		return text
	}
	if urlError, ok := err.(*url.Error); ok {
		if urlError == nil {
			return text
		}
		sanitized, changed := sanitizeURLError(urlError)
		if !changed {
			return text
		}
		return strings.ReplaceAll(text, urlError.Error(), sanitized.Error())
	}
	switch unwrapped := err.(type) {
	case interface{ Unwrap() error }:
		return redactURLErrors(unwrapped.Unwrap(), text)
	case interface{ Unwrap() []error }:
		for _, child := range unwrapped.Unwrap() {
			text = redactURLErrors(child, text)
		}
		return text
	default:
		return text
	}
}

func redactURL(rawURL string) string {
	if rawURL == "" || rawURL == redactedPlaceholder {
		return rawURL
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return redactedPlaceholder
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	parsed.RawFragment = ""
	return parsed.String()
}

// redactingHandler wraps a slog.Handler and redacts credentials from messages,
// sensitive attribute keys, string attributes, and error attributes before forwarding.
type redactingHandler struct {
	next slog.Handler
}

func newRedactingHandler(next slog.Handler) slog.Handler {
	return &redactingHandler{next: next}
}

func (h *redactingHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h *redactingHandler) Handle(ctx context.Context, record slog.Record) error {
	redactedMessage := Redact(record.Message)
	needsCopy := redactedMessage != record.Message
	if !needsCopy {
		record.Attrs(func(attr slog.Attr) bool {
			if _, changed := redactAttr(attr); changed {
				needsCopy = true
				return false
			}
			return true
		})
	}
	if !needsCopy {
		return h.next.Handle(ctx, record)
	}
	copied := slog.NewRecord(record.Time, record.Level, redactedMessage, record.PC)
	record.Attrs(func(attr slog.Attr) bool {
		redacted, _ := redactAttr(attr)
		copied.AddAttrs(redacted)
		return true
	})
	return h.next.Handle(ctx, copied)
}

func (h *redactingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	redacted, _ := redactAttrs(attrs)
	return &redactingHandler{next: h.next.WithAttrs(redacted)}
}

func (h *redactingHandler) WithGroup(name string) slog.Handler {
	return &redactingHandler{next: h.next.WithGroup(name)}
}

func redactAttrs(attrs []slog.Attr) ([]slog.Attr, bool) {
	var redacted []slog.Attr
	for index, attr := range attrs {
		cleaned, changed := redactAttr(attr)
		if !changed {
			continue
		}
		if redacted == nil {
			redacted = make([]slog.Attr, len(attrs))
			copy(redacted, attrs)
		}
		redacted[index] = cleaned
	}
	if redacted != nil {
		return redacted, true
	}
	return attrs, false
}

func redactAttr(attr slog.Attr) (slog.Attr, bool) {
	value := attr.Value.Resolve()
	if IsSensitiveKey(attr.Key) {
		if value.Kind() == slog.KindString && value.String() == redactedPlaceholder {
			return attr, false
		}
		return slog.String(attr.Key, redactedPlaceholder), true
	}
	switch value.Kind() {
	case slog.KindString:
		raw := value.String()
		redacted := Redact(raw)
		if redacted == raw {
			return attr, false
		}
		return slog.String(attr.Key, redacted), true
	case slog.KindGroup:
		redacted, changed := redactAttrs(value.Group())
		if !changed {
			return attr, false
		}
		return slog.Attr{Key: attr.Key, Value: slog.GroupValue(redacted...)}, true
	case slog.KindAny:
		err, ok := value.Any().(error)
		if !ok || err == nil {
			return attr, false
		}
		sanitized, changed := SanitizeError(err)
		if !changed {
			return attr, false
		}
		return slog.Any(attr.Key, sanitized), true
	default:
		return attr, false
	}
}
