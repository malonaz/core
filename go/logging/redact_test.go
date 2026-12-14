package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
)

const testPresignedURL = "https://bucket.s3.us-east-1.amazonaws.com/organizations/1/files/abc" +
	"?X-Amz-Algorithm=AWS4-HMAC-SHA256" +
	"&X-Amz-Credential=TEST_CREDENTIAL%2F20261214%2Fus-east-1%2Fs3%2Faws4_request" +
	"&X-Amz-Expires=86400" +
	"&X-Amz-Security-Token=TEST_STS_TOKEN%2F%2B%3D" +
	"&X-Amz-Signature=TEST_SIGNATURE"

func TestRedact(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "plain text without query params is untouched",
			input: "rpc error: code = Internal desc = something broke",
			want:  "rpc error: code = Internal desc = something broke",
		},
		{
			name:  "benign query params are untouched",
			input: "https://api.onikisu.com/v1/organizations/1/files/abc:download?rendition=thumbnail&v=123",
			want:  "https://api.onikisu.com/v1/organizations/1/files/abc:download?rendition=thumbnail&v=123",
		},
		{
			name:  "aws sigv4 presigned url",
			input: testPresignedURL,
			want: "https://bucket.s3.us-east-1.amazonaws.com/organizations/1/files/abc" +
				"?X-Amz-Algorithm=AWS4-HMAC-SHA256" +
				"&X-Amz-Credential=[redacted]" +
				"&X-Amz-Expires=86400" +
				"&X-Amz-Security-Token=[redacted]" +
				"&X-Amz-Signature=[redacted]",
		},
		{
			name:  "lowercase aws and gcp params inside quoted error",
			input: `Get "https://storage.googleapis.com/b/k?x-goog-credential=GCP_CRED&x-goog-signature=GCP_SIG": context canceled`,
			want:  `Get "https://storage.googleapis.com/b/k?x-goog-credential=[redacted]&x-goog-signature=[redacted]": context canceled`,
		},
		{
			name:  "aws sigv2 params in parenthesized url",
			input: "(https://s3.amazonaws.com/b/k?AWSAccessKeyId=AKIA_TEST&X-Amz-Signature=SIG_TEST)",
			want:  "(https://s3.amazonaws.com/b/k?AWSAccessKeyId=[redacted]&X-Amz-Signature=[redacted])",
		},
		{
			name:  "escaped quotes preserve trailing backslash",
			input: `failed to parse Location header \"://bad?X-Amz-Security-Token=TOK&X-Amz-Signature=SIG\"`,
			want:  `failed to parse Location header \"://bad?X-Amz-Security-Token=[redacted]&X-Amz-Signature=[redacted]\"`,
		},
		{
			name:  "oauth, api key, and azure sas query params",
			input: "https://api.example.com/v1?access_token=AT123&refresh_token=RT456&client_secret=CS789&api_key=AK000&sig=AZURE_SIG&page=2",
			want:  "https://api.example.com/v1?access_token=[redacted]&refresh_token=[redacted]&client_secret=[redacted]&api_key=[redacted]&sig=[redacted]&page=2",
		},
		{
			name:  "embedded url userinfo masks password only",
			input: "connecting to postgres://appuser:supersecret@db.internal:5432/prod?sslmode=require",
			want:  "connecting to postgres://appuser:[redacted]@db.internal:5432/prod?sslmode=require",
		},
		{
			name:  "email in query string after host:port is not matched as url userinfo",
			input: "https://example.com:8443?email=jane@example.com",
			want:  "https://example.com:8443?email=jane@example.com",
		},
		{
			name:  "bearer and basic authorization credentials",
			input: "Authorization: Bearer abcdef0123456789ABCDEF and Basic dXNlcjpwYXNzd29yZA==",
			want:  "Authorization: Bearer [redacted] and Basic [redacted]",
		},
		{
			name:  "plain english bearer and basic phrases are untouched",
			input: "Basic authentication failed: Bearer token expired",
			want:  "Basic authentication failed: Bearer token expired",
		},
		{
			name:  "standalone jwt",
			input: "rejected token eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abcDEF0123456789_-",
			want:  "rejected token [redacted]",
		},
		{
			name:  "prefixed provider keys",
			input: "aws=AKIAIOSFODNN7EXAMPLE stripe=sk_live_0123456789abcdef webhook=whsec_0123456789abcdef gh=ghp_0123456789abcdef0123456789abcd slack=xoxb-1234567890-abcdef ai=sk-ant-api03-0123456789abcdef0123",
			want:  "aws=[redacted] stripe=[redacted] webhook=[redacted] gh=[redacted] slack=[redacted] ai=[redacted]",
		},
		{
			name:  "stripe publishable key is not redacted",
			input: "key=pk_live_0123456789abcdef",
			want:  "key=pk_live_0123456789abcdef",
		},
		{
			name:  "pem private key block",
			input: "key: -----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEA\n-----END RSA PRIVATE KEY----- done",
			want:  "key: [redacted] done",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, Redact(tc.input))
		})
	}
}

func TestSanitizeError(t *testing.T) {
	t.Run("nil error", func(t *testing.T) {
		got, changed := SanitizeError(nil)
		require.Nil(t, got)
		require.False(t, changed)
	})

	t.Run("plain error without credentials is unchanged", func(t *testing.T) {
		original := errors.New("connection refused")
		got, changed := SanitizeError(original)
		require.Same(t, original, got)
		require.False(t, changed)
	})

	t.Run("direct url.Error without query or userinfo is unchanged", func(t *testing.T) {
		original := &url.Error{Op: "Get", URL: "https://api.example.com/v1/items", Err: context.Canceled}
		got, changed := SanitizeError(original)
		require.Same(t, original, got)
		require.False(t, changed)
	})

	t.Run("direct url.Error strips query, userinfo, and fragment without mutating original", func(t *testing.T) {
		original := &url.Error{
			Op:  "Get",
			URL: "https://user:secret@bucket.s3.amazonaws.com/key?X-Amz-Security-Token=SECRET&api_key=KEY#frag",
			Err: context.Canceled,
		}
		got, changed := SanitizeError(original)
		require.True(t, changed)
		require.ErrorIs(t, got, context.Canceled)
		require.Equal(t, `Get "https://bucket.s3.amazonaws.com/key": context canceled`, got.Error())
		require.Contains(t, original.URL, "SECRET")
	})

	t.Run("malformed url in url.Error becomes [redacted] and is idempotent", func(t *testing.T) {
		original := &url.Error{
			Op:  "parse",
			URL: testPresignedURL + "\x7f",
			Err: errors.New("invalid control character in URL"),
		}
		got, changed := SanitizeError(original)
		require.True(t, changed)
		require.Equal(t, `parse "[redacted]": invalid control character in URL`, got.Error())

		again, changedAgain := SanitizeError(got)
		require.False(t, changedAgain)
		require.Same(t, got, again)
	})

	t.Run("nested url.Error sanitizes both layers", func(t *testing.T) {
		original := &url.Error{
			Op:  "Get",
			URL: testPresignedURL,
			Err: &url.Error{
				Op:  "parse",
				URL: "https://other.s3.amazonaws.com/key?token=SECRET_REDIRECT",
				Err: errors.New("bad redirect"),
			},
		}
		got, changed := SanitizeError(original)
		require.True(t, changed)
		require.Equal(t, `Get "https://bucket.s3.us-east-1.amazonaws.com/organizations/1/files/abc": parse "https://other.s3.amazonaws.com/key": bad redirect`, got.Error())
	})

	t.Run("wrapped url.Error preserves outer wrapper and strips inner query", func(t *testing.T) {
		urlErr := &url.Error{Op: "Get", URL: testPresignedURL, Err: context.DeadlineExceeded}
		wrapped := fmt.Errorf("downloading payengine statement: %w", urlErr)
		got, changed := SanitizeError(wrapped)
		require.True(t, changed)
		require.Equal(t, `downloading payengine statement: Get "https://bucket.s3.us-east-1.amazonaws.com/organizations/1/files/abc": context deadline exceeded`, got.Error())
	})

	t.Run("joined errors sanitize every url.Error branch", func(t *testing.T) {
		first := fmt.Errorf("first: %w", &url.Error{Op: "Get", URL: "https://a.example.com/1?secret=ONE", Err: errors.New("e1")})
		second := fmt.Errorf("second: %w", &url.Error{Op: "Put", URL: "https://b.example.com/2?secret=TWO", Err: errors.New("e2")})
		got, changed := SanitizeError(errors.Join(first, second))
		require.True(t, changed)
		require.Equal(t, "first: Get \"https://a.example.com/1\": e1\nsecond: Put \"https://b.example.com/2\": e2", got.Error())
	})

	t.Run("non-url.Error containing presigned query params is redacted", func(t *testing.T) {
		err := fmt.Errorf("failed to parse Location header %q: missing scheme", "://bad?X-Amz-Security-Token=TOK&X-Amz-Signature=SIG")
		got, changed := SanitizeError(err)
		require.True(t, changed)
		require.Equal(t, `failed to parse Location header "://bad?X-Amz-Security-Token=[redacted]&X-Amz-Signature=[redacted]": missing scheme`, got.Error())
	})

	t.Run("typed nil url.Error does not panic", func(t *testing.T) {
		var nilURLError *url.Error
		got, changed := SanitizeError(nilURLError)
		require.False(t, changed)
		require.Equal(t, nilURLError, got)
	})
}

func TestRedactingHandler(t *testing.T) {
	var buffer bytes.Buffer
	handler := newRedactingHandler(slog.NewJSONHandler(&buffer, &slog.HandlerOptions{Level: slog.LevelDebug}))
	logger := slog.New(handler).With("preset_url", testPresignedURL)

	urlErr := &url.Error{Op: "Get", URL: testPresignedURL, Err: context.Canceled}
	logger.Error(
		"failed fetching "+testPresignedURL,
		"error", urlErr,
		"authorization", "Bearer short-token",
		"http.x-api-key", "raw-key",
		"secret", "organizations/1/secrets/my-secret",
		"nested", slog.GroupValue(
			slog.String("url", testPresignedURL),
			slog.String("password", "hunter2"),
		),
		"count", 3,
	)

	type logEntry struct {
		Message       string            `json:"msg"`
		PresetURL     string            `json:"preset_url"`
		Error         string            `json:"error"`
		Authorization string            `json:"authorization"`
		APIKey        string            `json:"http.x-api-key"`
		Secret        string            `json:"secret"`
		Nested        map[string]string `json:"nested"`
		Count         int               `json:"count"`
	}
	var got logEntry
	require.NoError(t, json.Unmarshal(buffer.Bytes(), &got))

	wantRedactedURL := "https://bucket.s3.us-east-1.amazonaws.com/organizations/1/files/abc" +
		"?X-Amz-Algorithm=AWS4-HMAC-SHA256" +
		"&X-Amz-Credential=[redacted]" +
		"&X-Amz-Expires=86400" +
		"&X-Amz-Security-Token=[redacted]" +
		"&X-Amz-Signature=[redacted]"
	require.Equal(t, logEntry{
		Message:       "failed fetching " + wantRedactedURL,
		PresetURL:     wantRedactedURL,
		Error:         `Get "https://bucket.s3.us-east-1.amazonaws.com/organizations/1/files/abc": context canceled`,
		Authorization: "[redacted]",
		APIKey:        "[redacted]",
		Secret:        "organizations/1/secrets/my-secret",
		Nested:        map[string]string{"url": wantRedactedURL, "password": "[redacted]"},
		Count:         3,
	}, got)
}
