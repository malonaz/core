// Package preview implements stateless HMAC-SHA256 signed preview authentication tickets and
// host-only session cookies for the workspace preview reverse proxy.
package preview

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
)

const (
	// DefaultTicketTTL is how long a signed preview auth ticket remains valid.
	DefaultTicketTTL = 60 * time.Second
	// DefaultSessionTTL is how long a signed preview session cookie remains valid.
	DefaultSessionTTL = 8 * time.Hour
	// CookieName is the host-only session cookie name set by /__preview_auth.
	CookieName = "ws_preview"

	ticketKeyDomain   = "workspace-preview-ticket-v1"
	cookieKeyDomain   = "workspace-preview-cookie-v1"
	maxDNSLabelLength = 63
)

// ErrTicketInvalid is returned when a preview ticket is malformed, tampered, or expired.
var ErrTicketInvalid = errors.New("preview ticket invalid or expired")

// ErrCookieInvalid is returned when a preview session cookie is malformed, tampered, or expired.
var ErrCookieInvalid = errors.New("preview session cookie invalid or expired")

// Claims is the payload encoded into a short-lived preview auth ticket or host-only session cookie.
type Claims struct {
	Workspace  string    `json:"workspace"`
	Port       int32     `json:"port"`
	Principal  string    `json:"principal,omitempty"`
	Host       string    `json:"host"`
	Path       string    `json:"path,omitempty"`
	ExpireTime time.Time `json:"expire_time"`
}

// FormatHost builds `<port>-<ws-id>.<previewDomain>` for a workspace resource name and port.
// The subdomain label is lowercased and sanitized to a valid DNS label (<= 63 chars).
func FormatHost(workspaceName string, port int32, previewDomain string) (string, error) {
	workspaceRn, err := workspacepb.ParseWorkspaceRn(workspaceName)
	if err != nil {
		return "", fmt.Errorf("parsing workspace %q: %w", workspaceName, err)
	}
	if workspaceRn.ContainsWildcard() {
		return "", fmt.Errorf("workspace %q must not contain wildcards", workspaceName)
	}
	if port <= 0 || port > 65535 {
		return "", fmt.Errorf("port %d out of range 1..65535", port)
	}
	domain := strings.TrimSuffix(strings.TrimSpace(strings.ToLower(previewDomain)), ".")
	if domain == "" {
		return "", errors.New("preview domain is empty")
	}

	label := buildSubdomainLabel(port, workspaceRn.Workspace)
	return label + "." + domain, nil
}

// ParseHost parses a preview host (`<port>-<ws-label>.<domain>` with an optional `:port` suffix)
// into its target port, workspace subdomain label, and base domain.
func ParseHost(host string) (int32, string, string, error) {
	hostWithoutPort := strings.TrimSuffix(StripPort(strings.TrimSpace(host)), ".")
	label, domain, ok := strings.Cut(hostWithoutPort, ".")
	if !ok || label == "" || domain == "" {
		return 0, "", "", fmt.Errorf("invalid preview host %q", host)
	}
	portText, workspaceLabel, ok := strings.Cut(label, "-")
	if !ok || portText == "" || workspaceLabel == "" {
		return 0, "", "", fmt.Errorf("invalid preview host label %q", label)
	}
	parsedPort, err := strconv.ParseInt(portText, 10, 32)
	if err != nil || parsedPort <= 0 || parsedPort > 65535 {
		return 0, "", "", fmt.Errorf("invalid preview host port %q", portText)
	}
	return int32(parsedPort), workspaceLabel, domain, nil
}

func buildSubdomainLabel(port int32, workspaceID string) string {
	prefix := fmt.Sprintf("%d-", port)
	sanitized := sanitizeDNSLabel(workspaceID)
	candidate := prefix + sanitized
	if len(candidate) <= maxDNSLabelLength && sanitized == strings.ToLower(workspaceID) && sanitized != "" {
		return candidate
	}
	// Preserve uniqueness when truncation or sanitization changed the workspace ID.
	sum := sha256.Sum256([]byte(workspaceID))
	suffix := "-" + hex.EncodeToString(sum[:4])
	maxBase := maxDNSLabelLength - len(prefix) - len(suffix)
	base := sanitized
	if len(base) > maxBase {
		base = strings.TrimRight(base[:maxBase], "-")
	}
	if base == "" {
		return prefix + hex.EncodeToString(sum[:8])
	}
	return prefix + base + suffix
}

func sanitizeDNSLabel(input string) string {
	lower := strings.ToLower(input)
	var builder strings.Builder
	builder.Grow(len(lower))
	for i := 0; i < len(lower); i++ {
		character := lower[i]
		if (character >= 'a' && character <= 'z') || (character >= '0' && character <= '9') || character == '-' {
			builder.WriteByte(character)
		} else {
			builder.WriteByte('-')
		}
	}
	return strings.Trim(builder.String(), "-")
}

// BuildPreviewURL constructs the authentication URL for a preview host and signed ticket code.
func BuildPreviewURL(host string, code string) string {
	scheme := "https"
	hostWithoutPort := StripPort(host)
	if hostWithoutPort == "localhost" || strings.HasSuffix(hostWithoutPort, ".localhost") || strings.HasPrefix(hostWithoutPort, "127.") {
		scheme = "http"
	}
	query := url.Values{"code": []string{code}}
	return fmt.Sprintf("%s://%s/__preview_auth?%s", scheme, host, query.Encode())
}

// SanitizeRedirectPath ensures a post-auth redirect target is a relative path on the same origin.
func SanitizeRedirectPath(path string) string {
	if path == "" || !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") || strings.HasPrefix(path, "/\\") {
		return "/"
	}
	return path
}

// StripPort removes an optional `:port` suffix from an HTTP Host header value and lowercases it.
func StripPort(host string) string {
	if parsedHost, _, err := net.SplitHostPort(host); err == nil {
		return strings.ToLower(parsedHost)
	}
	return strings.ToLower(host)
}

// Signer signs and verifies preview auth tickets and session cookies with distinct
// domain-separated HMAC-SHA256 keys so a session cookie can never be replayed as a ticket
// and vice versa.
type Signer struct {
	ticketKey []byte
	cookieKey []byte
}

// NewSigner derives domain-separated ticket and cookie signing keys from secret.
func NewSigner(secret []byte) (*Signer, error) {
	if len(secret) == 0 {
		return nil, errors.New("signing secret must not be empty")
	}
	return &Signer{
		ticketKey: deriveKey(secret, ticketKeyDomain),
		cookieKey: deriveKey(secret, cookieKeyDomain),
	}, nil
}

func deriveKey(secret []byte, domain string) []byte {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(domain))
	return mac.Sum(nil)
}

// SignTicket encodes and signs claims into `<base64url(payload)>.<base64url(mac)>`.
func (s *Signer) SignTicket(claims *Claims) (string, error) {
	if claims == nil {
		return "", errors.New("claims is nil")
	}
	return signJSON(s.ticketKey, claims)
}

// VerifyTicket checks the HMAC signature and expiration of value and returns the decoded Claims.
func (s *Signer) VerifyTicket(value string, now time.Time) (*Claims, error) {
	var decoded Claims
	if err := verifyJSON(s.ticketKey, value, &decoded); err != nil {
		return nil, ErrTicketInvalid
	}
	if !validClaims(&decoded, now) {
		return nil, ErrTicketInvalid
	}
	return &decoded, nil
}

// SignCookie encodes and signs claims into `<base64url(payload)>.<base64url(mac)>`.
func (s *Signer) SignCookie(claims *Claims) (string, error) {
	if claims == nil {
		return "", errors.New("claims is nil")
	}
	return signJSON(s.cookieKey, claims)
}

// VerifyCookie checks the HMAC signature and expiration of value and returns the decoded Claims.
func (s *Signer) VerifyCookie(value string, now time.Time) (*Claims, error) {
	var decoded Claims
	if err := verifyJSON(s.cookieKey, value, &decoded); err != nil {
		return nil, ErrCookieInvalid
	}
	if !validClaims(&decoded, now) {
		return nil, ErrCookieInvalid
	}
	return &decoded, nil
}

func validClaims(claims *Claims, now time.Time) bool {
	return claims.Workspace != "" &&
		claims.Port > 0 &&
		claims.Port <= 65535 &&
		claims.Host != "" &&
		now.Before(claims.ExpireTime)
}

func signJSON(key []byte, payload any) (string, error) {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshaling payload: %w", err)
	}
	encodedPayload := base64.RawURLEncoding.EncodeToString(payloadBytes)
	signature := computeMAC(key, encodedPayload)
	return encodedPayload + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}

func verifyJSON(key []byte, value string, destination any) error {
	dotIndex := strings.IndexByte(value, '.')
	if dotIndex <= 0 || dotIndex == len(value)-1 {
		return errors.New("malformed token")
	}
	encodedPayload := value[:dotIndex]
	encodedSignature := value[dotIndex+1:]

	signature, err := base64.RawURLEncoding.DecodeString(encodedSignature)
	if err != nil {
		return err
	}
	if !hmac.Equal(signature, computeMAC(key, encodedPayload)) {
		return errors.New("invalid signature")
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(encodedPayload)
	if err != nil {
		return err
	}
	return json.Unmarshal(payloadBytes, destination)
}

func computeMAC(key []byte, encodedPayload string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(encodedPayload))
	return mac.Sum(nil)
}
