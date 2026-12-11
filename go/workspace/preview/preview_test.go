package preview

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFormatHostParseHostAndURL(t *testing.T) {
	host, err := FormatHost("organizations/hearth/users/jdoe/workspaces/agrgb4zewf5kpo3m7juwa5i66u", 5175, "ws.gethearth.com")
	require.NoError(t, err)
	require.Equal(t, "5175-agrgb4zewf5kpo3m7juwa5i66u.ws.gethearth.com", host)

	port, workspaceLabel, domain, err := ParseHost(host)
	require.NoError(t, err)
	require.Equal(t, int32(5175), port)
	require.Equal(t, "agrgb4zewf5kpo3m7juwa5i66u", workspaceLabel)
	require.Equal(t, "ws.gethearth.com", domain)

	port, workspaceLabel, domain, err = ParseHost("5175-my-ws-1.localhost:45331")
	require.NoError(t, err)
	require.Equal(t, int32(5175), port)
	require.Equal(t, "my-ws-1", workspaceLabel)
	require.Equal(t, "localhost", domain)

	previewURL := BuildPreviewURL(host, "abc_123")
	require.Equal(t, "https://5175-agrgb4zewf5kpo3m7juwa5i66u.ws.gethearth.com/__preview_auth?code=abc_123", previewURL)

	localURL := BuildPreviewURL("5175-ws1.localhost:45331", "abc")
	require.Equal(t, "http://5175-ws1.localhost:45331/__preview_auth?code=abc", localURL)

	// Long workspace IDs are truncated with a deterministic hash suffix to stay within 63-char DNS labels.
	longID := strings.Repeat("a", 70)
	longHost, err := FormatHost("organizations/hearth/users/jdoe/workspaces/"+longID, 5175, "ws.staging.gethearth.com")
	require.NoError(t, err)
	label := strings.SplitN(longHost, ".", 2)[0]
	require.LessOrEqual(t, len(label), 63)
	require.True(t, strings.HasPrefix(label, "5175-"))

	_, err = FormatHost("invalid", 5175, "ws.gethearth.com")
	require.Error(t, err)
	_, err = FormatHost("organizations/hearth/users/jdoe/workspaces/-", 5175, "ws.gethearth.com")
	require.Error(t, err)
	_, err = FormatHost("organizations/hearth/users/jdoe/workspaces/w1", 0, "ws.gethearth.com")
	require.Error(t, err)
	_, err = FormatHost("organizations/hearth/users/jdoe/workspaces/w1", 70000, "ws.gethearth.com")
	require.Error(t, err)
	_, err = FormatHost("organizations/hearth/users/jdoe/workspaces/w1", 5175, "")
	require.Error(t, err)

	for _, invalidHost := range []string{
		"",
		"nodomain",
		"5175.ws.gethearth.com",
		"abc-ws1.ws.gethearth.com",
		"0-ws1.ws.gethearth.com",
		"70000-ws1.ws.gethearth.com",
		"5175-.ws.gethearth.com",
		"-ws1.ws.gethearth.com",
	} {
		_, _, _, err = ParseHost(invalidHost)
		require.Error(t, err, "expected error for %q", invalidHost)
	}
}

func TestSanitizeRedirectPath(t *testing.T) {
	require.Equal(t, "/", SanitizeRedirectPath(""))
	require.Equal(t, "/dashboard?tab=1", SanitizeRedirectPath("/dashboard?tab=1"))
	require.Equal(t, "/", SanitizeRedirectPath("//evil.example.com"))
	require.Equal(t, "/", SanitizeRedirectPath("/\\evil.example.com"))
	require.Equal(t, "/", SanitizeRedirectPath("https://evil.example.com"))
}

func TestSignerTicketAndCookieDomainSeparation(t *testing.T) {
	_, err := NewSigner(nil)
	require.Error(t, err)

	signer, err := NewSigner([]byte("test-secret-key"))
	require.NoError(t, err)

	_, err = signer.SignTicket(nil)
	require.Error(t, err)
	_, err = signer.SignCookie(nil)
	require.Error(t, err)

	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	wantTicket := &Claims{
		Workspace:  "organizations/hearth/users/jdoe/workspaces/ws1",
		Port:       5175,
		Principal:  "organizations/hearth/users/jdoe",
		Host:       "5175-ws1.ws.gethearth.com",
		Path:       "/app",
		ExpireTime: now.Add(DefaultTicketTTL),
	}
	wantCookie := &Claims{
		Workspace:  "organizations/hearth/users/jdoe/workspaces/ws1",
		Port:       5175,
		Principal:  "organizations/hearth/users/jdoe",
		Host:       "5175-ws1.ws.gethearth.com",
		ExpireTime: now.Add(DefaultSessionTTL),
	}

	signedTicket, err := signer.SignTicket(wantTicket)
	require.NoError(t, err)
	signedCookie, err := signer.SignCookie(wantCookie)
	require.NoError(t, err)

	gotTicket, err := signer.VerifyTicket(signedTicket, now.Add(30*time.Second))
	require.NoError(t, err)
	require.Equal(t, wantTicket, gotTicket)

	gotCookie, err := signer.VerifyCookie(signedCookie, now.Add(time.Hour))
	require.NoError(t, err)
	require.Equal(t, wantCookie, gotCookie)

	// Cross-purpose replay must be rejected.
	_, err = signer.VerifyTicket(signedCookie, now)
	require.ErrorIs(t, err, ErrTicketInvalid)
	_, err = signer.VerifyCookie(signedTicket, now)
	require.ErrorIs(t, err, ErrCookieInvalid)

	// Expired.
	_, err = signer.VerifyTicket(signedTicket, now.Add(DefaultTicketTTL))
	require.ErrorIs(t, err, ErrTicketInvalid)
	_, err = signer.VerifyCookie(signedCookie, now.Add(DefaultSessionTTL))
	require.ErrorIs(t, err, ErrCookieInvalid)

	// Tampered signature.
	_, err = signer.VerifyTicket(signedTicket+"x", now)
	require.ErrorIs(t, err, ErrTicketInvalid)
	_, err = signer.VerifyCookie(signedCookie+"x", now)
	require.ErrorIs(t, err, ErrCookieInvalid)

	// Malformed token.
	_, err = signer.VerifyTicket("not-a-token", now)
	require.ErrorIs(t, err, ErrTicketInvalid)
	_, err = signer.VerifyCookie("", now)
	require.ErrorIs(t, err, ErrCookieInvalid)

	// Different signing key.
	otherSigner, err := NewSigner([]byte("other-secret"))
	require.NoError(t, err)
	_, err = otherSigner.VerifyTicket(signedTicket, now)
	require.ErrorIs(t, err, ErrTicketInvalid)
	_, err = otherSigner.VerifyCookie(signedCookie, now)
	require.ErrorIs(t, err, ErrCookieInvalid)
}
