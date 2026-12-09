package provider

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/go/grpc/status"
)

func TestIsBlockedIP(t *testing.T) {
	blockedAddresses := []string{
		"127.0.0.1",
		"127.255.255.254",
		"::1",
		"::ffff:127.0.0.1",
		"10.0.0.1",
		"172.16.0.1",
		"192.168.1.1",
		"::ffff:10.0.0.1",
		"169.254.169.254",
		"::ffff:169.254.169.254",
		"fe80::1",
		"224.0.0.1",
		"239.1.2.3",
		"ff02::1",
		"0.0.0.0",
		"0.0.0.1",
		"::",
		"fc00::1",
		"fd12:3456:789a::1",
		"100.64.0.1",
		"100.127.255.254",
		"240.0.0.1",
		"255.255.255.255",
	}
	for _, address := range blockedAddresses {
		require.True(t, isBlockedIP(netip.MustParseAddr(address)), "expected %s to be blocked", address)
	}
	require.True(t, isBlockedIP(netip.Addr{}))

	allowedAddresses := []string{
		"8.8.8.8",
		"1.1.1.1",
		"93.184.216.34",
		"2606:2800:220:1:248:1893:25c8:1946",
	}
	for _, address := range allowedAddresses {
		require.False(t, isBlockedIP(netip.MustParseAddr(address)), "expected %s to be allowed", address)
	}
}

func TestDownloadLimited_SSRFAndSchemeRejection(t *testing.T) {
	var secretHits atomic.Int32
	tlsServer := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/secret":
			secretHits.Add(1)
			writer.WriteHeader(http.StatusOK)
			_, _ = writer.Write([]byte("secret-data"))
		case "/redirect-to-loopback":
			http.Redirect(writer, request, "https://"+request.Context().Value(http.LocalAddrContextKey).(net.Addr).String()+"/secret", http.StatusFound)
		case "/redirect-to-internal-dns":
			http.Redirect(writer, request, "https://internal.example/secret", http.StatusFound)
		case "/redirect-to-http":
			http.Redirect(writer, request, "http://public.example/secret", http.StatusFound)
		case "/redirect-loop":
			http.Redirect(writer, request, "https://public.example/redirect-loop", http.StatusFound)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer tlsServer.Close()

	// Production DownloadLimited rejects non-HTTPS schemes and private/loopback IPs without dialing.
	rejectedURLs := []struct {
		name          string
		url           string
		errorContains string
	}{
		{name: "http scheme", url: "http://example.com/shot.png", errorContains: "must use https://"},
		{name: "data url", url: "data:image/png;base64,iVBORw0KGgo=", errorContains: "must use https://"},
		{name: "ftp scheme", url: "ftp://example.com/shot.png", errorContains: "must use https://"},
		{name: "missing host", url: "https:///shot.png", errorContains: "must include a host"},
		{name: "loopback tls server", url: tlsServer.URL + "/secret", errorContains: "address is blocked"},
		{name: "ipv6 loopback", url: "https://[::1]/secret", errorContains: "address is blocked"},
		{name: "rfc1918 10/8", url: "https://10.0.0.1/secret", errorContains: "address is blocked"},
		{name: "link-local metadata", url: "https://169.254.169.254/latest/meta-data/", errorContains: "address is blocked"},
		{name: "ipv6 ula", url: "https://[fc00::1]/secret", errorContains: "address is blocked"},
		{name: "ipv4-mapped ipv6 loopback", url: "https://[::ffff:127.0.0.1]/secret", errorContains: "address is blocked"},
	}
	for _, testCase := range rejectedURLs {
		t.Run(testCase.name, func(t *testing.T) {
			_, _, err := DownloadLimited(context.Background(), testCase.url, 1024)
			require.True(t, status.HasCode(err, codes.InvalidArgument), "error: %v", err)
			require.ErrorContains(t, err, testCase.errorContains)
		})
	}
	require.Equal(t, int32(0), secretHits.Load())

	// Build a safeDownloadClient that maps "public.example" to a public IP routed to tlsServer,
	// while preserving the real isBlockedIP and CheckRedirect enforcement.
	publicIP := netip.MustParseAddr("93.184.216.34")
	testClient := newSafeDownloadClient(downloadClientOptions{
		lookupNetIP: func(_ context.Context, _, host string) ([]netip.Addr, error) {
			switch host {
			case "public.example":
				return []netip.Addr{publicIP}, nil
			case "internal.example":
				return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
			case "mixed.example":
				return []netip.Addr{publicIP, netip.MustParseAddr("10.0.0.1")}, nil
			default:
				return nil, errors.New("no such host")
			}
		},
		dialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			if host != publicIP.String() {
				return nil, errors.New("unexpected non-public dial target: " + address)
			}
			return (&net.Dialer{}).DialContext(ctx, network, tlsServer.Listener.Addr().String())
		},
		tlsConfig: &tls.Config{InsecureSkipVerify: true},
	})

	redirectCases := []struct {
		name          string
		url           string
		errorContains string
	}{
		{name: "redirect to loopback IP", url: "https://public.example/redirect-to-loopback", errorContains: "address is blocked"},
		{name: "redirect to internal DNS", url: "https://public.example/redirect-to-internal-dns", errorContains: "address is blocked"},
		{name: "redirect downgrade to http", url: "https://public.example/redirect-to-http", errorContains: "must use https://"},
		{name: "redirect loop over max hops", url: "https://public.example/redirect-loop", errorContains: "stopped after 5 redirects"},
		{name: "mixed public and private DNS", url: "https://mixed.example/secret", errorContains: "address is blocked"},
	}
	for _, testCase := range redirectCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, _, err := DownloadLimitedWithClient(context.Background(), testClient, testCase.url, 1024)
			require.True(t, status.HasCode(err, codes.InvalidArgument), "error: %v", err)
			require.ErrorContains(t, err, testCase.errorContains)
		})
	}
	require.Equal(t, int32(0), secretHits.Load())
}

func TestDownloadLimited_SuccessCapsAndErrorCodes(t *testing.T) {
	pngBytes := []byte("\x89PNG\r\n\x1a\npayload")
	slowRelease := make(chan struct{})
	defer close(slowRelease)

	tlsServer := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/image.png":
			writer.Header().Set("Content-Type", "image/png; charset=binary")
			writer.WriteHeader(http.StatusOK)
			_, _ = writer.Write(pngBytes)
		case "/redirect-ok":
			http.Redirect(writer, request, "https://public.example/image.png", http.StatusFound)
		case "/exact":
			writer.Header().Set("Content-Type", "image/webp")
			writer.WriteHeader(http.StatusOK)
			_, _ = writer.Write(bytes.Repeat([]byte{1}, 64))
		case "/oversized":
			writer.Header().Set("Content-Type", "image/png")
			writer.WriteHeader(http.StatusOK)
			_, _ = writer.Write(bytes.Repeat([]byte{2}, 65))
		case "/not-found":
			writer.WriteHeader(http.StatusNotFound)
		case "/unavailable":
			writer.WriteHeader(http.StatusServiceUnavailable)
		case "/slow":
			select {
			case <-slowRelease:
			case <-request.Context().Done():
			}
		default:
			writer.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer tlsServer.Close()

	publicIP := netip.MustParseAddr("93.184.216.34")
	makeClient := func(timeout time.Duration) *http.Client {
		return newSafeDownloadClient(downloadClientOptions{
			lookupNetIP: func(_ context.Context, _, host string) ([]netip.Addr, error) {
				if host == "public.example" {
					return []netip.Addr{publicIP}, nil
				}
				return nil, errors.New("dns failure")
			},
			dialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, tlsServer.Listener.Addr().String())
			},
			tlsConfig: &tls.Config{InsecureSkipVerify: true},
			timeout:   timeout,
		})
	}
	client := makeClient(5 * time.Second)

	t.Run("successful download returns bytes and content type", func(t *testing.T) {
		data, contentType, err := DownloadLimitedWithClient(context.Background(), client, "https://public.example/image.png", 1024)
		require.NoError(t, err)
		require.Equal(t, pngBytes, data)
		require.Equal(t, "image/png; charset=binary", contentType)
	})

	t.Run("follows valid https redirect", func(t *testing.T) {
		data, contentType, err := DownloadLimitedWithClient(context.Background(), client, "https://public.example/redirect-ok", 1024)
		require.NoError(t, err)
		require.Equal(t, pngBytes, data)
		require.Equal(t, "image/png; charset=binary", contentType)
	})

	t.Run("exact byte cap succeeds and over cap returns InvalidArgument", func(t *testing.T) {
		data, contentType, err := DownloadLimitedWithClient(context.Background(), client, "https://public.example/exact", 64)
		require.NoError(t, err)
		require.Len(t, data, 64)
		require.Equal(t, "image/webp", contentType)

		_, _, err = DownloadLimitedWithClient(context.Background(), client, "https://public.example/oversized", 64)
		require.True(t, status.HasCode(err, codes.InvalidArgument), "error: %v", err)
		require.ErrorContains(t, err, "exceeds 64 byte maximum")
	})

	t.Run("4xx returns InvalidArgument and 5xx returns Unavailable", func(t *testing.T) {
		_, _, err := DownloadLimitedWithClient(context.Background(), client, "https://public.example/not-found", 1024)
		require.True(t, status.HasCode(err, codes.InvalidArgument), "error: %v", err)
		require.ErrorContains(t, err, "status 404")

		_, _, err = DownloadLimitedWithClient(context.Background(), client, "https://public.example/unavailable", 1024)
		require.True(t, status.HasCode(err, codes.Unavailable), "error: %v", err)
		require.ErrorContains(t, err, "status 503")
	})

	t.Run("DNS failure and client timeout return Unavailable", func(t *testing.T) {
		_, _, err := DownloadLimitedWithClient(context.Background(), client, "https://missing.example/image.png", 1024)
		require.True(t, status.HasCode(err, codes.Unavailable), "error: %v", err)

		shortTimeoutClient := makeClient(50 * time.Millisecond)
		_, _, err = DownloadLimitedWithClient(context.Background(), shortTimeoutClient, "https://public.example/slow", 1024)
		require.True(t, status.HasCode(err, codes.Unavailable), "error: %v", err)
	})

	t.Run("context cancellation and deadline return Canceled and DeadlineExceeded", func(t *testing.T) {
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, err := DownloadLimitedWithClient(canceledCtx, client, "https://public.example/slow", 1024)
		require.True(t, status.HasCode(err, codes.Canceled), "error: %v", err)

		deadlineCtx, cancelDeadline := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancelDeadline()
		_, _, err = DownloadLimitedWithClient(deadlineCtx, client, "https://public.example/slow", 1024)
		require.True(t, status.HasCode(err, codes.DeadlineExceeded), "error: %v", err)
	})
}
