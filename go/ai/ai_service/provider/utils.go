package provider

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"google.golang.org/grpc/codes"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
)

const (
	downloadTimeout      = 30 * time.Second
	downloadDialTimeout  = 10 * time.Second
	maxDownloadRedirects = 5
)

var (
	errBlockedAddress     = errors.New("address is blocked")
	errInvalidDownloadURL = errors.New("invalid download url")

	// blockedIPPrefixes covers non-public ranges beyond netip.Addr's built-in checks
	// (RFC 1122 "this network", RFC 6598 CGNAT, and RFC 1112 reserved/broadcast).
	blockedIPPrefixes = []netip.Prefix{
		netip.MustParsePrefix("0.0.0.0/8"),
		netip.MustParsePrefix("100.64.0.0/10"),
		netip.MustParsePrefix("240.0.0.0/4"),
	}

	safeDownloadClient = newSafeDownloadClient(downloadClientOptions{})
)

type downloadClientOptions struct {
	lookupNetIP func(ctx context.Context, network, host string) ([]netip.Addr, error)
	dialContext func(ctx context.Context, network, address string) (net.Conn, error)
	tlsConfig   *tls.Config
	timeout     time.Duration
}

func newSafeDownloadClient(options downloadClientOptions) *http.Client {
	lookupNetIP := options.lookupNetIP
	if lookupNetIP == nil {
		lookupNetIP = net.DefaultResolver.LookupNetIP
	}
	baseDialContext := options.dialContext
	if baseDialContext == nil {
		baseDialContext = (&net.Dialer{Timeout: downloadDialTimeout}).DialContext
	}
	timeout := options.timeout
	if timeout == 0 {
		timeout = downloadTimeout
	}

	transport := &http.Transport{
		Proxy:             nil,
		ForceAttemptHTTP2: true,
		TLSClientConfig:   options.tlsConfig,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, fmt.Errorf("splitting host and port %q: %w", address, err)
			}
			var addresses []netip.Addr
			if addr, parseErr := netip.ParseAddr(host); parseErr == nil {
				addresses = []netip.Addr{addr}
			} else {
				resolved, lookupErr := lookupNetIP(ctx, "ip", host)
				if lookupErr != nil {
					return nil, lookupErr
				}
				addresses = resolved
			}
			if len(addresses) == 0 {
				return nil, fmt.Errorf("no ip addresses resolved for host %q", host)
			}
			for _, addr := range addresses {
				if isBlockedIP(addr) {
					return nil, fmt.Errorf("%w: %s (%s)", errBlockedAddress, host, addr)
				}
			}
			var lastErr error
			for _, addr := range addresses {
				conn, dialErr := baseDialContext(ctx, network, net.JoinHostPort(addr.Unmap().String(), port))
				if dialErr == nil {
					return conn, nil
				}
				lastErr = dialErr
				if ctx.Err() != nil {
					break
				}
			}
			return nil, lastErr
		},
	}

	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(request *http.Request, via []*http.Request) error {
			if len(via) >= maxDownloadRedirects {
				return fmt.Errorf("%w: stopped after %d redirects", errInvalidDownloadURL, maxDownloadRedirects)
			}
			return validateDownloadURL(request.URL)
		},
	}
}

func isBlockedIP(rawAddr netip.Addr) bool {
	if !rawAddr.IsValid() {
		return true
	}
	addr := rawAddr.Unmap()
	if addr.IsLoopback() ||
		addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsUnspecified() ||
		addr.IsInterfaceLocalMulticast() {
		return true
	}
	for _, prefix := range blockedIPPrefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func validateDownloadURL(parsedURL *url.URL) error {
	if parsedURL == nil || !strings.EqualFold(parsedURL.Scheme, "https") {
		return fmt.Errorf("%w: url must use https://", errInvalidDownloadURL)
	}
	if parsedURL.Host == "" {
		return fmt.Errorf("%w: url must include a host", errInvalidDownloadURL)
	}
	return nil
}

func NewModelName(provider, model string) string {
	return (&aipb.ModelRn{Provider: provider, Model: model}).String()
}

func parseModels(bytes []byte) (*aipb.ProviderModelConfig, error) {
	config := &aipb.ProviderModelConfig{}
	err := pbutil.JSONUnmarshalStrict(bytes, config)
	return config, err
}

// Download fetches a URL-sourced attachment for providers that only accept inline data.
func Download(ctx context.Context, rawURL string) ([]byte, error) {
	data, _, err := download(ctx, safeDownloadClient, rawURL, 0)
	return data, err
}

// DownloadLimited fetches a URL-sourced attachment up to maxBytes using the SSRF-hardened
// HTTP client, refusing larger payloads without buffering them in memory and returning
// the response bytes and Content-Type header value.
func DownloadLimited(ctx context.Context, rawURL string, maxBytes int64) ([]byte, string, error) {
	return download(ctx, safeDownloadClient, rawURL, maxBytes)
}

// DownloadLimitedWithClient behaves like DownloadLimited using httpClient (or the default
// SSRF-hardened client if nil). Intended for tests injecting a local TLS server client
// without weakening the production default client.
func DownloadLimitedWithClient(ctx context.Context, httpClient *http.Client, rawURL string, maxBytes int64) ([]byte, string, error) {
	if httpClient == nil {
		httpClient = safeDownloadClient
	}
	return download(ctx, httpClient, rawURL, maxBytes)
}

func download(ctx context.Context, httpClient *http.Client, rawURL string, maxBytes int64) ([]byte, string, error) {
	parsedURL, err := url.Parse(rawURL)
	if err != nil {
		return nil, "", status.Errorf(codes.InvalidArgument, "parsing download url %q: %v", rawURL, err).Err()
	}
	if err := validateDownloadURL(parsedURL); err != nil {
		return nil, "", status.Errorf(codes.InvalidArgument, "downloading %s: %v", rawURL, err).Err()
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, "", status.Errorf(codes.InvalidArgument, "building request for %s: %v", rawURL, err).Err()
	}
	response, err := httpClient.Do(request)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, "", status.FromError(ctxErr, "downloading %s", rawURL).Err()
		}
		if errors.Is(err, errBlockedAddress) || errors.Is(err, errInvalidDownloadURL) {
			return nil, "", status.Errorf(codes.InvalidArgument, "downloading %s: %v", rawURL, err).Err()
		}
		return nil, "", status.Errorf(codes.Unavailable, "downloading %s: %v", rawURL, err).Err()
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		if response.StatusCode >= 400 && response.StatusCode < 500 {
			return nil, "", status.Errorf(codes.InvalidArgument, "downloading %s: status %d", rawURL, response.StatusCode).Err()
		}
		return nil, "", status.Errorf(codes.Unavailable, "downloading %s: status %d", rawURL, response.StatusCode).Err()
	}
	var reader io.Reader = response.Body
	if maxBytes > 0 {
		reader = io.LimitReader(response.Body, maxBytes+1)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, "", status.FromError(ctxErr, "reading %s", rawURL).Err()
		}
		return nil, "", status.Errorf(codes.Unavailable, "reading %s: %v", rawURL, err).Err()
	}
	if maxBytes > 0 && int64(len(data)) > maxBytes {
		return nil, "", status.Errorf(codes.InvalidArgument, "downloading %s: response exceeds %d byte maximum", rawURL, maxBytes).Err()
	}
	return data, response.Header.Get("Content-Type"), nil
}

// PostJSON posts a JSON body to a provider and decodes its JSON response. See Post.
func PostJSON(ctx context.Context, url string, headers map[string]string, requestBody, responseBody any) error {
	requestBytes, err := json.Marshal(requestBody)
	if err != nil {
		return status.Errorf(codes.Internal, "marshaling request: %v", err).Err()
	}
	return Post(ctx, url, "application/json", headers, bytes.NewReader(requestBytes), responseBody)
}

// Post posts a body of the given content type to a provider and decodes its JSON response. A
// response other than 200 is returned as a status error carrying the provider's answer, coded so
// that callers can tell a request the provider rejected from a provider that is rate limiting or
// down.
func Post(ctx context.Context, url, contentType string, headers map[string]string, requestBody io.Reader, responseBody any) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, requestBody)
	if err != nil {
		return status.Errorf(codes.Internal, "building request: %v", err).Err()
	}
	request.Header.Set("Content-Type", contentType)
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return status.FromError(err, "posting to %s", url).Err()
	}
	defer response.Body.Close()
	responseBytes, err := io.ReadAll(response.Body)
	if err != nil {
		return status.FromError(err, "reading response of %s", url).Err()
	}
	if response.StatusCode != http.StatusOK {
		return status.Errorf(CodeFromHTTPStatus(response.StatusCode), "HTTP status %d: %s", response.StatusCode, responseBytes).Err()
	}
	if err := json.Unmarshal(responseBytes, responseBody); err != nil {
		return status.Errorf(codes.Internal, "unmarshaling response: %v", err).Err()
	}
	return nil
}

// CodeFromHTTPStatus extends the canonical mapping to the statuses it leaves
// out (413, 422, 529...): a 4xx blames the request, a 5xx the provider.
func CodeFromHTTPStatus(httpStatus int) codes.Code {
	code := grpc.CodeFromHTTPStatus(httpStatus)
	switch {
	case code != codes.Unknown:
		return code
	case httpStatus >= 500:
		return codes.Unavailable
	case httpStatus >= 400:
		return codes.InvalidArgument
	}
	return codes.Unknown
}
