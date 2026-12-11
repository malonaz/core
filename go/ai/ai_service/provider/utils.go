package provider

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
)

func NewModelName(provider, model string) string {
	return (&aipb.ModelRn{Provider: provider, Model: model}).String()
}

func parseModels(bytes []byte) (*aipb.ProviderModelConfig, error) {
	config := &aipb.ProviderModelConfig{}
	err := pbutil.JSONUnmarshalStrict(bytes, config)
	return config, err
}

const (
	// downloadMaxBytes caps a downloaded model input, the largest inline payload providers accept.
	downloadMaxBytes     = 20 << 20
	downloadTimeout      = 30 * time.Second
	downloadMaxRedirects = 5
)

var (
	// nonPublicPrefixes are the non-public ranges netip.Addr's predicates leave out: "this network"
	// (RFC 1122), shared address space (RFC 6598) and reserved (RFC 1112).
	nonPublicPrefixes = []netip.Prefix{
		netip.MustParsePrefix("0.0.0.0/8"),
		netip.MustParsePrefix("100.64.0.0/10"),
		netip.MustParsePrefix("240.0.0.0/4"),
	}

	downloadClient = newDownloadClient(isPublicAddress, nil)
)

// newDownloadClient returns a client dialing only the addresses allowAddress accepts, and trusting
// rootCAs (the system's if nil). The check runs on the address of every connection, after
// resolution, so neither a redirect nor DNS rebinding reaches another address.
func newDownloadClient(allowAddress func(netip.Addr) bool, rootCAs *x509.CertPool) *http.Client {
	dialer := &net.Dialer{
		Control: func(network, address string, _ syscall.RawConn) error {
			addrPort, err := netip.ParseAddrPort(address)
			if err != nil {
				return fmt.Errorf("parsing address %s: %w", address, err)
			}
			if !allowAddress(addrPort.Addr()) {
				return fmt.Errorf("address %s is not public", addrPort.Addr())
			}
			return nil
		},
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil // A proxy would dial on our behalf, past the address check.
	transport.DialContext = dialer.DialContext
	transport.TLSClientConfig = &tls.Config{RootCAs: rootCAs}
	return &http.Client{
		Transport: transport,
		Timeout:   downloadTimeout,
		CheckRedirect: func(request *http.Request, via []*http.Request) error {
			if len(via) >= downloadMaxRedirects {
				return fmt.Errorf("stopped after %d redirects", downloadMaxRedirects)
			}
			return requireHTTPS(request)
		},
	}
}

// isPublicAddress reports whether an address is routable on the internet, refusing loopback,
// private, link-local (cloud metadata), multicast, unspecified and reserved addresses.
func isPublicAddress(address netip.Addr) bool {
	address = address.Unmap()
	if !address.IsGlobalUnicast() || address.IsPrivate() {
		return false
	}
	for _, prefix := range nonPublicPrefixes {
		if prefix.Contains(address) {
			return false
		}
	}
	return true
}

func requireHTTPS(request *http.Request) error {
	if request.URL.Scheme != "https" {
		return fmt.Errorf("scheme %q is not https", request.URL.Scheme)
	}
	return nil
}

// Download fetches a URL-sourced attachment for providers that only accept inline data. The URL
// comes from a message, so it is fetched over https from public addresses only, and its body is
// capped at downloadMaxBytes.
func Download(ctx context.Context, url string) ([]byte, error) {
	return download(ctx, downloadClient, url)
}

// SetDownloadClientForTest swaps the download client to trust rootCAs and allow loopback
// addresses while keeping the https check, returning a restore function for t.Cleanup.
func SetDownloadClientForTest(rootCAs *x509.CertPool) func() {
	previous := downloadClient
	downloadClient = newDownloadClient(func(netip.Addr) bool { return true }, rootCAs)
	return func() { downloadClient = previous }
}

func download(ctx context.Context, client *http.Client, url string) ([]byte, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("building request: %w", err)
	}
	if err := requireHTTPS(request); err != nil {
		return nil, fmt.Errorf("downloading %s: %w", url, err)
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("downloading %s: %w", url, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("downloading %s: status %d", url, response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, downloadMaxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", url, err)
	}
	if len(data) > downloadMaxBytes {
		return nil, fmt.Errorf("downloading %s: body exceeds %d bytes", url, downloadMaxBytes)
	}
	return data, nil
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
