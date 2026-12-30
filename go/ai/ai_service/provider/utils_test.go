package provider

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"

	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/http/ssrf"
)

func TestIsPublicAddress(t *testing.T) {
	addressToPublic := map[string]bool{
		"8.8.8.8":                true,
		"2606:4700:4700::1111":   true,
		"127.0.0.1":              false,
		"::1":                    false,
		"::ffff:127.0.0.1":       false,
		"10.0.0.1":               false,
		"172.16.0.1":             false,
		"192.168.1.1":            false,
		"fd00::1":                false,
		"169.254.169.254":        false,
		"::ffff:169.254.169.254": false,
		"fe80::1":                false,
		"224.0.0.1":              false,
		"ff02::1":                false,
		"0.0.0.0":                false,
		"0.1.2.3":                false,
		"::":                     false,
		"100.64.0.1":             false,
		"240.0.0.1":              false,
		"255.255.255.255":        false,
	}
	gotAddressToPublic := make(map[string]bool, len(addressToPublic))
	for address := range addressToPublic {
		gotAddressToPublic[address] = ssrf.IsPublicAddress(netip.MustParseAddr(address))
	}
	require.Equal(t, addressToPublic, gotAddressToPublic)
}

func TestDownload(t *testing.T) {
	image := []byte("image")
	mux := http.NewServeMux()
	mux.HandleFunc("/image", func(writer http.ResponseWriter, _ *http.Request) { writer.Write(image) })
	mux.HandleFunc("/oversized", func(writer http.ResponseWriter, _ *http.Request) {
		writer.Write(make([]byte, downloadMaxBytes+1))
	})
	mux.Handle("/redirect-to-image", http.RedirectHandler("/image", http.StatusFound))
	mux.Handle("/redirect-to-metadata", http.RedirectHandler("https://169.254.169.254/latest/meta-data/", http.StatusFound))
	mux.Handle("/redirect-to-http", http.RedirectHandler("http://example.com/image", http.StatusFound))
	mux.Handle("/redirect-loop", http.RedirectHandler("/redirect-loop", http.StatusFound))
	server := httptest.NewTLSServer(mux)
	defer server.Close()

	// The test client also dials the server, on loopback, and trusts its certificate.
	serverAddress := netip.MustParseAddrPort(server.Listener.Addr().String()).Addr()
	rootCAs := x509.NewCertPool()
	rootCAs.AddCert(server.Certificate())
	testClient := newDownloadClient(func(address netip.Addr) bool {
		return address == serverAddress || ssrf.IsPublicAddress(address)
	}, rootCAs)

	testCases := []struct {
		name          string
		client        *http.Client
		url           string
		expectedData  []byte
		expectedError string
	}{
		{
			name:          "http scheme",
			client:        downloadClient,
			url:           "http://example.com/image",
			expectedError: `downloading http://example.com/image: scheme "http" is not https`,
		},
		{
			name:          "metadata address",
			client:        downloadClient,
			url:           "https://169.254.169.254/latest/meta-data/",
			expectedError: `downloading https://169.254.169.254/latest/meta-data/: Get "https://169.254.169.254/latest/meta-data/": dial tcp 169.254.169.254:443: address is not public: 169.254.169.254`,
		},
		{
			name:          "loopback address",
			client:        downloadClient,
			url:           server.URL + "/image",
			expectedError: `downloading ` + server.URL + `/image: Get "` + server.URL + `/image": dial tcp ` + server.Listener.Addr().String() + `: address is not public: 127.0.0.1`,
		},
		{
			name:         "success",
			client:       testClient,
			url:          server.URL + "/image",
			expectedData: image,
		},
		{
			name:         "redirect",
			client:       testClient,
			url:          server.URL + "/redirect-to-image",
			expectedData: image,
		},
		{
			name:          "redirect to metadata address",
			client:        testClient,
			url:           server.URL + "/redirect-to-metadata",
			expectedError: `downloading ` + server.URL + `/redirect-to-metadata: Get "https://169.254.169.254/latest/meta-data/": dial tcp 169.254.169.254:443: address is not public: 169.254.169.254`,
		},
		{
			name:          "redirect to http scheme",
			client:        testClient,
			url:           server.URL + "/redirect-to-http",
			expectedError: `downloading ` + server.URL + `/redirect-to-http: Get "http://example.com/image": scheme "http" is not https`,
		},
		{
			name:          "redirect loop",
			client:        testClient,
			url:           server.URL + "/redirect-loop",
			expectedError: `downloading ` + server.URL + `/redirect-loop: Get "/redirect-loop": stopped after 5 redirects`,
		},
		{
			name:          "oversized body",
			client:        testClient,
			url:           server.URL + "/oversized",
			expectedError: `downloading ` + server.URL + `/oversized: body exceeds 20971520 bytes`,
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			data, err := download(context.Background(), testCase.client, testCase.url)
			errorMessage := ""
			if err != nil {
				errorMessage = err.Error()
			}
			require.Equal(t, testCase.expectedError, errorMessage)
			require.Equal(t, testCase.expectedData, data)
		})
	}
}

func TestTransportError(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	expiredCtx, cancelExpired := context.WithDeadline(context.Background(), time.Now())
	defer cancelExpired()
	reset := &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNRESET)}
	urlError := func(err error) error { return &url.Error{Op: "Post", URL: "https://provider", Err: err} }

	tests := []struct {
		name         string
		ctx          context.Context
		err          error
		expectedCode codes.Code
	}{
		{name: "connection reset", err: fmt.Errorf("doing request: %w", urlError(reset)), expectedCode: codes.Unavailable},
		{name: "connection refused", err: urlError(&net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}), expectedCode: codes.Unavailable},
		{name: "connection closed before the response", err: urlError(io.EOF), expectedCode: codes.Unavailable},
		{name: "connection closed within the response", err: io.ErrUnexpectedEOF, expectedCode: codes.Unavailable},
		{name: "network timeout", err: urlError(os.ErrDeadlineExceeded), expectedCode: codes.Unavailable},
		{name: "invalid request", err: urlError(errors.New("unsupported protocol scheme")), expectedCode: codes.Unknown},
		{name: "status keeps its code", err: status.Errorf(codes.PermissionDenied, "denied").Err(), expectedCode: codes.PermissionDenied},
		{name: "canceled", err: urlError(context.Canceled), expectedCode: codes.Canceled},
		{name: "deadline exceeded", err: urlError(context.DeadlineExceeded), expectedCode: codes.DeadlineExceeded},
		{name: "canceled context wins over a reset", ctx: canceledCtx, err: reset, expectedCode: codes.Canceled},
		{name: "expired context wins over a reset", ctx: expiredCtx, err: reset, expectedCode: codes.DeadlineExceeded},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := test.ctx
			if ctx == nil {
				ctx = context.Background()
			}
			grpcrequire.Error(t, test.expectedCode, TransportError(ctx, test.err, "posting to %s", "provider").Err())
		})
	}
}

func TestPostDroppedConnection(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/within-response" {
			writer.Header().Set("Content-Length", "10")
			writer.Write([]byte("{"))
		}
		panic(http.ErrAbortHandler)
	}))
	defer server.Close()

	for _, path := range []string{"/before-response", "/within-response"} {
		t.Run(path, func(t *testing.T) {
			err := Post(context.Background(), server.URL+path, "application/json", nil, strings.NewReader("{}"), &struct{}{})
			grpcrequire.Error(t, codes.Unavailable, err)
		})
	}
}

func TestPostErrorStatus(t *testing.T) {
	for name, tc := range map[string]struct {
		statusCode         int
		body               string
		expectedCode       codes.Code
		expectedErrorInfos []*errdetails.ErrorInfo
	}{
		"textual code": {
			statusCode:         http.StatusBadRequest,
			body:               `{"error": {"code": "invalid_request"}}`,
			expectedCode:       codes.InvalidArgument,
			expectedErrorInfos: []*errdetails.ErrorInfo{{Reason: "invalid_request"}},
		},
		"null code":    {statusCode: http.StatusTooManyRequests, body: `{"error": {"code": null}}`, expectedCode: codes.ResourceExhausted},
		"numeric code": {statusCode: http.StatusBadRequest, body: `{"error": {"code": 400}}`, expectedCode: codes.InvalidArgument},
		"not json":     {statusCode: http.StatusBadGateway, body: `Bad Gateway`, expectedCode: codes.Unavailable},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				writer.WriteHeader(tc.statusCode)
				writer.Write([]byte(tc.body))
			}))
			defer server.Close()

			err := Post(context.Background(), server.URL, "application/json", nil, strings.NewReader("{}"), &struct{}{})
			grpcrequire.Error(t, tc.expectedCode, err)
			require.Equal(t, fmt.Sprintf("HTTP status %d: %s", tc.statusCode, tc.body), status.Convert(err).Message())
			for _, errorInfo := range tc.expectedErrorInfos {
				errorInfo.Domain = strings.TrimPrefix(server.URL, "http://")
			}
			errorInfos := slices.Collect(status.ErrorDetails[*errdetails.ErrorInfo](err))
			require.Empty(t, cmp.Diff(tc.expectedErrorInfos, errorInfos, protocmp.Transform()))
		})
	}
}
