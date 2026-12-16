package provider

import (
	"context"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/stretchr/testify/require"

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
