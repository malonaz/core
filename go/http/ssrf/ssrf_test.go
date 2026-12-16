package ssrf

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestIsPublicAddress(t *testing.T) {
	addressToPublic := map[string]bool{
		"1.1.1.1":                true,
		"8.8.8.8":                true,
		"100.128.0.1":            true,
		"198.20.0.1":             true,
		"2606:4700:4700::1111":   true,
		"::ffff:8.8.8.8":         true,
		"127.0.0.1":              false,
		"127.255.255.254":        false,
		"::1":                    false,
		"::ffff:127.0.0.1":       false,
		"10.0.0.1":               false,
		"172.16.0.1":             false,
		"172.31.255.254":         false,
		"192.168.1.1":            false,
		"fc00::1":                false,
		"fd00::1":                false,
		"169.254.169.254":        false,
		"::ffff:169.254.169.254": false,
		"fe80::1":                false,
		"fe80::1%eth0":           false,
		"224.0.0.1":              false,
		"ff02::1":                false,
		"0.0.0.0":                false,
		"0.1.2.3":                false,
		"::":                     false,
		"100.64.0.1":             false,
		"100.127.255.254":        false,
		"192.0.0.1":              false,
		"198.18.0.1":             false,
		"198.19.255.254":         false,
		"240.0.0.1":              false,
		"255.255.255.255":        false,
		"64:ff9b::8.8.8.8":       false,
		"2001:db8::1":            false,
	}
	gotAddressToPublic := make(map[string]bool, len(addressToPublic))
	for address := range addressToPublic {
		gotAddressToPublic[address] = IsPublicAddress(netip.MustParseAddr(address))
	}
	require.Equal(t, addressToPublic, gotAddressToPublic)
	require.False(t, IsPublicAddress(netip.Addr{}))
}

func TestDialControl(t *testing.T) {
	control := DialControl(nil)
	require.NoError(t, control("tcp4", "8.8.8.8:443", nil))
	require.ErrorIs(t, control("tcp4", "169.254.169.254:80", nil), ErrBlockedAddress)
	require.ErrorIs(t, control("tcp6", "[::1]:443", nil), ErrBlockedAddress)
	require.Error(t, control("tcp4", "not-an-addr", nil))

	customControl := DialControl(func(address netip.Addr) bool {
		return address == netip.MustParseAddr("127.0.0.1")
	})
	require.NoError(t, customControl("tcp4", "127.0.0.1:8080", nil))
	require.ErrorIs(t, customControl("tcp4", "8.8.8.8:80", nil), ErrBlockedAddress)
}

func TestNewPublicTransport(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, _ *http.Request) {
		_, _ = responseWriter.Write([]byte("secret"))
	}))
	defer server.Close()

	transport := NewPublicTransport(nil)
	require.Nil(t, transport.Proxy)
	client := &http.Client{Transport: transport}
	_, err := client.Get(server.URL)
	require.ErrorIs(t, err, ErrBlockedAddress)
}

func TestValidateHost(t *testing.T) {
	t.Run("literal addresses", func(t *testing.T) {
		require.NoError(t, ValidateHost(context.Background(), nil, "8.8.8.8"))
		require.NoError(t, ValidateHost(context.Background(), nil, "8.8.8.8:443"))
		require.NoError(t, ValidateHost(context.Background(), nil, "[2606:4700:4700::1111]:443"))
		require.NoError(t, ValidateHost(context.Background(), nil, "2606:4700:4700::1111"))

		require.ErrorIs(t, ValidateHost(context.Background(), nil, ""), ErrBlockedAddress)
		require.ErrorIs(t, ValidateHost(context.Background(), nil, "127.0.0.1"), ErrBlockedAddress)
		require.ErrorIs(t, ValidateHost(context.Background(), nil, "127.0.0.1:8080"), ErrBlockedAddress)
		require.ErrorIs(t, ValidateHost(context.Background(), nil, "169.254.169.254"), ErrBlockedAddress)
		require.ErrorIs(t, ValidateHost(context.Background(), nil, "[::1]:8080"), ErrBlockedAddress)
		require.ErrorIs(t, ValidateHost(context.Background(), nil, "[::1]"), ErrBlockedAddress)
		require.ErrorIs(t, ValidateHost(context.Background(), nil, "::ffff:10.0.0.1"), ErrBlockedAddress)
	})

	t.Run("dns resolution", func(t *testing.T) {
		resolver := newStubDNSResolver(t, map[string][]netip.Addr{
			"public.test":  {netip.MustParseAddr("93.184.216.34")},
			"private.test": {netip.MustParseAddr("10.0.0.5")},
			"mixed.test":   {netip.MustParseAddr("93.184.216.34"), netip.MustParseAddr("169.254.169.254")},
			"empty.test":   {},
		})

		require.NoError(t, ValidateHost(context.Background(), resolver, "public.test:443"))
		require.ErrorIs(t, ValidateHost(context.Background(), resolver, "private.test"), ErrBlockedAddress)
		require.ErrorIs(t, ValidateHost(context.Background(), resolver, "mixed.test:80"), ErrBlockedAddress)
		require.Error(t, ValidateHost(context.Background(), resolver, "empty.test"))
	})
}

func TestProxyHTTP(t *testing.T) {
	t.Run("rejects negative max response bytes", func(t *testing.T) {
		_, err := NewProxy(ProxyOptions{MaxResponseBytes: -1})
		require.Error(t, err)
	})

	var receivedHeaders http.Header
	upstream := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/ok":
			receivedHeaders = request.Header.Clone()
			responseWriter.Header().Set("Connection", "X-Hop-Resp")
			responseWriter.Header().Set("X-Hop-Resp", "drop-me")
			responseWriter.Header().Set("X-End-To-End", "keep-me")
			_, _ = responseWriter.Write([]byte("hello world"))
		case "/exact":
			_, _ = responseWriter.Write([]byte(strings.Repeat("a", 128)))
		case "/large-known":
			_, _ = responseWriter.Write([]byte(strings.Repeat("b", 512)))
		case "/large-chunked-small-cap":
			flusher := responseWriter.(http.Flusher)
			responseWriter.WriteHeader(http.StatusOK)
			for range 10 {
				_, _ = responseWriter.Write([]byte(strings.Repeat("c", 32)))
				flusher.Flush()
			}
		case "/large-chunked-stream":
			flusher := responseWriter.(http.Flusher)
			responseWriter.WriteHeader(http.StatusOK)
			chunk := []byte(strings.Repeat("d", 8<<10))
			for range 12 {
				if _, err := responseWriter.Write(chunk); err != nil {
					return
				}
				flusher.Flush()
			}
		}
	}))
	defer upstream.Close()

	t.Run("blocks private IPs with 403", func(t *testing.T) {
		proxy, err := NewProxy(ProxyOptions{BlockPrivateIPs: true})
		require.NoError(t, err)
		defer proxy.Close()

		client := newProxyClient(t, proxy.URL(), nil)
		response, err := client.Get(upstream.URL + "/ok")
		require.NoError(t, err)
		defer response.Body.Close()
		require.Equal(t, http.StatusForbidden, response.StatusCode)
	})

	t.Run("forwards allowed requests and strips hop-by-hop headers", func(t *testing.T) {
		proxy, err := NewProxy(ProxyOptions{
			AllowAddress: func(netip.Addr) bool { return true },
		})
		require.NoError(t, err)
		defer proxy.Close()

		client := newProxyClient(t, proxy.URL(), nil)
		request, err := http.NewRequest(http.MethodGet, upstream.URL+"/ok", nil)
		require.NoError(t, err)
		request.Header.Set("Proxy-Authorization", "secret")
		request.Header.Set("Connection", "X-Custom-Hop")
		request.Header.Set("X-Custom-Hop", "drop")
		request.Header.Set("X-Keep", "yes")

		response, err := client.Do(request)
		require.NoError(t, err)
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode)
		require.Equal(t, "hello world", string(body))
		require.Empty(t, receivedHeaders.Get("Proxy-Authorization"))
		require.Empty(t, receivedHeaders.Get("X-Custom-Hop"))
		require.Equal(t, "yes", receivedHeaders.Get("X-Keep"))
		require.Empty(t, response.Header.Get("X-Hop-Resp"))
		require.Equal(t, "keep-me", response.Header.Get("X-End-To-End"))

		// Direct non-proxy request without absolute URL is rejected with 400.
		directResponse, err := http.Get(proxy.URL() + "/relative")
		require.NoError(t, err)
		defer directResponse.Body.Close()
		require.Equal(t, http.StatusBadRequest, directResponse.StatusCode)
	})

	t.Run("enforces max response bytes on known and chunked bodies", func(t *testing.T) {
		proxy, err := NewProxy(ProxyOptions{
			AllowAddress:     func(netip.Addr) bool { return true },
			MaxResponseBytes: 128,
		})
		require.NoError(t, err)
		defer proxy.Close()

		client := newProxyClient(t, proxy.URL(), nil)

		exactResponse, err := client.Get(upstream.URL + "/exact")
		require.NoError(t, err)
		exactBody, err := io.ReadAll(exactResponse.Body)
		exactResponse.Body.Close()
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, exactResponse.StatusCode)
		require.Len(t, exactBody, 128)

		knownLargeResponse, err := client.Get(upstream.URL + "/large-known")
		require.NoError(t, err)
		knownLargeResponse.Body.Close()
		require.Equal(t, http.StatusBadGateway, knownLargeResponse.StatusCode)

		chunkedLargeResponse, err := client.Get(upstream.URL + "/large-chunked-small-cap")
		require.NoError(t, err)
		chunkedLargeResponse.Body.Close()
		require.Equal(t, http.StatusBadGateway, chunkedLargeResponse.StatusCode)
	})

	t.Run("aborts streaming chunked response exceeding large max response bytes", func(t *testing.T) {
		const maxBytes = 70 << 10
		proxy, err := NewProxy(ProxyOptions{
			AllowAddress:     func(netip.Addr) bool { return true },
			MaxResponseBytes: maxBytes,
		})
		require.NoError(t, err)
		defer proxy.Close()

		client := newProxyClient(t, proxy.URL(), nil)
		response, err := client.Get(upstream.URL + "/large-chunked-stream")
		require.NoError(t, err)
		defer response.Body.Close()
		body, readErr := io.ReadAll(response.Body)
		require.Error(t, readErr)
		require.LessOrEqual(t, len(body), maxBytes)
	})
}

func TestProxyConnect(t *testing.T) {
	tlsServer := httptest.NewTLSServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/ok":
			_, _ = responseWriter.Write([]byte("tls ok"))
		case "/large":
			_, _ = responseWriter.Write([]byte(strings.Repeat("x", 32<<10)))
		}
	}))
	defer tlsServer.Close()

	t.Run("blocks private IPs on CONNECT with 403", func(t *testing.T) {
		proxy, err := NewProxy(ProxyOptions{BlockPrivateIPs: true})
		require.NoError(t, err)
		defer proxy.Close()

		proxyURL, err := url.Parse(proxy.URL())
		require.NoError(t, err)
		connection, err := net.DialTimeout("tcp", proxyURL.Host, 5*time.Second)
		require.NoError(t, err)
		defer connection.Close()

		targetHost := tlsServer.Listener.Addr().String()
		_, err = io.WriteString(connection, "CONNECT "+targetHost+" HTTP/1.1\r\nHost: "+targetHost+"\r\n\r\n")
		require.NoError(t, err)
		response, err := http.ReadResponse(bufio.NewReader(connection), &http.Request{Method: http.MethodConnect})
		require.NoError(t, err)
		response.Body.Close()
		require.Equal(t, http.StatusForbidden, response.StatusCode)
	})

	t.Run("tunnels allowed HTTPS and enforces max response bytes", func(t *testing.T) {
		proxy, err := NewProxy(ProxyOptions{
			AllowAddress:     func(netip.Addr) bool { return true },
			MaxResponseBytes: 8 << 10,
		})
		require.NoError(t, err)
		defer proxy.Close()

		baseTransport := tlsServer.Client().Transport.(*http.Transport)
		client := newProxyClient(t, proxy.URL(), baseTransport)

		response, err := client.Get(tlsServer.URL + "/ok")
		require.NoError(t, err)
		body, err := io.ReadAll(response.Body)
		response.Body.Close()
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode)
		require.Equal(t, "tls ok", string(body))

		// Response exceeding the 8 KiB tunnel cap must fail and never deliver the full 32 KiB payload.
		largeResponse, err := client.Get(tlsServer.URL + "/large")
		if err == nil {
			largeBody, readErr := io.ReadAll(largeResponse.Body)
			largeResponse.Body.Close()
			require.Error(t, readErr)
			require.Less(t, len(largeBody), 32<<10)
		}
	})

	t.Run("close terminates active CONNECT tunnels", func(t *testing.T) {
		backendListener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer backendListener.Close()

		accepted := make(chan net.Conn, 1)
		go func() {
			connection, acceptErr := backendListener.Accept()
			if acceptErr == nil {
				accepted <- connection
			}
		}()

		proxy, err := NewProxy(ProxyOptions{
			AllowAddress: func(netip.Addr) bool { return true },
		})
		require.NoError(t, err)

		proxyURL, err := url.Parse(proxy.URL())
		require.NoError(t, err)
		clientConnection, err := net.DialTimeout("tcp", proxyURL.Host, 5*time.Second)
		require.NoError(t, err)
		defer clientConnection.Close()

		targetHost := backendListener.Addr().String()
		_, err = io.WriteString(clientConnection, "CONNECT "+targetHost+" HTTP/1.1\r\nHost: "+targetHost+"\r\n\r\n")
		require.NoError(t, err)
		response, err := http.ReadResponse(bufio.NewReader(clientConnection), &http.Request{Method: http.MethodConnect})
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode)

		backendConnection := <-accepted
		defer backendConnection.Close()

		require.NoError(t, proxy.Close())
		require.NoError(t, clientConnection.SetReadDeadline(time.Now().Add(2*time.Second)))
		var buffer [1]byte
		_, err = clientConnection.Read(buffer[:])
		require.Error(t, err)
	})
}

func newProxyClient(t *testing.T, proxyRawURL string, base *http.Transport) *http.Client {
	t.Helper()
	proxyURL, err := url.Parse(proxyRawURL)
	require.NoError(t, err)
	var transport *http.Transport
	if base != nil {
		transport = base.Clone()
	} else {
		transport = http.DefaultTransport.(*http.Transport).Clone()
	}
	transport.Proxy = http.ProxyURL(proxyURL)
	return &http.Client{Transport: transport, Timeout: 5 * time.Second}
}

// newStubDNSResolver starts a minimal loopback UDP DNS server answering A/AAAA queries from
// hostnameToAddresses so ValidateHost DNS resolution can be tested hermetically.
func newStubDNSResolver(t *testing.T, hostnameToAddresses map[string][]netip.Addr) *net.Resolver {
	t.Helper()
	packetConnection, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = packetConnection.Close()
	})

	go func() {
		buffer := make([]byte, 512)
		for {
			readCount, sourceAddress, readErr := packetConnection.ReadFrom(buffer)
			if readErr != nil {
				return
			}
			response := buildStubDNSResponse(buffer[:readCount], hostnameToAddresses)
			if len(response) > 0 {
				_, _ = packetConnection.WriteTo(response, sourceAddress)
			}
		}
	}()

	serverAddress := packetConnection.LocalAddr().String()
	return &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer
			return dialer.DialContext(ctx, "udp", serverAddress)
		},
	}
}

func buildStubDNSResponse(query []byte, hostnameToAddresses map[string][]netip.Addr) []byte {
	if len(query) < 12 {
		return nil
	}
	offset := 12
	var labels []string
	for offset < len(query) {
		length := int(query[offset])
		offset++
		if length == 0 {
			break
		}
		if offset+length > len(query) {
			return nil
		}
		labels = append(labels, strings.ToLower(string(query[offset:offset+length])))
		offset += length
	}
	if offset+4 > len(query) {
		return nil
	}
	questionType := binary.BigEndian.Uint16(query[offset : offset+2])
	questionEnd := offset + 4
	hostname := strings.Join(labels, ".")

	var answers []byte
	var answerCount uint16
	for _, address := range hostnameToAddresses[hostname] {
		if questionType == 1 && address.Is4() {
			rawIP := address.As4()
			answers = append(answers, 0xc0, 0x0c, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x3c, 0x00, 0x04)
			answers = append(answers, rawIP[:]...)
			answerCount++
		} else if questionType == 28 && address.Is6() {
			rawIP := address.As16()
			answers = append(answers, 0xc0, 0x0c, 0x00, 0x1c, 0x00, 0x01, 0x00, 0x00, 0x00, 0x3c, 0x00, 0x10)
			answers = append(answers, rawIP[:]...)
			answerCount++
		}
	}

	response := make([]byte, 0, questionEnd+len(answers))
	response = append(response, query[:questionEnd]...)
	// Standard query response, recursion available, no error.
	response[2] = 0x81
	response[3] = 0x80
	binary.BigEndian.PutUint16(response[6:8], answerCount)
	binary.BigEndian.PutUint16(response[8:10], 0)
	binary.BigEndian.PutUint16(response[10:12], 0)
	response = append(response, answers...)
	return response
}

func TestNewPublicTransportClearsCustomDialHooks(t *testing.T) {
	base := &http.Transport{
		DialTLSContext: func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("should be cleared")
		},
	}
	transport := NewPublicTransport(base)
	require.Nil(t, transport.Proxy)
	//lint:ignore SA1019 verifies deprecated Transport.Dial field is cleared to prevent SSRF bypass
	require.Nil(t, transport.Dial)
	//lint:ignore SA1019 verifies deprecated Transport.DialTLS field is cleared to prevent SSRF bypass
	require.Nil(t, transport.DialTLS)
	require.Nil(t, transport.DialTLSContext)
	require.NotNil(t, transport.DialContext)
}

func TestProxyHTTPAbortsOnUpstreamMidStreamError(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, _ *http.Request) {
		hijacker, ok := responseWriter.(http.Hijacker)
		if !ok {
			return
		}
		connection, _, err := hijacker.Hijack()
		if err != nil {
			return
		}
		// Announce 200 KiB Content-Length then drop the socket mid-stream past maxProxyPeekBytes.
		_, _ = io.WriteString(connection, "HTTP/1.1 200 OK\r\nContent-Length: 204800\r\n\r\n")
		_, _ = connection.Write(bytes.Repeat([]byte("a"), 80<<10))
		_ = connection.Close()
	}))
	defer upstream.Close()

	proxy, err := NewProxy(ProxyOptions{
		AllowAddress:     func(netip.Addr) bool { return true },
		MaxResponseBytes: 512 << 10,
	})
	require.NoError(t, err)
	defer proxy.Close()

	proxyURL, err := url.Parse(proxy.URL())
	require.NoError(t, err)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = http.ProxyURL(proxyURL)
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}

	response, err := client.Get(upstream.URL)
	if err == nil {
		defer response.Body.Close()
		_, err = io.ReadAll(response.Body)
	}
	require.Error(t, err)
}
