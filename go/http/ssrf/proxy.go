package ssrf

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"time"
)

const (
	defaultProxyDialTimeout = 15 * time.Second
	// connectHalfCloseTimeout bounds how long a CONNECT tunnel stays open after the client closes
	// its write side, preventing tarpit upstreams from leaking tunnel goroutines and FDs.
	connectHalfCloseTimeout = 5 * time.Second
	// maxProxyPeekBytes bounds how much of a chunked HTTP response is buffered before streaming
	// so small caps return 502 cleanly without unbounded memory on large caps.
	maxProxyPeekBytes = 64 << 10
)

// hopByHopHeaders are removed from forwarded HTTP requests and responses per RFC 9110.
var hopByHopHeaders = []string{
	"Connection",
	"Keep-Alive",
	"Proxy-Authenticate",
	"Proxy-Authorization",
	"Proxy-Connection",
	"Te",
	"Trailer",
	"Transfer-Encoding",
	"Upgrade",
}

// ProxyOptions configures an in-process HTTP/HTTPS forward proxy.
type ProxyOptions struct {
	// BlockPrivateIPs restricts upstream dials to public IP addresses via IsPublicAddress
	// when AllowAddress is nil.
	BlockPrivateIPs bool
	// AllowAddress overrides the address predicate enforced on every upstream dial.
	AllowAddress func(netip.Addr) bool
	// MaxResponseBytes caps plain HTTP response bodies per request and cumulative target-to-client
	// bytes over each HTTPS CONNECT tunnel's lifetime (pooled HTTP/2 or keep-alive tunnels count
	// cumulatively across requests). Zero means unlimited.
	MaxResponseBytes int64
	// DialTimeout bounds upstream TCP dials. Defaults to 15s when zero or negative.
	DialTimeout time.Duration
}

// Proxy is a loopback HTTP/HTTPS forward proxy that enforces IP filtering and response size caps.
type Proxy struct {
	listener         net.Listener
	server           *http.Server
	dialer           *net.Dialer
	transport        *http.Transport
	maxResponseBytes int64

	connectionsMutex sync.Mutex
	connectionSet    map[net.Conn]struct{}
	closed           bool
}

// NewProxy starts a Proxy listening on 127.0.0.1:0.
func NewProxy(options ProxyOptions) (*Proxy, error) {
	if options.MaxResponseBytes < 0 {
		return nil, fmt.Errorf("max response bytes must be non-negative: %d", options.MaxResponseBytes)
	}
	dialTimeout := options.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultProxyDialTimeout
	}
	allowAddress := options.AllowAddress
	if allowAddress == nil && options.BlockPrivateIPs {
		allowAddress = IsPublicAddress
	}

	dialer := &net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: 30 * time.Second,
	}
	if allowAddress != nil {
		dialer.Control = DialControl(allowAddress)
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = dialer.DialContext
	transport.DisableCompression = true

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listening on loopback: %w", err)
	}

	proxy := &Proxy{
		listener:         listener,
		dialer:           dialer,
		transport:        transport,
		maxResponseBytes: options.MaxResponseBytes,
		connectionSet:    map[net.Conn]struct{}{},
	}
	proxy.server = &http.Server{
		Handler:           proxy,
		ReadHeaderTimeout: 30 * time.Second,
	}
	go func() {
		_ = proxy.server.Serve(listener)
	}()
	return proxy, nil
}

// URL returns the proxy's loopback HTTP URL.
func (p *Proxy) URL() string {
	return "http://" + p.listener.Addr().String()
}

// Close stops the proxy server and closes all active upstream connections and tunnels.
func (p *Proxy) Close() error {
	p.connectionsMutex.Lock()
	p.closed = true
	activeConnections := make([]net.Conn, 0, len(p.connectionSet))
	for connection := range p.connectionSet {
		activeConnections = append(activeConnections, connection)
	}
	clear(p.connectionSet)
	p.connectionsMutex.Unlock()

	for _, connection := range activeConnections {
		_ = connection.Close()
	}
	p.transport.CloseIdleConnections()
	return p.server.Close()
}

// ServeHTTP handles plain HTTP proxy requests and HTTPS CONNECT tunnels.
func (p *Proxy) ServeHTTP(responseWriter http.ResponseWriter, request *http.Request) {
	if request.Method == http.MethodConnect {
		p.handleConnect(responseWriter, request)
		return
	}
	p.handleHTTP(responseWriter, request)
}

func (p *Proxy) handleHTTP(responseWriter http.ResponseWriter, request *http.Request) {
	scheme := strings.ToLower(request.URL.Scheme)
	if (scheme != "http" && scheme != "https") || request.URL.Host == "" {
		http.Error(responseWriter, "proxy request requires an absolute http or https URL", http.StatusBadRequest)
		return
	}

	outgoingRequest := request.Clone(request.Context())
	outgoingRequest.RequestURI = ""
	stripHopByHopHeaders(outgoingRequest.Header)

	upstreamResponse, err := p.transport.RoundTrip(outgoingRequest)
	if err != nil {
		writeUpstreamError(responseWriter, err)
		return
	}
	defer upstreamResponse.Body.Close()

	if p.maxResponseBytes > 0 && upstreamResponse.ContentLength > p.maxResponseBytes {
		http.Error(responseWriter, fmt.Sprintf("response exceeds maximum allowed size of %d bytes", p.maxResponseBytes), http.StatusBadGateway)
		return
	}

	var prefix []byte
	var remaining int64
	if p.maxResponseBytes > 0 {
		peekLimit := min(p.maxResponseBytes+1, int64(maxProxyPeekBytes))
		prefix, err = io.ReadAll(io.LimitReader(upstreamResponse.Body, peekLimit))
		if err != nil {
			http.Error(responseWriter, err.Error(), http.StatusBadGateway)
			return
		}
		if int64(len(prefix)) > p.maxResponseBytes {
			http.Error(responseWriter, fmt.Sprintf("response exceeds maximum allowed size of %d bytes", p.maxResponseBytes), http.StatusBadGateway)
			return
		}
		remaining = p.maxResponseBytes - int64(len(prefix))
	}

	copyHeaders(responseWriter.Header(), upstreamResponse.Header)
	stripHopByHopHeaders(responseWriter.Header())
	responseWriter.WriteHeader(upstreamResponse.StatusCode)

	if p.maxResponseBytes <= 0 {
		_, _ = io.Copy(responseWriter, upstreamResponse.Body)
		return
	}

	if len(prefix) > 0 {
		if _, err := responseWriter.Write(prefix); err != nil {
			return
		}
	}
	if remaining > 0 {
		if _, err := io.CopyN(responseWriter, upstreamResponse.Body, remaining); err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			_ = upstreamResponse.Body.Close()
			panic(http.ErrAbortHandler)
		}
	}
	// If upstream has even one more byte past the cap or fails with a non-EOF read error,
	// abort the client connection so the caller never observes a truncated body as complete.
	var extra [1]byte
	if readCount, readErr := upstreamResponse.Body.Read(extra[:]); readCount > 0 || (readErr != nil && !errors.Is(readErr, io.EOF)) {
		_ = upstreamResponse.Body.Close()
		panic(http.ErrAbortHandler)
	}
}

func (p *Proxy) handleConnect(responseWriter http.ResponseWriter, request *http.Request) {
	targetConnection, err := p.dialer.DialContext(request.Context(), "tcp", request.Host)
	if err != nil {
		writeUpstreamError(responseWriter, err)
		return
	}
	if !p.trackConnection(targetConnection) {
		_ = targetConnection.Close()
		http.Error(responseWriter, "proxy is closing", http.StatusServiceUnavailable)
		return
	}
	defer p.untrackAndClose(targetConnection)

	hijacker, ok := responseWriter.(http.Hijacker)
	if !ok {
		http.Error(responseWriter, "hijacking not supported", http.StatusInternalServerError)
		return
	}
	clientConnection, clientBuffer, err := hijacker.Hijack()
	if err != nil {
		return
	}
	if !p.trackConnection(clientConnection) {
		_ = clientConnection.Close()
		return
	}
	defer p.untrackAndClose(clientConnection)

	if _, err := io.WriteString(clientConnection, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		return
	}

	var clientReader io.Reader = clientConnection
	if clientBuffer != nil && clientBuffer.Reader.Buffered() > 0 {
		clientReader = clientBuffer.Reader
	}

	done := make(chan struct{}, 2)
	go func() {
		_, copyErr := io.Copy(targetConnection, clientReader)
		if copyErr != nil {
			_ = clientConnection.Close()
			_ = targetConnection.Close()
		} else {
			closeWrite(targetConnection)
			_ = targetConnection.SetReadDeadline(time.Now().Add(connectHalfCloseTimeout))
		}
		done <- struct{}{}
	}()
	go func() {
		if p.maxResponseBytes <= 0 {
			_, copyErr := io.Copy(clientConnection, targetConnection)
			if copyErr != nil {
				_ = clientConnection.Close()
				_ = targetConnection.Close()
			} else {
				closeWrite(clientConnection)
			}
			done <- struct{}{}
			return
		}
		_, copyErr := io.CopyN(clientConnection, targetConnection, p.maxResponseBytes)
		if copyErr == nil {
			var extra [1]byte
			if readCount, readErr := targetConnection.Read(extra[:]); readCount > 0 || (readErr != nil && !errors.Is(readErr, io.EOF)) {
				_ = clientConnection.Close()
				_ = targetConnection.Close()
				done <- struct{}{}
				return
			}
		} else if !errors.Is(copyErr, io.EOF) {
			_ = clientConnection.Close()
			_ = targetConnection.Close()
			done <- struct{}{}
			return
		}
		closeWrite(clientConnection)
		done <- struct{}{}
	}()

	<-done
	<-done
}

func (p *Proxy) trackConnection(connection net.Conn) bool {
	p.connectionsMutex.Lock()
	defer p.connectionsMutex.Unlock()
	if p.closed {
		return false
	}
	p.connectionSet[connection] = struct{}{}
	return true
}

func (p *Proxy) untrackAndClose(connection net.Conn) {
	p.connectionsMutex.Lock()
	delete(p.connectionSet, connection)
	p.connectionsMutex.Unlock()
	_ = connection.Close()
}

func writeUpstreamError(responseWriter http.ResponseWriter, err error) {
	if errors.Is(err, ErrBlockedAddress) {
		http.Error(responseWriter, err.Error(), http.StatusForbidden)
		return
	}
	http.Error(responseWriter, err.Error(), http.StatusBadGateway)
}

func copyHeaders(destination, source http.Header) {
	for key, values := range source {
		for _, value := range values {
			destination.Add(key, value)
		}
	}
}

func stripHopByHopHeaders(headers http.Header) {
	for _, connectionValue := range headers.Values("Connection") {
		for field := range strings.SplitSeq(connectionValue, ",") {
			if trimmed := strings.TrimSpace(field); trimmed != "" {
				headers.Del(trimmed)
			}
		}
	}
	for _, header := range hopByHopHeaders {
		headers.Del(header)
	}
}

func closeWrite(connection net.Conn) {
	if halfCloser, ok := connection.(interface{ CloseWrite() error }); ok {
		_ = halfCloser.CloseWrite()
	}
}
