package http

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/go/certs"
)

// serveHijacked serves a route whose handler hijacks the connection and runs until release closes,
// and returns once a request to it has been hijacked.
func serveHijacked(t *testing.T, gracefulStopTimeout int, release chan struct{}) *Server {
	hijacked := make(chan struct{})
	server := NewServer(&Opts{GracefulStopTimeout: gracefulStopTimeout}, nil, "test", func(server *Server) {
		server.RegisterRoute("/call", func(w http.ResponseWriter, r *http.Request) {
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				return
			}
			defer conn.Close()
			close(hijacked)
			<-release
		})
	})
	listener, err := server.listen()
	require.NoError(t, err)
	go server.httpServer.Serve(listener)

	conn, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	_, err = fmt.Fprint(conn, "GET /call HTTP/1.1\r\nHost: test\r\n\r\n")
	require.NoError(t, err)
	<-hijacked
	return server
}

func TestGracefulStopWaitsForHijackedHandlers(t *testing.T) {
	release := make(chan struct{})
	server := serveHijacked(t, 5, release)

	stopped := make(chan error, 1)
	go func() { stopped <- server.GracefulStop() }()
	select {
	case <-stopped:
		t.Fatal("GracefulStop returned before the hijacked handler did")
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("GracefulStop did not return once the hijacked handler did")
	}
}

func TestGracefulStopGivesUpOnHijackedHandlersAtTimeout(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	server := serveHijacked(t, 1, release)

	start := time.Now()
	require.NoError(t, server.GracefulStop())
	require.InDelta(t, time.Second, time.Since(start), float64(500*time.Millisecond))
}

// Handlers that are not hijacked release the count too.
func TestGracefulStopAfterRequests(t *testing.T) {
	server := NewServer(&Opts{GracefulStopTimeout: 5}, nil, "test", func(server *Server) {
		server.RegisterRoute("/ok", func(w http.ResponseWriter, r *http.Request) {})
	})
	listener, err := server.listen()
	require.NoError(t, err)
	go server.httpServer.Serve(listener)

	conn, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	defer conn.Close()
	_, err = fmt.Fprint(conn, "GET /ok HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
	require.NoError(t, err)
	response, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode)

	start := time.Now()
	require.NoError(t, server.GracefulStop())
	require.Less(t, time.Since(start), time.Second)
}

// writeServerKeyPair writes a self-signed localhost key pair into directory and returns its pool.
func writeServerKeyPair(t *testing.T, directory string) (*certs.Opts, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	certsOpts := &certs.Opts{
		ServerCertFile: filepath.Join(directory, "tls.crt"),
		ServerKeyFile:  filepath.Join(directory, "tls.key"),
	}
	require.NoError(t, os.WriteFile(certsOpts.ServerCertFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(certsOpts.ServerKeyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	certificate, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	certificatePool := x509.NewCertPool()
	certificatePool.AddCert(certificate)
	return certsOpts, certificatePool
}

func TestServeTLS(t *testing.T) {
	certsOpts, certificatePool := writeServerKeyPair(t, t.TempDir())
	server := NewServer(&Opts{GracefulStopTimeout: 5, TLS: true}, certsOpts, "test", func(server *Server) {
		server.RegisterRoute("/ok", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, r.Proto) })
	})
	listener, err := server.listen()
	require.NoError(t, err)
	go server.httpServer.Serve(listener)
	defer server.Stop()

	port := listener.Addr().(*net.TCPAddr).Port
	client := &http.Client{Transport: &http.Transport{
		TLSClientConfig:   &tls.Config{RootCAs: certificatePool},
		ForceAttemptHTTP2: true,
	}}
	response, err := client.Get(fmt.Sprintf("https://localhost:%d/ok", port))
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, "HTTP/2.0", string(body))

	// Go's TLS server answers a plaintext request with a 400.
	plaintextResponse, err := http.Get(fmt.Sprintf("http://localhost:%d/ok", port))
	require.NoError(t, err)
	defer plaintextResponse.Body.Close()
	require.Equal(t, http.StatusBadRequest, plaintextResponse.StatusCode)
}

func TestServeTLSWithoutKeyPair(t *testing.T) {
	directory := t.TempDir()
	certsOpts := &certs.Opts{
		ServerCertFile: filepath.Join(directory, "tls.crt"),
		ServerKeyFile:  filepath.Join(directory, "tls.key"),
	}
	server := NewServer(&Opts{TLS: true}, certsOpts, "test", func(server *Server) {})
	_, err := server.listen()
	require.ErrorContains(t, err, "loading server TLS config")
}

func TestServeUnencryptedHTTP2(t *testing.T) {
	server := NewServer(&Opts{GracefulStopTimeout: 5}, nil, "test", func(server *Server) {
		server.RegisterRoute("/proto", func(responseWriter http.ResponseWriter, request *http.Request) {
			_, _ = fmt.Fprint(responseWriter, request.Proto)
		})
	})
	listener, err := server.listen()
	require.NoError(t, err)
	go server.httpServer.Serve(listener)
	defer server.Stop()

	serverURL := fmt.Sprintf("http://%s/proto", listener.Addr().String())

	// Prior-knowledge h2c client speaks HTTP/2.0.
	h2cProtocols := new(http.Protocols)
	h2cProtocols.SetUnencryptedHTTP2(true)
	h2cClient := &http.Client{Transport: &http.Transport{Protocols: h2cProtocols}}
	h2cResponse, err := h2cClient.Get(serverURL)
	require.NoError(t, err)
	defer h2cResponse.Body.Close()
	h2cBody, err := io.ReadAll(h2cResponse.Body)
	require.NoError(t, err)
	require.Equal(t, "HTTP/2.0", string(h2cBody))

	// Plain HTTP/1.1 client continues speaking HTTP/1.1 on the same port.
	http1Response, err := http.Get(serverURL)
	require.NoError(t, err)
	defer http1Response.Body.Close()
	http1Body, err := io.ReadAll(http1Response.Body)
	require.NoError(t, err)
	require.Equal(t, "HTTP/1.1", string(http1Body))
}
