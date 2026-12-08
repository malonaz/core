package prometheus

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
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

// writeKeyPair writes a self-signed server key pair for localhost and returns the pool trusting it.
func writeKeyPair(t *testing.T, directory string) (*certs.Opts, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		DNSNames:              []string{"localhost"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA:                  true,
		BasicConstraintsValid: true,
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

func freePort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

// start serves the metrics and returns once they answer over client.
func start(t *testing.T, server *Server, client *http.Client, url string) {
	t.Helper()
	go server.Start(context.Background())
	t.Cleanup(func() { require.NoError(t, server.Stop(context.Background())) })
	require.Eventually(t, func() bool {
		response, err := client.Get(url)
		if err != nil {
			return false
		}
		response.Body.Close()
		return response.StatusCode == http.StatusOK
	}, 5*time.Second, 10*time.Millisecond)
}

func TestServeOverTLS(t *testing.T) {
	certsOpts, certificatePool := writeKeyPair(t, t.TempDir())
	opts := &Opts{Port: freePort(t), TLS: true}
	server, err := NewServer(opts, certsOpts)
	require.NoError(t, err)

	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: certificatePool}}}
	start(t, server, client, fmt.Sprintf("https://localhost:%d/metrics", opts.Port))

	// A plaintext scrape gets no metrics.
	response, err := http.Get(fmt.Sprintf("http://localhost:%d/metrics", opts.Port))
	require.NoError(t, err)
	defer response.Body.Close()
	require.Equal(t, http.StatusBadRequest, response.StatusCode)
}

func TestServeWithoutTLS(t *testing.T) {
	opts := &Opts{Port: freePort(t)}
	server, err := NewServer(opts, &certs.Opts{})
	require.NoError(t, err)
	start(t, server, http.DefaultClient, fmt.Sprintf("http://localhost:%d/metrics", opts.Port))
}

func TestNewServerFailsWithoutKeyPair(t *testing.T) {
	directory := t.TempDir()
	certsOpts := &certs.Opts{ServerCertFile: filepath.Join(directory, "tls.crt"), ServerKeyFile: filepath.Join(directory, "tls.key")}
	_, err := NewServer(&Opts{Port: freePort(t), TLS: true}, certsOpts)
	require.ErrorContains(t, err, "loading TLS config")
}

func TestNewServerFailsWithNilCertsOpts(t *testing.T) {
	_, err := NewServer(&Opts{Port: freePort(t), TLS: true}, nil)
	require.ErrorContains(t, err, "without certs options")
}

func TestNewServerDisabled(t *testing.T) {
	// Disabled metrics never read the key pair.
	server, err := NewServer(&Opts{Disable: true, TLS: true}, &certs.Opts{})
	require.NoError(t, err)
	server.Start(context.Background())
	require.NoError(t, server.Stop(context.Background()))
}
