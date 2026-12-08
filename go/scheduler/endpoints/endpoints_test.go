package endpoints

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/malonaz/core/go/certs"
)

// writeTestCertificateAuthority writes a self-signed CA to caFile and returns its certificate and key.
func writeTestCertificateAuthority(t *testing.T, caFile string) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	certificate, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	return certificate, key
}

// startTLSHealthServer serves health checks on 127.0.0.1 with a certificate signed by the CA.
func startTLSHealthServer(t *testing.T, caCertificate *x509.Certificate, caKey *ecdsa.PrivateKey) string {
	t.Helper()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.CreateCertificate(rand.Reader, template, caCertificate, &key.PublicKey, caKey)
	require.NoError(t, err)
	tlsConfig := &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsConfig)))
	healthpb.RegisterHealthServer(server, health.NewServer())
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

// checkHealth acquires the endpoint from the pool and calls it.
func checkHealth(t *testing.T, pool *Pool, url string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, err := pool.Acquire(ctx, url)
	require.NoError(t, err)
	healthCheckRequest := &healthpb.HealthCheckRequest{}
	_, err = healthpb.NewHealthClient(connection.Get()).Check(ctx, healthCheckRequest)
	return err
}

func TestPoolVerifiesEndpointsAgainstCAFile(t *testing.T) {
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	caCertificate, caKey := writeTestCertificateAuthority(t, caFile)
	url := "https://" + startTLSHealthServer(t, caCertificate, caKey)

	pool := NewPool(&certs.Opts{CAFile: caFile})
	t.Cleanup(pool.Close)
	require.NoError(t, checkHealth(t, pool, url))

	// Without the CA file, only the system roots are trusted.
	systemRootsPool := NewPool(nil)
	t.Cleanup(systemRootsPool.Close)
	require.ErrorContains(t, checkHealth(t, systemRootsPool, url), "certificate signed by unknown authority")
}
