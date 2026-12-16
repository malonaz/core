package grpc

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

type testCertificateAuthority struct {
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
	pem         []byte
}

func newTestCertificateAuthority(t *testing.T, name string) *testCertificateAuthority {
	t.Helper()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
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
	return &testCertificateAuthority{
		certificate: certificate,
		key:         key,
		pem:         pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

// startTLSHealthServer serves health checks on 127.0.0.1 with a certificate signed by the authority.
func startTLSHealthServer(t *testing.T, authority *testCertificateAuthority, template *x509.Certificate) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.CreateCertificate(rand.Reader, template, authority.certificate, &key.PublicKey, authority.key)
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

func checkHealth(t *testing.T, address string, transportCredentials credentials.TransportCredentials) error {
	t.Helper()
	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(transportCredentials))
	require.NoError(t, err)
	defer connection.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	healthCheckRequest := &healthpb.HealthCheckRequest{}
	_, err = healthpb.NewHealthClient(connection).Check(ctx, healthCheckRequest)
	return err
}

func TestClientTransportCredentials(t *testing.T) {
	directory := t.TempDir()
	caFile := filepath.Join(directory, "ca.crt")
	authority1 := newTestCertificateAuthority(t, "ca1")
	authority2 := newTestCertificateAuthority(t, "ca2")
	require.NoError(t, os.WriteFile(caFile, authority1.pem, 0o600))

	newServerTemplate := func(dnsNames []string, ipAddresses []net.IP) *x509.Certificate {
		return &x509.Certificate{
			SerialNumber: big.NewInt(2),
			DNSNames:     dnsNames,
			IPAddresses:  ipAddresses,
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}
	}
	loopback := []net.IP{net.IPv4(127, 0, 0, 1)}
	server1Address := startTLSHealthServer(t, authority1, newServerTemplate(nil, loopback))
	otherServiceAddress := startTLSHealthServer(t, authority1, newServerTemplate([]string{"some-other-service.evil"}, nil))
	server2Address := startTLSHealthServer(t, authority2, newServerTemplate(nil, loopback))

	transportCredentials, err := NewClientTransportCredentials(&certs.Opts{CAFile: caFile}, "")
	require.NoError(t, err)

	require.NoError(t, checkHealth(t, server1Address, transportCredentials))
	require.ErrorContains(t, checkHealth(t, server2Address, transportCredentials), "certificate signed by unknown authority")

	// Dialed by IP, a certificate signed by the trusted CA must still name that IP.
	require.ErrorContains(t, checkHealth(t, otherServiceAddress, transportCredentials), "doesn't contain any IP SANs")

	// The CA file is rotated without recreating the credentials.
	temporaryFile := filepath.Join(directory, "ca.crt.tmp")
	require.NoError(t, os.WriteFile(temporaryFile, authority2.pem, 0o600))
	require.NoError(t, os.Rename(temporaryFile, caFile))
	require.NoError(t, checkHealth(t, server2Address, transportCredentials))
	require.ErrorContains(t, checkHealth(t, server1Address, transportCredentials), "certificate signed by unknown authority")
}
