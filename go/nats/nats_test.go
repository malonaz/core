package nats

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

	natsserver "github.com/nats-io/nats-server/v2/server"
	natstestserver "github.com/nats-io/nats-server/v2/test"
	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/go/certs"
)

func startTestServer(t *testing.T, configure func(*natsserver.Options)) (string, int) {
	t.Helper()
	options := natstestserver.DefaultTestOptions
	options.Port = -1
	if configure != nil {
		configure(&options)
	}
	server := natstestserver.RunServer(&options)
	t.Cleanup(server.Shutdown)
	return options.Host, server.Addr().(*net.TCPAddr).Port
}

func generateTestTLS(t *testing.T) (string, *tls.Config) {
	t.Helper()
	directory := t.TempDir()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-nats-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(directory, "ca.crt")
	require.NoError(t, os.WriteFile(caFile, caPEM, 0o600))

	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, caTemplate, &serverKey.PublicKey, caKey)
	require.NoError(t, err)
	serverCertPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER})
	serverKeyDER, err := x509.MarshalECPrivateKey(serverKey)
	require.NoError(t, err)
	serverKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: serverKeyDER})

	serverCert, err := tls.X509KeyPair(serverCertPEM, serverKeyPEM)
	require.NoError(t, err)

	serverTLSConfig := &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		MinVersion:   tls.VersionTLS12,
	}
	return caFile, serverTLSConfig
}

func TestClientAuthUserPassword(t *testing.T) {
	host, port := startTestServer(t, func(options *natsserver.Options) {
		options.Username = "onikisu"
		options.Password = "super-secret"
	})

	t.Run("valid credentials succeed", func(t *testing.T) {
		client, err := NewClient(&Opts{
			Host:           host,
			Port:           port,
			User:           "onikisu",
			Password:       "super-secret",
			TotalWait:      2 * time.Second,
			ReconnectDelay: 100 * time.Millisecond,
		}, nil)
		require.NoError(t, err)
		require.NoError(t, client.Start(context.Background()))
		t.Cleanup(client.Close)
		require.NoError(t, client.Flush())
	})

	t.Run("wrong password fails", func(t *testing.T) {
		client, err := NewClient(&Opts{
			Host:           host,
			Port:           port,
			User:           "onikisu",
			Password:       "wrong-password",
			TotalWait:      200 * time.Millisecond,
			ReconnectDelay: 100 * time.Millisecond,
		}, nil)
		require.NoError(t, err)
		require.NoError(t, client.Start(context.Background()))
		t.Cleanup(client.Close)
		require.False(t, client.IsConnected())
		require.Error(t, client.FlushTimeout(300*time.Millisecond))
		require.ErrorContains(t, client.LastError(), "Authorization Violation")
	})

	t.Run("missing credentials fail", func(t *testing.T) {
		client, err := NewClient(&Opts{
			Host:           host,
			Port:           port,
			TotalWait:      200 * time.Millisecond,
			ReconnectDelay: 100 * time.Millisecond,
		}, nil)
		require.NoError(t, err)
		require.NoError(t, client.Start(context.Background()))
		t.Cleanup(client.Close)
		require.False(t, client.IsConnected())
		require.Error(t, client.FlushTimeout(300*time.Millisecond))
		require.ErrorContains(t, client.LastError(), "Authorization Violation")
	})
}

func TestClientAuthToken(t *testing.T) {
	host, port := startTestServer(t, func(options *natsserver.Options) {
		options.Authorization = "secret-token"
	})

	t.Run("valid token succeeds", func(t *testing.T) {
		client, err := NewClient(&Opts{
			Host:           host,
			Port:           port,
			Token:          "secret-token",
			TotalWait:      2 * time.Second,
			ReconnectDelay: 100 * time.Millisecond,
		}, nil)
		require.NoError(t, err)
		require.NoError(t, client.Start(context.Background()))
		t.Cleanup(client.Close)
		require.NoError(t, client.Flush())
	})

	t.Run("wrong token fails", func(t *testing.T) {
		client, err := NewClient(&Opts{
			Host:           host,
			Port:           port,
			Token:          "wrong-token",
			TotalWait:      200 * time.Millisecond,
			ReconnectDelay: 100 * time.Millisecond,
		}, nil)
		require.NoError(t, err)
		require.NoError(t, client.Start(context.Background()))
		t.Cleanup(client.Close)
		require.False(t, client.IsConnected())
		require.Error(t, client.FlushTimeout(300*time.Millisecond))
		require.ErrorContains(t, client.LastError(), "Authorization Violation")
	})

	t.Run("missing token fails", func(t *testing.T) {
		client, err := NewClient(&Opts{
			Host:           host,
			Port:           port,
			TotalWait:      200 * time.Millisecond,
			ReconnectDelay: 100 * time.Millisecond,
		}, nil)
		require.NoError(t, err)
		require.NoError(t, client.Start(context.Background()))
		t.Cleanup(client.Close)
		require.False(t, client.IsConnected())
		require.Error(t, client.FlushTimeout(300*time.Millisecond))
		require.ErrorContains(t, client.LastError(), "Authorization Violation")
	})

	t.Run("both token and user/password rejected", func(t *testing.T) {
		client, err := NewClient(&Opts{
			Host:           host,
			Port:           port,
			User:           "onikisu",
			Password:       "super-secret",
			Token:          "secret-token",
			TotalWait:      2 * time.Second,
			ReconnectDelay: 100 * time.Millisecond,
		}, nil)
		require.ErrorContains(t, err, "cannot both be set")
		require.Nil(t, client)
	})

	t.Run("password without user rejected", func(t *testing.T) {
		client, err := NewClient(&Opts{
			Host:     host,
			Port:     port,
			Password: "super-secret",
		}, nil)
		require.ErrorContains(t, err, "password set without user")
		require.Nil(t, client)
	})
}

func TestClientTLS(t *testing.T) {
	caFile, serverTLSConfig := generateTestTLS(t)
	untrustedCAFile, _ := generateTestTLS(t)

	host, port := startTestServer(t, func(options *natsserver.Options) {
		options.TLSConfig = serverTLSConfig
		options.TLS = true
	})

	t.Run("trusted custom CA succeeds", func(t *testing.T) {
		client, err := NewClient(&Opts{
			Host:           host,
			Port:           port,
			TLS:            true,
			TotalWait:      2 * time.Second,
			ReconnectDelay: 100 * time.Millisecond,
		}, &certs.Opts{CAFile: caFile})
		require.NoError(t, err)
		require.NoError(t, client.Start(context.Background()))
		t.Cleanup(client.Close)
		require.NoError(t, client.Flush())
	})

	t.Run("untrusted CA fails", func(t *testing.T) {
		client, err := NewClient(&Opts{
			Host:           host,
			Port:           port,
			TLS:            true,
			TotalWait:      200 * time.Millisecond,
			ReconnectDelay: 100 * time.Millisecond,
		}, &certs.Opts{CAFile: untrustedCAFile})
		require.NoError(t, err)
		require.NoError(t, client.Start(context.Background()))
		t.Cleanup(client.Close)
		require.False(t, client.IsConnected())
		require.Error(t, client.FlushTimeout(300*time.Millisecond))
		require.Eventually(t, client.IsClosed, 2*time.Second, 20*time.Millisecond)
	})

	t.Run("missing CA file fails", func(t *testing.T) {
		client, err := NewClient(&Opts{
			Host:           host,
			Port:           port,
			TLS:            true,
			TotalWait:      2 * time.Second,
			ReconnectDelay: 100 * time.Millisecond,
		}, &certs.Opts{CAFile: filepath.Join(t.TempDir(), "does-not-exist.crt")})
		require.ErrorContains(t, err, "no such file or directory")
		require.Nil(t, client)
	})

	t.Run("invalid PEM CA file fails", func(t *testing.T) {
		badCAFile := filepath.Join(t.TempDir(), "bad.crt")
		require.NoError(t, os.WriteFile(badCAFile, []byte("not-a-pem"), 0o600))
		client, err := NewClient(&Opts{
			Host:           host,
			Port:           port,
			TLS:            true,
			TotalWait:      2 * time.Second,
			ReconnectDelay: 100 * time.Millisecond,
		}, &certs.Opts{CAFile: badCAFile})
		require.ErrorContains(t, err, "no CA certificates in CA file")
		require.Nil(t, client)
	})
}

func TestClientTLSReloadsCAFile(t *testing.T) {
	trustedCAFile, serverTLSConfig := generateTestTLS(t)
	untrustedCAFile, _ := generateTestTLS(t)
	host, port := startTestServer(t, func(options *natsserver.Options) {
		options.TLSConfig = serverTLSConfig
		options.TLS = true
	})

	caFile := filepath.Join(t.TempDir(), "ca.crt")
	writeFile := func(sourceFile string) {
		bytes, err := os.ReadFile(sourceFile)
		require.NoError(t, err)
		temporaryFile := caFile + ".tmp"
		require.NoError(t, os.WriteFile(temporaryFile, bytes, 0o600))
		require.NoError(t, os.Rename(temporaryFile, caFile))
	}
	writeFile(untrustedCAFile)

	client, err := NewClient(&Opts{
		Host:           host,
		Port:           port,
		TLS:            true,
		TotalWait:      10 * time.Second,
		ReconnectDelay: 100 * time.Millisecond,
	}, &certs.Opts{CAFile: caFile})
	require.NoError(t, err)
	require.NoError(t, client.Start(context.Background()))
	t.Cleanup(client.Close)
	require.Error(t, client.FlushTimeout(300*time.Millisecond))

	// The client keeps retrying and trusts the rotated CA file without being recreated.
	writeFile(trustedCAFile)
	require.Eventually(t, client.IsConnected, 5*time.Second, 50*time.Millisecond)
	require.NoError(t, client.Flush())
}

func TestClientTLSHandshakeFirstWithAuth(t *testing.T) {
	caFile, serverTLSConfig := generateTestTLS(t)

	host, port := startTestServer(t, func(options *natsserver.Options) {
		options.TLSConfig = serverTLSConfig
		options.TLS = true
		options.TLSHandshakeFirst = true
		options.Username = "onikisu"
		options.Password = "super-secret"
	})

	client, err := NewClient(&Opts{
		Host:              host,
		Port:              port,
		User:              "onikisu",
		Password:          "super-secret",
		TLSHandshakeFirst: true,
		TotalWait:         2 * time.Second,
		ReconnectDelay:    100 * time.Millisecond,
	}, &certs.Opts{CAFile: caFile})
	require.NoError(t, err)
	require.NoError(t, client.Start(context.Background()))
	t.Cleanup(client.Close)
	require.NoError(t, client.Flush())
}
