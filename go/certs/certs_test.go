package certs

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// writeCertificate writes a key pair signed by parent (self-signed when nil) and returns it.
func writeCertificate(t *testing.T, directory, name string, template *x509.Certificate, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	certificate, key, certPEM, keyPEM := generateCertificate(t, template, parent, parentKey)
	writeFileAtomic(t, filepath.Join(directory, name+".crt"), certPEM)
	writeFileAtomic(t, filepath.Join(directory, name+".key"), keyPEM)
	return certificate, key
}

func generateCertificate(t *testing.T, template *x509.Certificate, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (*x509.Certificate, *ecdsa.PrivateKey, []byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	if parent == nil {
		parent, parentKey = template, key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, parentKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	certificate, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return certificate, key, certPEM, keyPEM
}

func writeFileAtomic(t *testing.T, path string, data []byte) {
	t.Helper()
	temporaryFile, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	require.NoError(t, err)
	temporaryPath := temporaryFile.Name()
	_, err = temporaryFile.Write(data)
	require.NoError(t, err)
	require.NoError(t, temporaryFile.Close())
	require.NoError(t, os.Chmod(temporaryPath, 0o600))
	require.NoError(t, os.Rename(temporaryPath, path))
}

func writeCA(t *testing.T, directory, name string, notAfter time.Time) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	return writeCertificate(t, directory, name, &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              notAfter,
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}, nil, nil)
}

func startTLSServer(t *testing.T, serverConfig *tls.Config) string {
	t.Helper()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", serverConfig)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = listener.Close()
	})
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_ = conn.(*tls.Conn).Handshake()
			}(connection)
		}
	}()
	return listener.Addr().String()
}

func dialPeerCertificate(t *testing.T, address string, clientConfig *tls.Config, serverName string) (*x509.Certificate, error) {
	t.Helper()
	clonedConfig := clientConfig.Clone()
	clonedConfig.ServerName = serverName
	connection, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", address, clonedConfig)
	if err != nil {
		return nil, err
	}
	defer connection.Close()
	state := connection.ConnectionState()
	require.NotEmpty(t, state.PeerCertificates)
	return state.PeerCertificates[0], nil
}

func getExpiryGaugeValue(t *testing.T, file, role string) float64 {
	t.Helper()
	metricFamilies, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range metricFamilies {
		if family.GetName() != "certs_not_after_timestamp_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			var matchedFile, matchedRole bool
			for _, label := range metric.GetLabel() {
				if label.GetName() == "file" && label.GetValue() == file {
					matchedFile = true
				}
				if label.GetName() == "role" && label.GetValue() == role {
					matchedRole = true
				}
			}
			if matchedFile && matchedRole {
				return metric.GetGauge().GetValue()
			}
		}
	}
	t.Fatalf("metric certs_not_after_timestamp_seconds not found for file=%q role=%q", file, role)
	return 0
}

// handshake dials a server using the directory's server key pair as serverName.
func handshake(t *testing.T, opts Opts, serverName string) error {
	t.Helper()
	serverConfig, err := opts.ServerTLSConfig()
	require.NoError(t, err)
	address := startTLSServer(t, serverConfig)

	clientConfig, err := opts.ClientTLSConfig()
	require.NoError(t, err)
	_, err = dialPeerCertificate(t, address, clientConfig, serverName)
	return err
}

func TestClientVerifiesServer(t *testing.T) {
	directory := t.TempDir()
	notAfter := time.Now().Add(time.Hour).Truncate(time.Second)
	ca, caKey := writeCA(t, directory, "ca", notAfter)
	writeCA(t, directory, "other-ca", notAfter)
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "server"},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	writeCertificate(t, directory, "server", leaf, ca, caKey)
	opts := Opts{
		CAFile:         filepath.Join(directory, "ca.crt"),
		ServerCertFile: filepath.Join(directory, "server.crt"),
		ServerKeyFile:  filepath.Join(directory, "server.key"),
	}

	require.NoError(t, handshake(t, opts, "localhost"))

	// The certificate does not name the host.
	require.ErrorContains(t, handshake(t, opts, "user-service.default.svc"), "certificate is valid for localhost, not user-service.default.svc")

	// The certificate is not signed by the trusted CA.
	opts.CAFile = filepath.Join(directory, "other-ca.crt")
	require.ErrorContains(t, handshake(t, opts, "localhost"), "certificate signed by unknown authority")

	// Without a CA file only the system roots are trusted.
	opts.CAFile = ""
	require.ErrorContains(t, handshake(t, opts, "localhost"), "certificate signed by unknown authority")

	// A CA file that cannot be read fails the config rather than falling back to the system roots.
	opts.CAFile = filepath.Join(directory, "missing.crt")
	_, err := opts.ClientTLSConfig()
	require.ErrorContains(t, err, "no such file or directory")
}

func TestClientVerifiesServerDialedByIP(t *testing.T) {
	directory := t.TempDir()
	notAfter := time.Now().Add(time.Hour)
	ca, caKey := writeCA(t, directory, "ca", notAfter)
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "some-other-service.evil"},
		DNSNames:     []string{"some-other-service.evil"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	writeCertificate(t, directory, "server", leaf, ca, caKey)
	opts := Opts{
		CAFile:         filepath.Join(directory, "ca.crt"),
		ServerCertFile: filepath.Join(directory, "server.crt"),
		ServerKeyFile:  filepath.Join(directory, "server.key"),
	}

	// No server name: the client verifies the dialed IP, which the certificate does not name.
	require.ErrorContains(t, handshake(t, opts, ""), "cannot validate certificate for 127.0.0.1 because it doesn't contain any IP SANs")
}

func TestServerCertificateLiveReload(t *testing.T) {
	directory := t.TempDir()
	now := time.Now().Truncate(time.Second)
	ca, caKey := writeCA(t, directory, "ca", now.Add(48*time.Hour))

	notAfterV1 := now.Add(24 * time.Hour)
	writeCertificate(t, directory, "server", &x509.Certificate{
		SerialNumber: big.NewInt(10),
		Subject:      pkix.Name{CommonName: "server-v1"},
		DNSNames:     []string{"localhost"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     notAfterV1,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, ca, caKey)

	opts := Opts{
		CAFile:         filepath.Join(directory, "ca.crt"),
		ServerCertFile: filepath.Join(directory, "server.crt"),
		ServerKeyFile:  filepath.Join(directory, "server.key"),
	}
	serverConfig, err := opts.ServerTLSConfig()
	require.NoError(t, err)
	clientConfig, err := opts.ClientTLSConfig()
	require.NoError(t, err)
	address := startTLSServer(t, serverConfig)

	peerCertificate, err := dialPeerCertificate(t, address, clientConfig, "localhost")
	require.NoError(t, err)
	require.Equal(t, int64(10), peerCertificate.SerialNumber.Int64())
	require.Equal(t, "server-v1", peerCertificate.Subject.CommonName)
	require.Equal(t, float64(notAfterV1.Unix()), getExpiryGaugeValue(t, opts.ServerCertFile, metricRoleServer))

	// Mid-write: certificate updated before key. Server must keep serving v1.
	notAfterV2 := now.Add(72 * time.Hour)
	_, _, certV2PEM, keyV2PEM := generateCertificate(t, &x509.Certificate{
		SerialNumber: big.NewInt(20),
		Subject:      pkix.Name{CommonName: "server-v2"},
		DNSNames:     []string{"localhost"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     notAfterV2,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, ca, caKey)
	writeFileAtomic(t, opts.ServerCertFile, certV2PEM)

	peerCertificate, err = dialPeerCertificate(t, address, clientConfig, "localhost")
	require.NoError(t, err)
	require.Equal(t, int64(10), peerCertificate.SerialNumber.Int64())
	require.Equal(t, float64(notAfterV1.Unix()), getExpiryGaugeValue(t, opts.ServerCertFile, metricRoleServer))

	// Complete rotation: key matches new cert. Same server serves v2 without restart.
	writeFileAtomic(t, opts.ServerKeyFile, keyV2PEM)

	peerCertificate, err = dialPeerCertificate(t, address, clientConfig, "localhost")
	require.NoError(t, err)
	require.Equal(t, int64(20), peerCertificate.SerialNumber.Int64())
	require.Equal(t, "server-v2", peerCertificate.Subject.CommonName)
	require.Equal(t, float64(notAfterV2.Unix()), getExpiryGaugeValue(t, opts.ServerCertFile, metricRoleServer))
}

func TestCABundleLiveReload(t *testing.T) {
	directory := t.TempDir()
	now := time.Now().Truncate(time.Second)

	ca1NotAfter := now.Add(24 * time.Hour)
	ca1, ca1Key := writeCA(t, directory, "ca1", ca1NotAfter)
	ca2NotAfter := now.Add(72 * time.Hour)
	ca2, ca2Key := writeCA(t, directory, "ca2", ca2NotAfter)

	writeCertificate(t, directory, "server1", &x509.Certificate{
		SerialNumber: big.NewInt(101),
		Subject:      pkix.Name{CommonName: "server1"},
		DNSNames:     []string{"localhost"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(12 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, ca1, ca1Key)

	writeCertificate(t, directory, "server2", &x509.Certificate{
		SerialNumber: big.NewInt(102),
		Subject:      pkix.Name{CommonName: "server2"},
		DNSNames:     []string{"localhost"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(12 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, ca2, ca2Key)

	writeCertificate(t, directory, "server2-expired", &x509.Certificate{
		SerialNumber: big.NewInt(103),
		Subject:      pkix.Name{CommonName: "server2-expired"},
		DNSNames:     []string{"localhost"},
		NotBefore:    now.Add(-2 * time.Hour),
		NotAfter:     now.Add(-time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, ca2, ca2Key)

	writeCertificate(t, directory, "server2-wrong-eku", &x509.Certificate{
		SerialNumber: big.NewInt(104),
		Subject:      pkix.Name{CommonName: "server2-wrong-eku"},
		DNSNames:     []string{"localhost"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(12 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}, ca2, ca2Key)

	caFile := filepath.Join(directory, "active-ca.crt")
	ca1Bytes, err := os.ReadFile(filepath.Join(directory, "ca1.crt"))
	require.NoError(t, err)
	ca2Bytes, err := os.ReadFile(filepath.Join(directory, "ca2.crt"))
	require.NoError(t, err)
	writeFileAtomic(t, caFile, ca1Bytes)

	server1Config, err := Opts{
		ServerCertFile: filepath.Join(directory, "server1.crt"),
		ServerKeyFile:  filepath.Join(directory, "server1.key"),
	}.ServerTLSConfig()
	require.NoError(t, err)
	server1Address := startTLSServer(t, server1Config)

	server2Config, err := Opts{
		ServerCertFile: filepath.Join(directory, "server2.crt"),
		ServerKeyFile:  filepath.Join(directory, "server2.key"),
	}.ServerTLSConfig()
	require.NoError(t, err)
	server2Address := startTLSServer(t, server2Config)

	expiredServerConfig, err := Opts{
		ServerCertFile: filepath.Join(directory, "server2-expired.crt"),
		ServerKeyFile:  filepath.Join(directory, "server2-expired.key"),
	}.ServerTLSConfig()
	require.NoError(t, err)
	expiredServerAddress := startTLSServer(t, expiredServerConfig)

	wrongEKUServerConfig, err := Opts{
		ServerCertFile: filepath.Join(directory, "server2-wrong-eku.crt"),
		ServerKeyFile:  filepath.Join(directory, "server2-wrong-eku.key"),
	}.ServerTLSConfig()
	require.NoError(t, err)
	wrongEKUServerAddress := startTLSServer(t, wrongEKUServerConfig)

	rootCAs, err := Opts{CAFile: caFile}.RootCAs()
	require.NoError(t, err)
	require.Equal(t, float64(ca1NotAfter.Unix()), getExpiryGaugeValue(t, caFile, metricRoleCA))
	dial := func(address, serverName string) error {
		_, err := dialPeerCertificate(t, address, &tls.Config{RootCAs: rootCAs()}, serverName)
		return err
	}

	// Initially trusts ca1 only.
	require.NoError(t, dial(server1Address, "localhost"))
	require.ErrorContains(t, dial(server2Address, "localhost"), "certificate signed by unknown authority")

	// Corrupted CA file keeps last good CA pool.
	writeFileAtomic(t, caFile, []byte("not a pem"))
	require.NoError(t, dial(server1Address, "localhost"))
	require.Equal(t, float64(ca1NotAfter.Unix()), getExpiryGaugeValue(t, caFile, metricRoleCA))

	// Rotate CA bundle to ca2 without recreating the getter.
	writeFileAtomic(t, caFile, ca2Bytes)
	require.NoError(t, dial(server2Address, "localhost"))
	require.Equal(t, float64(ca2NotAfter.Unix()), getExpiryGaugeValue(t, caFile, metricRoleCA))

	// Old CA is no longer trusted after rotation.
	require.ErrorContains(t, dial(server1Address, "localhost"), "certificate signed by unknown authority")

	// Hostname, expiry, and EKU verification remain enforced after reload.
	require.ErrorContains(t, dial(server2Address, "wrong.example.com"), "certificate is valid for localhost, not wrong.example.com")
	require.ErrorContains(t, dial(expiredServerAddress, "localhost"), "certificate has expired")
	require.ErrorContains(t, dial(wrongEKUServerAddress, "localhost"), "incompatible key usage")
}

func TestIntermediateChainVerification(t *testing.T) {
	directory := t.TempDir()
	now := time.Now().Truncate(time.Second)

	rootCA, rootKey := writeCA(t, directory, "root-ca", now.Add(48*time.Hour))
	intermediateCA, intermediateKey, intermediatePEM, _ := generateCertificate(t, &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "intermediate-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}, rootCA, rootKey)
	_, _, leafPEM, leafKeyPEM := generateCertificate(t, &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "leaf"},
		DNSNames:     []string{"localhost"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(12 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, intermediateCA, intermediateKey)

	chainFile := filepath.Join(directory, "server-chain.crt")
	keyFile := filepath.Join(directory, "server-chain.key")
	writeFileAtomic(t, chainFile, append(leafPEM, intermediatePEM...))
	writeFileAtomic(t, keyFile, leafKeyPEM)

	opts := Opts{
		CAFile:         filepath.Join(directory, "root-ca.crt"),
		ServerCertFile: chainFile,
		ServerKeyFile:  keyFile,
	}
	require.NoError(t, handshake(t, opts, "localhost"))
}

func TestStartupValidation(t *testing.T) {
	directory := t.TempDir()

	_, err := Opts{}.ServerTLSConfig()
	require.ErrorContains(t, err, "server certificate or key filename is empty")

	_, err = Opts{
		ServerCertFile: filepath.Join(directory, "missing.crt"),
		ServerKeyFile:  filepath.Join(directory, "missing.key"),
	}.ServerTLSConfig()
	require.Error(t, err)

	emptyCA := filepath.Join(directory, "empty-ca.crt")
	writeFileAtomic(t, emptyCA, []byte("not a certificate"))
	_, err = Opts{CAFile: emptyCA}.ClientTLSConfig()
	require.ErrorContains(t, err, "no CA certificates in CA file")
}

func TestReloaderKeepsLastGoodValue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "value")
	writeFileAtomic(t, path, []byte("v1"))
	load := func() (string, error) {
		bytes, err := os.ReadFile(path)
		if err != nil {
			return "", err
		}
		if len(bytes) == 0 {
			return "", errors.New("empty file")
		}
		return string(bytes), nil
	}
	reloader, err := newReloader(load, path)
	require.NoError(t, err)
	require.Equal(t, "v1", reloader.get())

	// A missing file keeps the last good value and marks the reloader as failing.
	require.NoError(t, os.Remove(path))
	require.Equal(t, "v1", reloader.get())
	require.True(t, reloader.failing)

	// A file that fails to load does too.
	writeFileAtomic(t, path, nil)
	require.Equal(t, "v1", reloader.get())
	require.True(t, reloader.failing)

	writeFileAtomic(t, path, []byte("v2"))
	require.Equal(t, "v2", reloader.get())
	require.False(t, reloader.failing)
}
