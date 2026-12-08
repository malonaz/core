package certs

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	metricRoleServer = "server"
	metricRoleCA     = "ca"
)

var certificateNotAfterTimestampSeconds = promauto.NewGaugeVec(
	prometheus.GaugeOpts{
		Namespace: "certs",
		Name:      "not_after_timestamp_seconds",
		Help:      "Unix timestamp of the earliest certificate NotAfter expiration.",
	},
	[]string{"file", "role"},
)

// Opts holds options for certificates.
type Opts struct {
	CAFile         string `long:"ca_file"          env:"CA_FILE"                               description:"Path to a CA cert file clients trust on top of the system roots."`
	ServerCertFile string `long:"server_cert_file" env:"SERVER_CERT_FILE" default:"server.crt" description:"Path to the server certificate .pem file."`
	ServerKeyFile  string `long:"server_key_file"  env:"SERVER_KEY_FILE"  default:"server.key" description:"Path to the server key .pem file."`
}

// ClientTLSConfig verifies servers against the system roots and CAFile, if set: one binary can dial
// both in-cluster servers on a private CA and public endpoints. When CAFile is set, updates to the
// file are picked up on subsequent handshakes.
func (c Opts) ClientTLSConfig() (*tls.Config, error) {
	if c.CAFile == "" {
		certificatePool, err := x509.SystemCertPool()
		if err != nil {
			return nil, fmt.Errorf("loading system cert pool: %w", err)
		}
		return &tls.Config{RootCAs: certificatePool}, nil
	}

	reloader, err := newCAPoolReloader(c.CAFile)
	if err != nil {
		return nil, err
	}
	// InsecureSkipVerify disables stdlib's static RootCAs check so VerifyConnection can verify
	// against the live-reloaded pool with full hostname, chain, and EKU validation.
	return &tls.Config{
		InsecureSkipVerify: true, //nolint:gosec
		VerifyConnection:   reloader.verifyConnection,
	}, nil
}

// ServerTLSConfig serves the server key pair, reloading when the files change on disk.
// Callers are identified by the authentication interceptor, not client certificates.
func (c Opts) ServerTLSConfig() (*tls.Config, error) {
	if c.ServerCertFile == "" || c.ServerKeyFile == "" {
		return nil, errors.New("server certificate or key filename is empty")
	}
	reloader, err := newServerCertificateReloader(c.ServerCertFile, c.ServerKeyFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{GetCertificate: reloader.getCertificate}, nil
}

type fileStamp struct {
	info    os.FileInfo
	modTime time.Time
	size    int64
}

func statFile(path string) (fileStamp, error) {
	info, err := os.Stat(path)
	if err != nil {
		return fileStamp{}, err
	}
	return fileStamp{
		info:    info,
		modTime: info.ModTime(),
		size:    info.Size(),
	}, nil
}

func (s fileStamp) changed(other fileStamp) bool {
	return !os.SameFile(s.info, other.info) || !s.modTime.Equal(other.modTime) || s.size != other.size
}

type serverCertificateReloader struct {
	certificateFile string
	keyFile         string

	mutex            sync.RWMutex
	certificate      *tls.Certificate
	certificateStamp fileStamp
	keyStamp         fileStamp
}

func newServerCertificateReloader(certificateFile, keyFile string) (*serverCertificateReloader, error) {
	certificateStamp, err := statFile(certificateFile)
	if err != nil {
		return nil, fmt.Errorf("stat server certificate file: %w", err)
	}
	keyStamp, err := statFile(keyFile)
	if err != nil {
		return nil, fmt.Errorf("stat server key file: %w", err)
	}
	certificate, earliestNotAfter, err := loadServerKeyPair(certificateFile, keyFile)
	if err != nil {
		return nil, err
	}
	certificateNotAfterTimestampSeconds.WithLabelValues(certificateFile, metricRoleServer).Set(float64(earliestNotAfter.Unix()))

	return &serverCertificateReloader{
		certificateFile:  certificateFile,
		keyFile:          keyFile,
		certificate:      certificate,
		certificateStamp: certificateStamp,
		keyStamp:         keyStamp,
	}, nil
}

func (r *serverCertificateReloader) getCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	certificateStamp, certErr := statFile(r.certificateFile)
	keyStamp, keyErr := statFile(r.keyFile)
	if certErr != nil || keyErr != nil {
		slog.Warn("statting server certificate files for reload",
			"certificate_file", r.certificateFile,
			"key_file", r.keyFile,
			"certificate_error", certErr,
			"key_error", keyErr,
		)
		r.mutex.RLock()
		certificate := r.certificate
		r.mutex.RUnlock()
		return certificate, nil
	}

	r.mutex.RLock()
	unchanged := !r.certificateStamp.changed(certificateStamp) && !r.keyStamp.changed(keyStamp)
	certificate := r.certificate
	r.mutex.RUnlock()
	if unchanged {
		return certificate, nil
	}

	r.mutex.Lock()
	defer r.mutex.Unlock()

	certificateStamp, certErr = statFile(r.certificateFile)
	keyStamp, keyErr = statFile(r.keyFile)
	if certErr != nil || keyErr != nil {
		slog.Warn("statting server certificate files for reload",
			"certificate_file", r.certificateFile,
			"key_file", r.keyFile,
			"certificate_error", certErr,
			"key_error", keyErr,
		)
		return r.certificate, nil
	}
	if !r.certificateStamp.changed(certificateStamp) && !r.keyStamp.changed(keyStamp) {
		return r.certificate, nil
	}

	reloaded, earliestNotAfter, err := loadServerKeyPair(r.certificateFile, r.keyFile)
	if err != nil {
		slog.Warn("reloading server key pair, keeping previous certificate",
			"certificate_file", r.certificateFile,
			"key_file", r.keyFile,
			"error", err,
		)
		return r.certificate, nil
	}

	r.certificate = reloaded
	r.certificateStamp = certificateStamp
	r.keyStamp = keyStamp
	certificateNotAfterTimestampSeconds.WithLabelValues(r.certificateFile, metricRoleServer).Set(float64(earliestNotAfter.Unix()))
	return r.certificate, nil
}

func loadServerKeyPair(certificateFile, keyFile string) (*tls.Certificate, time.Time, error) {
	certificate, err := tls.LoadX509KeyPair(certificateFile, keyFile)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("loading server key pair: %w", err)
	}
	var earliestNotAfter time.Time
	for _, derBytes := range certificate.Certificate {
		parsed, err := x509.ParseCertificate(derBytes)
		if err != nil {
			return nil, time.Time{}, fmt.Errorf("parsing server certificate: %w", err)
		}
		if earliestNotAfter.IsZero() || parsed.NotAfter.Before(earliestNotAfter) {
			earliestNotAfter = parsed.NotAfter
		}
	}
	return &certificate, earliestNotAfter, nil
}

type caPoolReloader struct {
	caFile string

	mutex           sync.RWMutex
	certificatePool *x509.CertPool
	stamp           fileStamp
}

func newCAPoolReloader(caFile string) (*caPoolReloader, error) {
	stamp, err := statFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("reading CA file: %w", err)
	}
	certificatePool, earliestNotAfter, err := loadCABundle(caFile)
	if err != nil {
		return nil, err
	}
	certificateNotAfterTimestampSeconds.WithLabelValues(caFile, metricRoleCA).Set(float64(earliestNotAfter.Unix()))

	return &caPoolReloader{
		caFile:          caFile,
		certificatePool: certificatePool,
		stamp:           stamp,
	}, nil
}

func (r *caPoolReloader) currentPool() *x509.CertPool {
	stamp, err := statFile(r.caFile)
	if err != nil {
		slog.Warn("statting CA file for reload, keeping previous CA pool", "ca_file", r.caFile, "error", err)
		r.mutex.RLock()
		certificatePool := r.certificatePool
		r.mutex.RUnlock()
		return certificatePool
	}

	r.mutex.RLock()
	unchanged := !r.stamp.changed(stamp)
	certificatePool := r.certificatePool
	r.mutex.RUnlock()
	if unchanged {
		return certificatePool
	}

	r.mutex.Lock()
	defer r.mutex.Unlock()

	stamp, err = statFile(r.caFile)
	if err != nil {
		slog.Warn("statting CA file for reload, keeping previous CA pool", "ca_file", r.caFile, "error", err)
		return r.certificatePool
	}
	if !r.stamp.changed(stamp) {
		return r.certificatePool
	}

	reloadedPool, earliestNotAfter, err := loadCABundle(r.caFile)
	if err != nil {
		slog.Warn("reloading CA file, keeping previous CA pool", "ca_file", r.caFile, "error", err)
		return r.certificatePool
	}

	r.certificatePool = reloadedPool
	r.stamp = stamp
	certificateNotAfterTimestampSeconds.WithLabelValues(r.caFile, metricRoleCA).Set(float64(earliestNotAfter.Unix()))
	return r.certificatePool
}

func (r *caPoolReloader) verifyConnection(connectionState tls.ConnectionState) error {
	if len(connectionState.PeerCertificates) == 0 {
		return errors.New("no peer certificates presented")
	}
	intermediates := x509.NewCertPool()
	for _, certificate := range connectionState.PeerCertificates[1:] {
		intermediates.AddCert(certificate)
	}
	verifyOptions := x509.VerifyOptions{
		DNSName:       connectionState.ServerName,
		Intermediates: intermediates,
		Roots:         r.currentPool(),
	}
	if _, err := connectionState.PeerCertificates[0].Verify(verifyOptions); err != nil {
		return err
	}
	return nil
}

func loadCABundle(caFile string) (*x509.CertPool, time.Time, error) {
	certificatePool, err := x509.SystemCertPool()
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("loading system cert pool: %w", err)
	}
	pemBytes, err := os.ReadFile(caFile)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("reading CA file: %w", err)
	}

	var earliestNotAfter time.Time
	var count int
	for len(pemBytes) > 0 {
		var block *pem.Block
		block, pemBytes = pem.Decode(pemBytes)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			continue
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, time.Time{}, fmt.Errorf("parsing CA certificate: %w", err)
		}
		certificatePool.AddCert(certificate)
		count++
		if earliestNotAfter.IsZero() || certificate.NotAfter.Before(earliestNotAfter) {
			earliestNotAfter = certificate.NotAfter
		}
	}
	if count == 0 {
		return nil, time.Time{}, errors.New("no CA certificates in CA file")
	}
	return certificatePool, earliestNotAfter, nil
}
