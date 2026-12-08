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

// RootCAs returns a getter for the pool servers are verified against: the system roots and CAFile,
// if set. The getter reloads CAFile when it changes on disk, keeping the last good pool on failure.
func (c Opts) RootCAs() (func() *x509.CertPool, error) {
	if c.CAFile == "" {
		certificatePool, err := x509.SystemCertPool()
		if err != nil {
			return nil, fmt.Errorf("loading system cert pool: %w", err)
		}
		return func() *x509.CertPool { return certificatePool }, nil
	}
	load := func() (*x509.CertPool, error) {
		certificatePool, earliestNotAfter, err := loadCABundle(c.CAFile)
		if err != nil {
			return nil, err
		}
		certificateNotAfterTimestampSeconds.WithLabelValues(c.CAFile, metricRoleCA).Set(float64(earliestNotAfter.Unix()))
		return certificatePool, nil
	}
	reloader, err := newReloader(load, c.CAFile)
	if err != nil {
		return nil, err
	}
	return reloader.get, nil
}

// ClientTLSConfig verifies servers against the system roots and CAFile, if set: one binary can dial
// both in-cluster servers on a private CA and public endpoints. The pool is a snapshot: use RootCAs
// to pick up CAFile updates.
func (c Opts) ClientTLSConfig() (*tls.Config, error) {
	rootCAs, err := c.RootCAs()
	if err != nil {
		return nil, err
	}
	return &tls.Config{RootCAs: rootCAs()}, nil
}

// ServerTLSConfig serves the server key pair, reloading when the files change on disk.
// Callers are identified by the authentication interceptor, not client certificates.
func (c Opts) ServerTLSConfig() (*tls.Config, error) {
	if c.ServerCertFile == "" || c.ServerKeyFile == "" {
		return nil, errors.New("server certificate or key filename is empty")
	}
	load := func() (*tls.Certificate, error) {
		certificate, earliestNotAfter, err := loadServerKeyPair(c.ServerCertFile, c.ServerKeyFile)
		if err != nil {
			return nil, err
		}
		certificateNotAfterTimestampSeconds.WithLabelValues(c.ServerCertFile, metricRoleServer).Set(float64(earliestNotAfter.Unix()))
		return certificate, nil
	}
	reloader, err := newReloader(load, c.ServerCertFile, c.ServerKeyFile)
	if err != nil {
		return nil, err
	}
	getCertificate := func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return reloader.get(), nil }
	return &tls.Config{GetCertificate: getCertificate}, nil
}

// reloader holds the value loaded from a set of files, loading it again when any of them changes.
type reloader[T any] struct {
	paths []string
	load  func() (T, error)

	mutex     sync.RWMutex
	value     T
	fileInfos []os.FileInfo
	failing   bool
}

func newReloader[T any](load func() (T, error), paths ...string) (*reloader[T], error) {
	fileInfos, err := statFiles(paths)
	if err != nil {
		return nil, err
	}
	value, err := load()
	if err != nil {
		return nil, err
	}
	return &reloader[T]{paths: paths, load: load, value: value, fileInfos: fileInfos}, nil
}

func (r *reloader[T]) get() T {
	fileInfos, err := statFiles(r.paths)
	r.mutex.RLock()
	value, unchanged, failing := r.value, sameFiles(r.fileInfos, fileInfos), r.failing
	r.mutex.RUnlock()
	if (err == nil && unchanged) || (err != nil && failing) {
		return value
	}

	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.reload()
	return r.value
}

// reload must be called with the write lock held. It logs on failure and recovery only.
func (r *reloader[T]) reload() {
	fileInfos, err := statFiles(r.paths)
	if err == nil && sameFiles(r.fileInfos, fileInfos) {
		return
	}
	r.fileInfos = fileInfos
	if err == nil {
		var value T
		if value, err = r.load(); err == nil {
			r.value = value
		}
	}
	if err != nil {
		if !r.failing {
			slog.Warn("reloading certificates, keeping previous ones", "files", r.paths, "error", err)
		}
		r.failing = true
		return
	}
	if r.failing {
		slog.Info("reloaded certificates", "files", r.paths)
	}
	r.failing = false
}

func statFiles(paths []string) ([]os.FileInfo, error) {
	fileInfos := make([]os.FileInfo, 0, len(paths))
	for _, path := range paths {
		fileInfo, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		fileInfos = append(fileInfos, fileInfo)
	}
	return fileInfos, nil
}

func sameFiles(fileInfos, otherFileInfos []os.FileInfo) bool {
	if len(fileInfos) != len(otherFileInfos) {
		return false
	}
	for i, fileInfo := range fileInfos {
		otherFileInfo := otherFileInfos[i]
		if !os.SameFile(fileInfo, otherFileInfo) || !fileInfo.ModTime().Equal(otherFileInfo.ModTime()) || fileInfo.Size() != otherFileInfo.Size() {
			return false
		}
	}
	return true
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
