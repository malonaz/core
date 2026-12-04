package certs

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

// Opts holds options for certificates.
type Opts struct {
	CAFile         string `long:"ca_file"          env:"CA_FILE"                               description:"Path to a CA cert file clients trust on top of the system roots."`
	ServerCertFile string `long:"server_cert_file" env:"SERVER_CERT_FILE" default:"server.crt" description:"Path to the server certificate .pem file."`
	ServerKeyFile  string `long:"server_key_file"  env:"SERVER_KEY_FILE"  default:"server.key" description:"Path to the server key .pem file."`
}

// ClientTLSConfig verifies servers against the system roots and CAFile, if set: one binary can dial
// both in-cluster servers on a private CA and public endpoints.
func (c Opts) ClientTLSConfig() (*tls.Config, error) {
	certificatePool, err := x509.SystemCertPool()
	if err != nil {
		return nil, fmt.Errorf("loading system cert pool: %w", err)
	}
	if c.CAFile != "" {
		bytes, err := os.ReadFile(c.CAFile)
		if err != nil {
			return nil, fmt.Errorf("reading CA file: %w", err)
		}
		if !certificatePool.AppendCertsFromPEM(bytes) {
			return nil, errors.New("no CA certificates in CA file")
		}
	}
	return &tls.Config{RootCAs: certificatePool}, nil
}

// ServerTLSConfig serves the server key pair. Callers are identified by the authentication
// interceptor, not client certificates.
func (c Opts) ServerTLSConfig() (*tls.Config, error) {
	if c.ServerCertFile == "" || c.ServerKeyFile == "" {
		return nil, errors.New("server certificate or key filename is empty")
	}
	certificate, err := tls.LoadX509KeyPair(c.ServerCertFile, c.ServerKeyFile)
	if err != nil {
		return nil, fmt.Errorf("loading server key pair: %w", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{certificate}}, nil
}
