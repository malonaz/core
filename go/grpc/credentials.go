package grpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"

	"google.golang.org/grpc/credentials"

	"github.com/malonaz/core/go/certs"
)

// NewClientTransportCredentials verifies servers against certsOpts' root CAs, picking up CA file
// updates on each handshake, and against serverName instead of the dialed host when set. A nil
// certsOpts verifies against the system roots.
func NewClientTransportCredentials(certsOpts *certs.Opts, serverName string) (credentials.TransportCredentials, error) {
	if certsOpts == nil {
		return credentials.NewTLS(&tls.Config{ServerName: serverName}), nil
	}
	rootCAs, err := certsOpts.RootCAs()
	if err != nil {
		return nil, fmt.Errorf("loading root CAs: %w", err)
	}
	return &rootCAsTransportCredentials{tlsConfig: &tls.Config{ServerName: serverName}, rootCAs: rootCAs}, nil
}

// rootCAsTransportCredentials delegates to credentials.NewTLS with the current root CAs.
type rootCAsTransportCredentials struct {
	tlsConfig *tls.Config
	rootCAs   func() *x509.CertPool
}

func (c *rootCAsTransportCredentials) current() credentials.TransportCredentials {
	tlsConfig := c.tlsConfig.Clone()
	tlsConfig.RootCAs = c.rootCAs()
	return credentials.NewTLS(tlsConfig)
}

func (c *rootCAsTransportCredentials) ClientHandshake(ctx context.Context, authority string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return c.current().ClientHandshake(ctx, authority, rawConn)
}

func (c *rootCAsTransportCredentials) ServerHandshake(rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return c.current().ServerHandshake(rawConn)
}

func (c *rootCAsTransportCredentials) Info() credentials.ProtocolInfo {
	return credentials.NewTLS(c.tlsConfig).Info()
}

func (c *rootCAsTransportCredentials) Clone() credentials.TransportCredentials {
	return &rootCAsTransportCredentials{tlsConfig: c.tlsConfig.Clone(), rootCAs: c.rootCAs}
}

func (c *rootCAsTransportCredentials) OverrideServerName(serverName string) error {
	c.tlsConfig.ServerName = serverName
	return nil
}
