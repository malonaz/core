package node_service

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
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
	grpcgo "google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	nodeservicepb "github.com/malonaz/core/genproto/workspace/node_service/v1"
	authentication "github.com/malonaz/core/go/authentication/v2"
	"github.com/malonaz/core/go/certs"
	"github.com/malonaz/core/go/grpc"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/health"
)

func writeTestTLSCerts(t *testing.T, directory string) (caFile, serverCertFile, serverKeyFile string) {
	t.Helper()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-cluster-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caFile = filepath.Join(directory, "ca.crt")
	require.NoError(t, os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600))

	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "*.workspace-system.svc"},
		DNSNames:     []string{"*.workspace-system.svc"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, caTemplate, &serverKey.PublicKey, caKey)
	require.NoError(t, err)
	serverCertFile = filepath.Join(directory, "tls.crt")
	require.NoError(t, os.WriteFile(serverCertFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER}), 0o600))

	serverKeyDER, err := x509.MarshalECPrivateKey(serverKey)
	require.NoError(t, err)
	serverKeyFile = filepath.Join(directory, "tls.key")
	require.NoError(t, os.WriteFile(serverKeyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: serverKeyDER}), 0o600))
	return caFile, serverCertFile, serverKeyFile
}

// TestNodeServiceTLSAndServerTokenAuth verifies that NodeService served over TLS with the
// authentication v2 interceptor validates the cluster CA and admits only filesystem-service's
// server token.
func TestNodeServiceTLSAndServerTokenAuth(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	caFile, serverCertFile, serverKeyFile := writeTestTLSCerts(t, directory)

	authConfigPath := filepath.Join(directory, "authentication.jsonnet")
	authConfig := `{
		service_accounts: [
			{ id: 'node-service' },
			{ id: 'filesystem-service', grants: [{ role: 'filesystem-manager', scope: '*' }] },
			{ id: 'other-service' },
		],
		roles: [
			{
				id: 'filesystem-manager',
				rules: [{ methods: ['/malonaz.workspace.node_service.v1.NodeService/*'] }],
			},
		],
	}`
	require.NoError(t, os.WriteFile(authConfigPath, []byte(authConfig), 0o600))

	authenticationInterceptor, err := authentication.NewInterceptor(ctx, &authentication.Opts{
		Config:       authConfigPath,
		ServerSecret: "test-server-secret-that-is-long-enough",
	})
	require.NoError(t, err)

	node := newTestNode(t, newFakeObjects())

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())

	serverOpts := &grpc.ServerOpts{
		Health:              &health.GRPCOpts{Interval: time.Second, Timeout: time.Second, Startup: time.Second},
		Port:                port,
		DisableTLS:          false,
		GracefulStopTimeout: 1,
	}
	certsOpts := &certs.Opts{
		CAFile:         caFile,
		ServerCertFile: serverCertFile,
		ServerKeyFile:  serverKeyFile,
	}
	serverOptions := grpc.ServerOptions{
		UnaryInterceptors:  []grpcgo.UnaryServerInterceptor{authenticationInterceptor.Unary()},
		StreamInterceptors: []grpcgo.StreamServerInterceptor{authenticationInterceptor.Stream()},
	}
	server, err := grpc.NewServer(serverOpts, certsOpts, nil, "node-service", serverOptions, func(server *grpc.Server) {
		nodeservicepb.RegisterNodeServiceServer(server.Raw, node.service)
	})
	require.NoError(t, err)
	require.NoError(t, server.Listen(ctx))
	go server.Serve(ctx)
	t.Cleanup(func() { server.Stop() })

	// Dialed by IP, as filesystem-service dials agents.
	clientOpts := &grpc.ClientOpts{
		Host:          "127.0.0.1",
		Port:          port,
		TLSServerName: "workspace-node.workspace-system.svc",
	}
	connection, err := grpc.NewConnection(clientOpts, &certs.Opts{CAFile: caFile}, nil)
	require.NoError(t, err)
	require.NoError(t, connection.Connect(ctx))
	t.Cleanup(func() { connection.Close() })
	client := nodeservicepb.NewNodeServiceClient(connection.Get())

	purgeRequest := &nodeservicepb.PurgeFilesystemRequest{Filesystem: testFilesystem}

	// Unauthenticated call is refused.
	_, err = client.PurgeFilesystem(ctx, purgeRequest)
	grpcrequire.Error(t, codes.Unauthenticated, err)

	// Unrelated service account is refused.
	asOther, err := authenticationInterceptor.As("other-service")
	require.NoError(t, err)
	otherCtx := asOther(ctx)
	_, err = client.PurgeFilesystem(otherCtx, purgeRequest)
	grpcrequire.Error(t, codes.PermissionDenied, err)

	// filesystem-service server token is admitted over TLS.
	asFilesystem, err := authenticationInterceptor.As("filesystem-service")
	require.NoError(t, err)
	filesystemCtx := asFilesystem(ctx)
	_, err = client.PurgeFilesystem(filesystemCtx, purgeRequest)
	require.NoError(t, err)

	// Without the cluster CA, TLS verification fails.
	untrustedConnection, err := grpc.NewConnection(clientOpts, nil, nil)
	require.NoError(t, err)
	require.NoError(t, untrustedConnection.Connect(ctx))
	t.Cleanup(func() { untrustedConnection.Close() })
	untrustedClient := nodeservicepb.NewNodeServiceClient(untrustedConnection.Get())
	_, err = untrustedClient.PurgeFilesystem(filesystemCtx, purgeRequest)
	grpcrequire.Error(t, codes.Unavailable, err)
}
