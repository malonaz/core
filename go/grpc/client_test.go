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
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"

	"github.com/malonaz/core/go/certs"
	"github.com/malonaz/core/go/prometheus"
)

// A connection made before its server is bound (an in-process dependency, bound later in start
// order) reaches it on the first call, instead of failing through the reconnect backoff.
func TestConnectBeforeServerIsBound(t *testing.T) {
	ctx := context.Background()
	socketPath := filepath.Join(t.TempDir(), "server.socket")
	connection, err := NewConnection(&ClientOpts{SocketPath: socketPath, DisableTLS: true}, nil, &prometheus.Opts{})
	require.NoError(t, err)
	require.NoError(t, connection.Connect(ctx))
	t.Cleanup(func() { connection.Close() })

	// Nothing is dialed yet: an eager dial would already be failing against the missing socket.
	require.Never(t, func() bool { return connection.Get().GetState() != connectivity.Idle }, 200*time.Millisecond, 10*time.Millisecond)

	listener, err := net.Listen("unix", socketPath)
	require.NoError(t, err)
	server := grpc.NewServer()
	healthpb.RegisterHealthServer(server, health.NewServer())
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	callCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	healthCheckRequest := &healthpb.HealthCheckRequest{}
	response, err := healthpb.NewHealthClient(connection.Get()).Check(callCtx, healthCheckRequest)
	require.NoError(t, err)
	require.Equal(t, healthpb.HealthCheckResponse_SERVING, response.GetStatus())
}

// Building a balancer option while another goroutine dials must not race on gRPC's resolver registry.
func TestWithDNSBalancerConcurrentWithNewClient(t *testing.T) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			WithDNSBalancer()
		}
	}()
	for range 100 {
		conn, err := grpc.NewClient("passthrough:///localhost:0", grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		conn.Close()
	}
	<-done
}

// Every connection carries the metadata a call's context names, computed for each call as it is sent; a context
// naming none sends none.
func TestCallMetadata(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "server.socket")
	listener, err := net.Listen("unix", socketPath)
	require.NoError(t, err)
	received := make(chan []string, 1)
	record := func(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		received <- md.Get("x-call")
		return handler(ctx, request)
	}
	server := grpc.NewServer(grpc.UnaryInterceptor(record))
	healthpb.RegisterHealthServer(server, health.NewServer())
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	connection, err := NewConnection(&ClientOpts{SocketPath: socketPath, DisableTLS: true}, nil, &prometheus.Opts{})
	require.NoError(t, err)
	require.NoError(t, connection.Connect(context.Background()))
	t.Cleanup(func() { connection.Close() })
	healthClient := healthpb.NewHealthClient(connection.Get())

	calls := 0
	ctx := WithCallMetadata(context.Background(), func(ctx context.Context) (map[string]string, error) {
		calls++
		requestInfo, _ := credentials.RequestInfoFromContext(ctx)
		return map[string]string{"x-call": fmt.Sprint(requestInfo.Method, " ", calls)}, nil
	})
	for _, expected := range []string{"/grpc.health.v1.Health/Check 1", "/grpc.health.v1.Health/Check 2"} {
		healthCheckRequest := &healthpb.HealthCheckRequest{}
		_, err := healthClient.Check(ctx, healthCheckRequest)
		require.NoError(t, err)
		require.Equal(t, []string{expected}, <-received)
	}
	healthCheckRequest2 := &healthpb.HealthCheckRequest{}
	_, err = healthClient.Check(context.Background(), healthCheckRequest2)
	require.NoError(t, err)
	require.Empty(t, <-received)
}

// A server dialed by IP is verified against TLSServerName, the only name its certificate holds.
func TestTLSServerName(t *testing.T) {
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	require.NoError(t, os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600))
	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		DNSNames:     []string{"ws-1.workspaces.workspace.internal"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, caTemplate, &serverKey.PublicKey, caKey)
	require.NoError(t, err)
	serverCertificate := tls.Certificate{Certificate: [][]byte{serverDER}, PrivateKey: serverKey}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{serverCertificate}})))
	healthpb.RegisterHealthServer(server, health.NewServer())
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	port := listener.Addr().(*net.TCPAddr).Port

	check := func(clientOpts *ClientOpts) error {
		connection, err := NewConnection(clientOpts, &certs.Opts{CAFile: caFile}, &prometheus.Opts{})
		require.NoError(t, err)
		require.NoError(t, connection.Connect(context.Background()))
		t.Cleanup(func() { connection.Close() })
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		healthCheckRequest := &healthpb.HealthCheckRequest{}
		_, err = healthpb.NewHealthClient(connection.Get()).Check(ctx, healthCheckRequest)
		return err
	}
	require.NoError(t, check(&ClientOpts{Host: "127.0.0.1", Port: port, TLSServerName: "ws-1.workspaces.workspace.internal"}))
	require.ErrorContains(t, check(&ClientOpts{Host: "127.0.0.1", Port: port}), "doesn't contain any IP SANs")
	require.ErrorContains(t, check(&ClientOpts{Host: "127.0.0.1", Port: port, TLSServerName: "ws-2.workspaces.workspace.internal"}), "not ws-2.workspaces.workspace.internal")
}
