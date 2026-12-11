package workspace_service

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func startEchoServer(t *testing.T, network, address string) (uint32, chan struct{}) {
	t.Helper()
	listener, err := net.Listen(network, address)
	if err != nil {
		t.Fatalf("listening on %s %s: %v", network, address, err)
	}
	closed := make(chan struct{}, 4)
	go func() {
		for {
			acceptedConnection, err := listener.Accept()
			if err != nil {
				return
			}
			go func(connection net.Conn) {
				defer func() {
					_ = connection.Close()
					select {
					case closed <- struct{}{}:
					default:
					}
				}()
				_, _ = io.Copy(connection, connection)
			}(acceptedConnection)
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
	})
	return uint32(listener.Addr().(*net.TCPAddr).Port), closed
}

func TestDialIPv4LoopbackBidirectionalAndHalfClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	service, client, _, _ := newTestGRPCClient(t)
	service.SetSelfPID(0)
	port, _ := startEchoServer(t, "tcp4", "127.0.0.1:0")

	t.Run("half_close message", func(t *testing.T) {
		stream, err := client.Dial(ctx)
		require.NoError(t, err)

		openRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_Open_{
				Open: &pb.DialRequest_Open{Port: port},
			},
		}
		require.NoError(t, stream.Send(openRequest))
		confirm, err := stream.Recv()
		require.NoError(t, err)
		grpcrequire.Equal(t, &pb.DialResponse{}, confirm)

		payload := bytes.Repeat([]byte("hello-loopback-"), 4096) // ~60 KiB, spans multiple chunks
		dataRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_Data{Data: payload},
		}
		require.NoError(t, stream.Send(dataRequest))

		halfCloseRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_HalfClose_{HalfClose: &pb.DialRequest_HalfClose{}},
		}
		require.NoError(t, stream.Send(halfCloseRequest))

		var received bytes.Buffer
		for {
			response, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			received.Write(response.GetData())
		}
		require.Equal(t, payload, received.Bytes())
	})

	t.Run("CloseSend half-closes TCP write side", func(t *testing.T) {
		stream, err := client.Dial(ctx)
		require.NoError(t, err)

		openRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_Open_{
				Open: &pb.DialRequest_Open{Port: port},
			},
		}
		require.NoError(t, stream.Send(openRequest))
		confirm, err := stream.Recv()
		require.NoError(t, err)
		grpcrequire.Equal(t, &pb.DialResponse{}, confirm)

		dataRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_Data{Data: []byte("ping-pong")},
		}
		require.NoError(t, stream.Send(dataRequest))
		require.NoError(t, stream.CloseSend())

		var received bytes.Buffer
		for {
			response, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			received.Write(response.GetData())
		}
		require.Equal(t, "ping-pong", received.String())
	})
}

func TestDialIPv6LoopbackFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	listener, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback unavailable in test environment: %v", err)
	}
	port := uint32(listener.Addr().(*net.TCPAddr).Port)
	go func() {
		for {
			acceptedConnection, err := listener.Accept()
			if err != nil {
				return
			}
			go func(connection net.Conn) {
				defer connection.Close()
				_, _ = io.Copy(connection, connection)
			}(acceptedConnection)
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
	})

	service, client, _, _ := newTestGRPCClient(t)
	service.SetSelfPID(0)
	stream, err := client.Dial(ctx)
	require.NoError(t, err)

	openRequest := &pb.DialRequest{
		Payload: &pb.DialRequest_Open_{
			Open: &pb.DialRequest_Open{Port: port},
		},
	}
	require.NoError(t, stream.Send(openRequest))
	confirm, err := stream.Recv()
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.DialResponse{}, confirm)

	dataRequest := &pb.DialRequest{
		Payload: &pb.DialRequest_Data{Data: []byte("hello-ipv6-vite")},
	}
	require.NoError(t, stream.Send(dataRequest))
	require.NoError(t, stream.CloseSend())

	var received bytes.Buffer
	for {
		response, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		received.Write(response.GetData())
	}
	require.Equal(t, "hello-ipv6-vite", received.String())
}

func TestDialBlocksSelfOwnedPorts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Keep default selfPID (os.Getpid()): an in-process listener represents workspace-server's own port.
	_, client, _, _ := newTestGRPCClient(t)
	selfPort, _ := startEchoServer(t, "tcp4", "127.0.0.1:0")

	stream, err := client.Dial(ctx)
	require.NoError(t, err)
	openRequest := &pb.DialRequest{
		Payload: &pb.DialRequest_Open_{
			Open: &pb.DialRequest_Open{Port: selfPort},
		},
	}
	require.NoError(t, stream.Send(openRequest))
	_, err = stream.Recv()
	grpcrequire.Error(t, codes.PermissionDenied, err)
}

func TestDialFailurePaths(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	service, client, _, _ := newTestGRPCClient(t)
	service.SetSelfPID(0)
	echoPort, peerClosed := startEchoServer(t, "tcp4", "127.0.0.1:0")

	t.Run("empty stream", func(t *testing.T) {
		stream, err := client.Dial(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.CloseSend())
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("first message not open", func(t *testing.T) {
		stream, err := client.Dial(ctx)
		require.NoError(t, err)
		dataRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_Data{Data: []byte("oops")},
		}
		require.NoError(t, stream.Send(dataRequest))
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("invalid port zero", func(t *testing.T) {
		stream, err := client.Dial(ctx)
		require.NoError(t, err)
		openRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_Open_{Open: &pb.DialRequest_Open{Port: 0}},
		}
		require.NoError(t, stream.Send(openRequest))
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("invalid port above 65535", func(t *testing.T) {
		stream, err := client.Dial(ctx)
		require.NoError(t, err)
		openRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_Open_{Open: &pb.DialRequest_Open{Port: 70000}},
		}
		require.NoError(t, stream.Send(openRequest))
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("connection refused", func(t *testing.T) {
		closedListener, err := net.Listen("tcp4", "127.0.0.1:0")
		require.NoError(t, err)
		closedPort := uint32(closedListener.Addr().(*net.TCPAddr).Port)
		require.NoError(t, closedListener.Close())

		stream, err := client.Dial(ctx)
		require.NoError(t, err)
		openRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_Open_{Open: &pb.DialRequest_Open{Port: closedPort}},
		}
		require.NoError(t, stream.Send(openRequest))
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.Unavailable, err)
	})

	t.Run("second open rejected", func(t *testing.T) {
		stream, err := client.Dial(ctx)
		require.NoError(t, err)
		openRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_Open_{Open: &pb.DialRequest_Open{Port: echoPort}},
		}
		require.NoError(t, stream.Send(openRequest))
		confirm, err := stream.Recv()
		require.NoError(t, err)
		grpcrequire.Equal(t, &pb.DialResponse{}, confirm)

		require.NoError(t, stream.Send(openRequest))
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("message after half_close rejected", func(t *testing.T) {
		// Hold the server connection open after client FIN so the post-HalfClose frame is processed.
		holdListener, err := net.Listen("tcp4", "127.0.0.1:0")
		require.NoError(t, err)
		holdPort := uint32(holdListener.Addr().(*net.TCPAddr).Port)
		releasePeer := make(chan struct{})
		go func() {
			acceptedConnection, err := holdListener.Accept()
			if err != nil {
				return
			}
			defer acceptedConnection.Close()
			<-releasePeer
		}()
		t.Cleanup(func() {
			close(releasePeer)
			_ = holdListener.Close()
		})

		stream, err := client.Dial(ctx)
		require.NoError(t, err)
		openRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_Open_{Open: &pb.DialRequest_Open{Port: holdPort}},
		}
		require.NoError(t, stream.Send(openRequest))
		confirm, err := stream.Recv()
		require.NoError(t, err)
		grpcrequire.Equal(t, &pb.DialResponse{}, confirm)

		halfCloseRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_HalfClose_{HalfClose: &pb.DialRequest_HalfClose{}},
		}
		require.NoError(t, stream.Send(halfCloseRequest))
		lateDataRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_Data{Data: []byte("too-late")},
		}
		require.NoError(t, stream.Send(lateDataRequest))
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("client cancel closes TCP connection", func(t *testing.T) {
		dialCtx, cancelDial := context.WithCancel(ctx)
		stream, err := client.Dial(dialCtx)
		require.NoError(t, err)
		openRequest := &pb.DialRequest{
			Payload: &pb.DialRequest_Open_{Open: &pb.DialRequest_Open{Port: echoPort}},
		}
		require.NoError(t, stream.Send(openRequest))
		confirm, err := stream.Recv()
		require.NoError(t, err)
		grpcrequire.Equal(t, &pb.DialResponse{}, confirm)

		cancelDial()
		select {
		case <-peerClosed:
		case <-time.After(3 * time.Second):
			t.Fatal("expected TCP peer connection to close after stream cancellation")
		}
	})
}

func encodeProcHexIP(t *testing.T, ipString string) string {
	t.Helper()
	address := netip.MustParseAddr(ipString)
	if address.Is4() {
		raw := address.As4()
		return fmt.Sprintf("%08X", binary.NativeEndian.Uint32(raw[:]))
	}
	raw := address.As16()
	return fmt.Sprintf(
		"%08X%08X%08X%08X",
		binary.NativeEndian.Uint32(raw[0:4]),
		binary.NativeEndian.Uint32(raw[4:8]),
		binary.NativeEndian.Uint32(raw[8:12]),
		binary.NativeEndian.Uint32(raw[12:16]),
	)
}

func TestListListeningPortsFromProcFixtures(t *testing.T) {
	ctx := context.Background()
	service, _ := newTestService(t)
	procRoot := t.TempDir()
	service.procRoot = procRoot
	service.SetSelfPID(1)

	// Missing proc files yield an empty list cleanly.
	listRequest := &pb.ListListeningPortsRequest{}
	emptyResponse, err := service.ListListeningPorts(ctx, listRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.ListListeningPortsResponse{}, emptyResponse)

	require.NoError(t, os.MkdirAll(filepath.Join(procRoot, "net"), 0o755))

	tcpContent := fmt.Sprintf(`  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: %s:%04X 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1001 1 0 0 0 0 -1
   1: %s:%04X 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1002 1 0 0 0 0 -1
   2: %s:%04X 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1099 1 0 0 0 0 -1
   3: %s:%04X 0100007F:9999 01 00000000:00000000 00:00000000 00000000  1000        0 1098 1 0 0 0 0 -1
   4: %s:%04X 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1096 1 0 0 0 0 -1
`,
		encodeProcHexIP(t, "127.0.0.1"), 5173,
		encodeProcHexIP(t, "0.0.0.0"), 8080,
		encodeProcHexIP(t, "10.0.3.59"), 9000, // non-loopback: excluded
		encodeProcHexIP(t, "127.0.0.1"), 4000, // ESTABLISHED (01): excluded
		encodeProcHexIP(t, "127.0.0.2"), 7000, // 127.0.0.2 is not 127.0.0.1: excluded
	)

	tcp6Content := fmt.Sprintf(`  sl  local_address                         remote_address                        st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1003 1 0 0 0 0 -1
   1: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1004 1 0 0 0 0 -1
   2: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 0 1 0 0 0 0 -1
   3: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1005 1 0 0 0 0 -1
   4: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1097 1 0 0 0 0 -1
   5: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 2001 1 0 0 0 0 -1
   6: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 2002 1 0 0 0 0 -1
   7: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 2003 1 0 0 0 0 -1
`,
		encodeProcHexIP(t, "::1"), 3000,
		encodeProcHexIP(t, "::"), 5173, // duplicate port 5173: deduplicated
		encodeProcHexIP(t, "::"), 8000, // inode 0: empty process_name
		encodeProcHexIP(t, "::ffff:127.0.0.1"), 6379, // IPv4-mapped loopback
		encodeProcHexIP(t, "::ffff:10.0.3.59"), 2382, // IPv4-mapped non-loopback: excluded
		encodeProcHexIP(t, "::"), 4040, // workspace-server health (selfPID=1): excluded
		encodeProcHexIP(t, "::"), 9090, // workspace-server gRPC (selfPID=1): excluded
		encodeProcHexIP(t, "::"), 13434, // workspace-server metrics (selfPID=1): excluded
	)

	require.NoError(t, os.WriteFile(filepath.Join(procRoot, "net", "tcp"), []byte(tcpContent), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(procRoot, "net", "tcp6"), []byte(tcp6Content), 0o644))

	// Populate fake /proc/<pid>/fd and /proc/<pid>/comm for process name resolution and self-PID exclusion.
	addFakeProc := func(pid, comm string, inodes ...string) {
		fdDirectory := filepath.Join(procRoot, pid, "fd")
		require.NoError(t, os.MkdirAll(fdDirectory, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(procRoot, pid, "comm"), []byte(comm+"\n"), 0o644))
		for index, inode := range inodes {
			require.NoError(t, os.Symlink("socket:["+inode+"]", filepath.Join(fdDirectory, fmt.Sprintf("%d", index+3))))
		}
	}
	addFakeProc("1", "workspace-server", "2001", "2002", "2003")
	addFakeProc("101", "node", "1001")
	addFakeProc("102", "python3", "1002")
	addFakeProc("103", "vite", "1003")
	addFakeProc("105", "redis-server", "1005")

	response, err := service.ListListeningPorts(ctx, listRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.ListListeningPortsResponse{
		ListeningPorts: []*workspacepb.ListeningPort{
			{Port: 3000, Address: "::1", ProcessName: "vite"},
			{Port: 5173, Address: "127.0.0.1", ProcessName: "node"},
			{Port: 6379, Address: "127.0.0.1", ProcessName: "redis-server"},
			{Port: 8000, Address: "::"},
			{Port: 8080, Address: "0.0.0.0", ProcessName: "python3"},
		},
	}, response)

	// Unreadable /proc/net/tcp (directory in place of file) returns Internal.
	brokenProcRoot := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(brokenProcRoot, "net", "tcp"), 0o755))
	service.procRoot = brokenProcRoot
	_, err = service.ListListeningPorts(ctx, listRequest)
	grpcrequire.Error(t, codes.Internal, err)
}
