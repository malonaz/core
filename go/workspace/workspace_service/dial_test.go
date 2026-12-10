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
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer func() {
					_ = conn.Close()
					select {
					case closed <- struct{}{}:
					default:
					}
				}()
				_, _ = io.Copy(conn, conn)
			}(connection)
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

	_, client, _, _ := newTestGRPCClient(t)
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
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}(connection)
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
	})

	_, client, _, _ := newTestGRPCClient(t)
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

func TestDialFailurePaths(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, client, _, _ := newTestGRPCClient(t)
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
		require.NoError(t, stream.Send(&pb.DialRequest{
			Payload: &pb.DialRequest_Data{Data: []byte("oops")},
		}))
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("invalid port zero", func(t *testing.T) {
		stream, err := client.Dial(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&pb.DialRequest{
			Payload: &pb.DialRequest_Open_{Open: &pb.DialRequest_Open{Port: 0}},
		}))
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("invalid port above 65535", func(t *testing.T) {
		stream, err := client.Dial(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&pb.DialRequest{
			Payload: &pb.DialRequest_Open_{Open: &pb.DialRequest_Open{Port: 70000}},
		}))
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
		require.NoError(t, stream.Send(&pb.DialRequest{
			Payload: &pb.DialRequest_Open_{Open: &pb.DialRequest_Open{Port: closedPort}},
		}))
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.Unavailable, err)
	})

	t.Run("second open rejected", func(t *testing.T) {
		stream, err := client.Dial(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&pb.DialRequest{
			Payload: &pb.DialRequest_Open_{Open: &pb.DialRequest_Open{Port: echoPort}},
		}))
		confirm, err := stream.Recv()
		require.NoError(t, err)
		grpcrequire.Equal(t, &pb.DialResponse{}, confirm)

		require.NoError(t, stream.Send(&pb.DialRequest{
			Payload: &pb.DialRequest_Open_{Open: &pb.DialRequest_Open{Port: echoPort}},
		}))
		_, err = stream.Recv()
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("client cancel closes TCP connection", func(t *testing.T) {
		dialCtx, cancelDial := context.WithCancel(ctx)
		stream, err := client.Dial(dialCtx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&pb.DialRequest{
			Payload: &pb.DialRequest_Open_{Open: &pb.DialRequest_Open{Port: echoPort}},
		}))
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
	addr := netip.MustParseAddr(ipString)
	if addr.Is4() {
		raw := addr.As4()
		return fmt.Sprintf("%08X", binary.NativeEndian.Uint32(raw[:]))
	}
	raw := addr.As16()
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

	// Missing proc files yield an empty list cleanly.
	emptyResponse, err := service.ListListeningPorts(ctx, &pb.ListListeningPortsRequest{})
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.ListListeningPortsResponse{}, emptyResponse)

	require.NoError(t, os.MkdirAll(filepath.Join(procRoot, "net"), 0o755))

	tcpContent := fmt.Sprintf(`  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: %s:%04X 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1001 1 0 0 0 0 -1
   1: %s:%04X 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1002 1 0 0 0 0 -1
   2: %s:%04X 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1099 1 0 0 0 0 -1
   3: %s:%04X 0100007F:9999 01 00000000:00000000 00:00000000 00000000  1000        0 1098 1 0 0 0 0 -1
`,
		encodeProcHexIP(t, "127.0.0.1"), 5173,
		encodeProcHexIP(t, "0.0.0.0"), 8080,
		encodeProcHexIP(t, "10.0.3.59"), 9000, // non-loopback: excluded
		encodeProcHexIP(t, "127.0.0.1"), 4000, // ESTABLISHED (01): excluded
	)

	tcp6Content := fmt.Sprintf(`  sl  local_address                         remote_address                        st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1003 1 0 0 0 0 -1
   1: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1004 1 0 0 0 0 -1
   2: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 0 1 0 0 0 0 -1
   3: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1005 1 0 0 0 0 -1
   4: %s:%04X 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1097 1 0 0 0 0 -1
`,
		encodeProcHexIP(t, "::1"), 3000,
		encodeProcHexIP(t, "::"), 5173, // duplicate port 5173: deduplicated
		encodeProcHexIP(t, "::"), 8000, // inode 0: empty process_name
		encodeProcHexIP(t, "::ffff:127.0.0.1"), 6379, // IPv4-mapped loopback
		encodeProcHexIP(t, "::ffff:10.0.3.59"), 2382, // IPv4-mapped non-loopback: excluded
	)

	require.NoError(t, os.WriteFile(filepath.Join(procRoot, "net", "tcp"), []byte(tcpContent), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(procRoot, "net", "tcp6"), []byte(tcp6Content), 0o644))

	// Populate fake /proc/<pid>/fd and /proc/<pid>/comm for process name resolution.
	addFakeProc := func(pid, comm, inode string) {
		fdDir := filepath.Join(procRoot, pid, "fd")
		require.NoError(t, os.MkdirAll(fdDir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(procRoot, pid, "comm"), []byte(comm+"\n"), 0o644))
		require.NoError(t, os.Symlink("socket:["+inode+"]", filepath.Join(fdDir, "3")))
	}
	addFakeProc("101", "node", "1001")
	addFakeProc("102", "python3", "1002")
	addFakeProc("103", "vite", "1003")
	addFakeProc("105", "redis-server", "1005")

	response, err := service.ListListeningPorts(ctx, &pb.ListListeningPortsRequest{})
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
}
