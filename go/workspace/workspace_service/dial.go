package workspace_service

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	dialTimeout    = 5 * time.Second
	dialChunkSize  = 32 * 1024
	tcpStateListen = "0A"
)

// Dial implements the interface. Connects strictly to loopback (`127.0.0.1`, falling back to `::1`)
// on the requested port and relays raw TCP bytes bidirectionally.
func (s *Service) Dial(stream pb.WorkspaceService_DialServer) error {
	first, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return status.Errorf(codes.InvalidArgument, "missing initial open message").Err()
		}
		return status.FromError(err, "receiving open message").Err()
	}
	open := first.GetOpen()
	if open == nil {
		return status.Errorf(codes.InvalidArgument, "first message must be open").Err()
	}
	port := open.GetPort()
	if port == 0 || port > 65535 {
		return status.Errorf(codes.InvalidArgument, "invalid port %d: must be between 1 and 65535", port).Err()
	}

	tcpConnection, err := dialLoopback(stream.Context(), port)
	if err != nil {
		if stream.Context().Err() != nil {
			return status.FromError(stream.Context().Err(), "dialing loopback port %d", port).Err()
		}
		return status.Errorf(codes.Unavailable, "dialing loopback port %d: %v", port, err).Err()
	}
	defer tcpConnection.Close()

	// Send an initial empty response once connected so callers awaiting Recv observe dial status immediately.
	if err := stream.Send(&pb.DialResponse{}); err != nil {
		return status.FromError(err, "sending dial confirmation").Err()
	}

	stopCancel := context.AfterFunc(stream.Context(), func() {
		_ = tcpConnection.Close()
	})
	defer stopCancel()

	var (
		mu       sync.Mutex
		closed   bool
		writeErr error
	)
	recordWriteErr := func(err error) {
		mu.Lock()
		if !closed && writeErr == nil {
			writeErr = err
		}
		mu.Unlock()
	}

	go func() {
		for {
			request, err := stream.Recv()
			if err != nil {
				if errors.Is(err, io.EOF) {
					_ = tcpConnection.CloseWrite()
					return
				}
				recordWriteErr(status.FromError(err, "receiving dial request").Err())
				_ = tcpConnection.Close()
				return
			}
			switch payload := request.GetPayload().(type) {
			case *pb.DialRequest_Data:
				if len(payload.Data) == 0 {
					continue
				}
				if _, err := tcpConnection.Write(payload.Data); err != nil {
					recordWriteErr(status.Errorf(codes.Unavailable, "writing to loopback port %d: %v", port, err).Err())
					_ = tcpConnection.Close()
					return
				}
			case *pb.DialRequest_HalfClose_:
				_ = tcpConnection.CloseWrite()
				return
			case *pb.DialRequest_Open_:
				recordWriteErr(status.Errorf(codes.InvalidArgument, "unexpected open message after initial open").Err())
				_ = tcpConnection.Close()
				return
			default:
				recordWriteErr(status.Errorf(codes.InvalidArgument, "empty dial payload").Err())
				_ = tcpConnection.Close()
				return
			}
		}
	}()

	buffer := make([]byte, dialChunkSize)
	var readErr error
	for {
		n, err := tcpConnection.Read(buffer)
		if n > 0 {
			response := &pb.DialResponse{
				Data: append([]byte(nil), buffer[:n]...),
			}
			if sendErr := stream.Send(response); sendErr != nil {
				readErr = status.FromError(sendErr, "sending dial response").Err()
				break
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				readErr = status.Errorf(codes.Unavailable, "reading from loopback port %d: %v", port, err).Err()
			}
			break
		}
	}

	mu.Lock()
	closed = true
	recordedWriteErr := writeErr
	mu.Unlock()
	_ = tcpConnection.Close()

	if recordedWriteErr != nil {
		return recordedWriteErr
	}
	if ctxErr := stream.Context().Err(); ctxErr != nil {
		return status.FromError(ctxErr, "dial stream closed").Err()
	}
	return readErr
}

// dialLoopback connects strictly to loopback, trying IPv4 then IPv6 because dev servers such as
// Vite on Debian trixie bind `::1` only.
func dialLoopback(ctx context.Context, port uint32) (*net.TCPConn, error) {
	dialer := &net.Dialer{Timeout: dialTimeout}
	portString := strconv.FormatUint(uint64(port), 10)

	connection, err := dialer.DialContext(ctx, "tcp4", net.JoinHostPort("127.0.0.1", portString))
	if err == nil {
		return connection.(*net.TCPConn), nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	ipv6Connection, ipv6Err := dialer.DialContext(ctx, "tcp6", net.JoinHostPort("::1", portString))
	if ipv6Err == nil {
		return ipv6Connection.(*net.TCPConn), nil
	}
	return nil, fmt.Errorf("127.0.0.1:%s: %v; [::1]:%s: %v", portString, err, portString, ipv6Err)
}

// ListListeningPorts implements the interface. Parses `/proc/net/tcp` and `/proc/net/tcp6` for
// LISTEN sockets bound to loopback or wildcard addresses, deduplicated by port and sorted ascending.
func (s *Service) ListListeningPorts(ctx context.Context, request *pb.ListListeningPortsRequest) (*pb.ListListeningPortsResponse, error) {
	listeningPorts, err := listListeningPortsFromProc(s.procRoot)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "listing listening ports: %v", err).Err()
	}
	return &pb.ListListeningPortsResponse{
		ListeningPorts: listeningPorts,
	}, nil
}

type listeningSocket struct {
	port    uint32
	address string
	inode   string
}

func listListeningPortsFromProc(procRoot string) ([]*workspacepb.ListeningPort, error) {
	portToSocket := map[uint32]listeningSocket{}
	for _, relativePath := range []string{filepath.Join("net", "tcp"), filepath.Join("net", "tcp6")} {
		data, err := os.ReadFile(filepath.Join(procRoot, relativePath))
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("reading %s: %w", relativePath, err)
		}
		parseProcNetTCP(string(data), portToSocket)
	}
	if len(portToSocket) == 0 {
		return nil, nil
	}

	inodeSet := map[string]struct{}{}
	for _, socket := range portToSocket {
		if socket.inode != "" && socket.inode != "0" {
			inodeSet[socket.inode] = struct{}{}
		}
	}
	inodeToProcessName := resolveInodeToProcessName(procRoot, inodeSet)

	listeningPorts := make([]*workspacepb.ListeningPort, 0, len(portToSocket))
	for _, socket := range portToSocket {
		listeningPorts = append(listeningPorts, &workspacepb.ListeningPort{
			Port:        socket.port,
			Address:     socket.address,
			ProcessName: inodeToProcessName[socket.inode],
		})
	}
	slices.SortFunc(listeningPorts, func(a, b *workspacepb.ListeningPort) int {
		return cmp.Compare(a.GetPort(), b.GetPort())
	})
	return listeningPorts, nil
}

func parseProcNetTCP(content string, portToSocket map[uint32]listeningSocket) {
	lines := strings.Split(content, "\n")
	for index, line := range lines {
		if index == 0 {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 10 || fields[3] != tcpStateListen {
			continue
		}
		addressHex, portHex, ok := strings.Cut(fields[1], ":")
		if !ok {
			continue
		}
		portValue, err := strconv.ParseUint(portHex, 16, 16)
		if err != nil || portValue == 0 {
			continue
		}
		address, ok := parseProcHexIP(addressHex)
		if !ok || (!address.IsLoopback() && !address.IsUnspecified()) {
			continue
		}
		port := uint32(portValue)
		if _, exists := portToSocket[port]; exists {
			continue
		}
		portToSocket[port] = listeningSocket{
			port:    port,
			address: address.String(),
			inode:   fields[9],
		}
	}
}

func parseProcHexIP(hexAddress string) (netip.Addr, bool) {
	switch len(hexAddress) {
	case 8:
		word, err := strconv.ParseUint(hexAddress, 16, 32)
		if err != nil {
			return netip.Addr{}, false
		}
		var raw [4]byte
		binary.NativeEndian.PutUint32(raw[:], uint32(word))
		return netip.AddrFrom4(raw), true
	case 32:
		var raw [16]byte
		for wordIndex := range 4 {
			word, err := strconv.ParseUint(hexAddress[wordIndex*8:(wordIndex+1)*8], 16, 32)
			if err != nil {
				return netip.Addr{}, false
			}
			binary.NativeEndian.PutUint32(raw[wordIndex*4:(wordIndex+1)*4], uint32(word))
		}
		return netip.AddrFrom16(raw).Unmap(), true
	default:
		return netip.Addr{}, false
	}
}

func resolveInodeToProcessName(procRoot string, inodeSet map[string]struct{}) map[string]string {
	inodeToProcessName := map[string]string{}
	if len(inodeSet) == 0 {
		return inodeToProcessName
	}
	entries, err := os.ReadDir(procRoot)
	if err != nil {
		return inodeToProcessName
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if _, err := strconv.Atoi(entry.Name()); err != nil {
			continue
		}
		fdDirectory := filepath.Join(procRoot, entry.Name(), "fd")
		fdEntries, err := os.ReadDir(fdDirectory)
		if err != nil {
			continue
		}
		var processName string
		for _, fdEntry := range fdEntries {
			target, err := os.Readlink(filepath.Join(fdDirectory, fdEntry.Name()))
			if err != nil {
				continue
			}
			inode, ok := strings.CutPrefix(target, "socket:[")
			if !ok {
				continue
			}
			inode, ok = strings.CutSuffix(inode, "]")
			if !ok {
				continue
			}
			if _, needed := inodeSet[inode]; !needed {
				continue
			}
			if processName == "" {
				commBytes, err := os.ReadFile(filepath.Join(procRoot, entry.Name(), "comm"))
				if err != nil {
					break
				}
				processName = strings.TrimSpace(string(commBytes))
			}
			inodeToProcessName[inode] = processName
			if len(inodeToProcessName) == len(inodeSet) {
				return inodeToProcessName
			}
		}
	}
	return inodeToProcessName
}
