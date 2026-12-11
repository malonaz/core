package workspace_service

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const tcpStateListen = "0A"

var (
	loopbackIPv4 = netip.MustParseAddr("127.0.0.1")
	loopbackIPv6 = netip.MustParseAddr("::1")
)

// ListListeningPorts implements the interface. Parses `/proc/net/tcp` and `/proc/net/tcp6` for
// LISTEN sockets bound to loopback (`127.0.0.1`, `::1`) or wildcard addresses, excluding ports
// owned by workspace-server itself, deduplicated by port and sorted ascending.
func (s *Service) ListListeningPorts(ctx context.Context, request *pb.ListListeningPortsRequest) (*pb.ListListeningPortsResponse, error) {
	listeningPorts, err := listListeningPortsFromProc(s.procRoot, s.selfPID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "listing listening ports: %v", err).Err()
	}
	return &pb.ListListeningPortsResponse{
		ListeningPorts: listeningPorts,
	}, nil
}

type listeningSocket struct {
	port    int32
	address netip.Addr
	inode   string
}

func isLoopbackReachableAddress(address netip.Addr) bool {
	return address == loopbackIPv4 || address == loopbackIPv6 || address.IsUnspecified()
}

func readListeningSockets(procRoot string) ([]listeningSocket, error) {
	var sockets []listeningSocket
	for _, relativePath := range []string{filepath.Join("net", "tcp"), filepath.Join("net", "tcp6")} {
		data, err := os.ReadFile(filepath.Join(procRoot, relativePath))
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("reading %s: %w", relativePath, err)
		}
		sockets = append(sockets, parseProcNetTCP(string(data))...)
	}
	return sockets, nil
}

func selfSocketInodeSet(procRoot string, selfPID int) map[string]struct{} {
	if selfPID <= 0 {
		return nil
	}
	fdDirectory := filepath.Join(procRoot, strconv.Itoa(selfPID), "fd")
	fdEntries, err := os.ReadDir(fdDirectory)
	if err != nil {
		return nil
	}
	inodeSet := map[string]struct{}{}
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
		if !ok || inode == "" {
			continue
		}
		inodeSet[inode] = struct{}{}
	}
	return inodeSet
}

func listListeningPortsFromProc(procRoot string, selfPID int) ([]*workspacepb.ListeningPort, error) {
	sockets, err := readListeningSockets(procRoot)
	if err != nil {
		return nil, err
	}
	if len(sockets) == 0 {
		return nil, nil
	}

	selfInodeSet := selfSocketInodeSet(procRoot, selfPID)
	selfPortSet := map[int32]struct{}{}
	for _, socket := range sockets {
		if _, ownedBySelf := selfInodeSet[socket.inode]; ownedBySelf {
			selfPortSet[socket.port] = struct{}{}
		}
	}

	portToSocket := map[int32]listeningSocket{}
	for _, socket := range sockets {
		if _, ownedBySelf := selfPortSet[socket.port]; ownedBySelf {
			continue
		}
		if !isLoopbackReachableAddress(socket.address) {
			continue
		}
		if _, exists := portToSocket[socket.port]; exists {
			continue
		}
		portToSocket[socket.port] = socket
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
			Address:     socket.address.String(),
			ProcessName: inodeToProcessName[socket.inode],
		})
	}
	slices.SortFunc(listeningPorts, func(a, b *workspacepb.ListeningPort) int {
		return cmp.Compare(a.GetPort(), b.GetPort())
	})
	return listeningPorts, nil
}

func parseProcNetTCP(content string) []listeningSocket {
	var sockets []listeningSocket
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
		if !ok {
			continue
		}
		sockets = append(sockets, listeningSocket{
			port:    int32(portValue),
			address: address,
			inode:   fields[9],
		})
	}
	return sockets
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
