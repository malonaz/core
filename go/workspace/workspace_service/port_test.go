package workspace_service

import (
	"context"
	"encoding/binary"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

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
