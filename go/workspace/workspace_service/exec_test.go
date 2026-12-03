package workspace_service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestRunCommand(t *testing.T) {
	service, directory := newTestService(t)
	writeTestFile(t, filepath.Join(directory, "sub", "file.txt"), "hello")

	runCommandRequest := &pb.RunCommandRequest{Command: "cat sub/file.txt; echo ' world' >&2"}
	runCommandResponse, err := service.RunCommand(context.Background(), runCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.RunCommandResponse{Output: "hello world\n"}, runCommandResponse)

	runCommandRequest = &pb.RunCommandRequest{Command: "pwd; exit 3", WorkingDirectory: "sub"}
	runCommandResponse, err = service.RunCommand(context.Background(), runCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.RunCommandResponse{ExitCode: 3, Output: filepath.Join(directory, "sub") + "\n"}, runCommandResponse)

	runCommandRequest = &pb.RunCommandRequest{Command: "true", WorkingDirectory: "missing"}
	_, err = service.RunCommand(context.Background(), runCommandRequest)
	grpcrequire.Error(t, codes.NotFound, err)
}

func TestRunCommandTimeoutKillsProcessGroup(t *testing.T) {
	service, directory := newTestService(t)
	marker := filepath.Join(directory, "marker")
	// The background child would outlive a kill of bash alone.
	runCommandRequest := &pb.RunCommandRequest{Command: "(sleep 2; touch " + marker + ") & echo started; wait", TimeoutSeconds: 1}
	start := time.Now()
	runCommandResponse, err := service.RunCommand(context.Background(), runCommandRequest)
	require.NoError(t, err)
	require.Less(t, time.Since(start), 2*time.Second)
	grpcrequire.Equal(t, &pb.RunCommandResponse{ExitCode: -1, Output: "started\n", TimedOut: true}, runCommandResponse)

	time.Sleep(1500 * time.Millisecond)
	_, err = os.Stat(marker)
	require.True(t, os.IsNotExist(err), "the background child survived the timeout")
}

func TestRunCommandCancelled(t *testing.T) {
	service, _ := newTestService(t)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	runCommandRequest := &pb.RunCommandRequest{Command: "sleep 10"}
	_, err := service.RunCommand(ctx, runCommandRequest)
	grpcrequire.Error(t, codes.DeadlineExceeded, err)
	require.Less(t, time.Since(start), 2*time.Second)
}

func TestRunCommandBackgroundProcessDoesNotBlock(t *testing.T) {
	service, _ := newTestService(t)
	start := time.Now()
	// The background sleep inherits the output pipe.
	runCommandRequest := &pb.RunCommandRequest{Command: "sleep 10 & echo done"}
	runCommandResponse, err := service.RunCommand(context.Background(), runCommandRequest)
	require.NoError(t, err)
	require.Less(t, time.Since(start), 5*time.Second)
	grpcrequire.Equal(t, &pb.RunCommandResponse{Output: "done\n"}, runCommandResponse)
}

func TestRunCommandTerminatedBySignal(t *testing.T) {
	service, _ := newTestService(t)
	runCommandRequest := &pb.RunCommandRequest{Command: "echo dying; kill -TERM $$"}
	runCommandResponse, err := service.RunCommand(context.Background(), runCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.RunCommandResponse{ExitCode: -1, Output: "dying\n"}, runCommandResponse)
}

func TestRunCommandTruncatesOutput(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	service, _ := newTestService(t)
	runCommandRequest := &pb.RunCommandRequest{Command: "printf 'HEAD'; head -c 100000 /dev/zero | tr '\\0' x; printf 'TAIL'"}
	runCommandResponse, err := service.RunCommand(context.Background(), runCommandRequest)
	require.NoError(t, err)
	output := runCommandResponse.GetOutput()
	require.True(t, strings.HasPrefix(output, "HEAD"))
	require.True(t, strings.HasSuffix(output, "TAIL"))
	// Booleans keep a failure from printing 16 KiB of output.
	marker := regexp.MustCompile(`\n\[\.\.\. (\d+) bytes truncated; full output in (\S+) \.\.\.\]\n`).FindStringSubmatch(output)
	require.Len(t, marker, 3)
	require.Equal(t, fmt.Sprint(100008-outputLimit), marker[1])
	require.Less(t, len(output), outputLimit+200)

	// The full output is kept for grepping.
	content, err := os.ReadFile(marker[2])
	require.NoError(t, err)
	require.True(t, string(content) == "HEAD"+strings.Repeat("x", 100000)+"TAIL")
}

func TestCappedBuffer(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	buffer := newCappedBuffer(4)
	for _, chunk := range []string{"ab", "cdef", "ghijklmnop", "q"} {
		_, err := buffer.Write([]byte(chunk))
		require.NoError(t, err)
	}
	require.Equal(t, "abcd\n[... 9 bytes truncated; full output in "+buffer.file.Name()+" ...]\nnopq", buffer.String())
	require.NoError(t, buffer.Close())
	content, err := os.ReadFile(buffer.file.Name())
	require.NoError(t, err)
	require.Equal(t, "abcdefghijklmnopq", string(content))

	// Output that fits saves no file.
	buffer = newCappedBuffer(4)
	_, err = buffer.Write([]byte("abcdefgh"))
	require.NoError(t, err)
	require.Equal(t, "abcdefgh", buffer.String())
	require.Nil(t, buffer.file)

	// Invalid UTF-8 is replaced.
	buffer = newCappedBuffer(4)
	_, err = buffer.Write([]byte{'a', 0xff})
	require.NoError(t, err)
	require.Equal(t, "a\uFFFD", buffer.String())
}

func TestRunCommandWithIDReattaches(t *testing.T) {
	service, directory := newTestService(t)
	marker := filepath.Join(directory, "runs")
	runCommandRequest := &pb.RunCommandRequest{Id: "operations/1", Command: "sleep 1; echo run >> " + marker + "; cat " + marker}

	// The first call ends early: the command goes on without it.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := service.RunCommand(ctx, runCommandRequest)
	grpcrequire.Error(t, codes.DeadlineExceeded, err)

	runCommandResponse, err := service.RunCommand(context.Background(), runCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.RunCommandResponse{Output: "run\n", Attached: true}, runCommandResponse)

	// A finished command is still there to reattach to.
	runCommandResponse, err = service.RunCommand(context.Background(), runCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.RunCommandResponse{Output: "run\n", Attached: true}, runCommandResponse)
}

func TestCancelCommand(t *testing.T) {
	service, _ := newTestService(t)
	runCommandRequest := &pb.RunCommandRequest{Id: "operations/1", Command: "sleep 10"}
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancelCommandRequest := &pb.CancelCommandRequest{Id: "operations/1"}
		_, err := service.CancelCommand(context.Background(), cancelCommandRequest)
		require.NoError(t, err)
	}()
	start := time.Now()
	_, err := service.RunCommand(context.Background(), runCommandRequest)
	grpcrequire.Error(t, codes.Canceled, err)
	require.Less(t, time.Since(start), 2*time.Second)
}
