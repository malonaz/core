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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
)

func TestCreateCommand(t *testing.T) {
	service, directory := newTestService(t)
	writeTestFile(t, filepath.Join(directory, "sub", "file.txt"), "hello")

	command := &pb.Command{Command: "cat sub/file.txt; echo ' world' >&2"}
	createCommandRequest := &pb.CreateCommandRequest{Command: command}
	exited, err := service.CreateCommand(context.Background(), createCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, exitedAs(command, &pb.Command{Output: "hello world\n"}), exited)

	command = &pb.Command{Command: "pwd; exit 3", WorkingDirectory: "sub"}
	createCommandRequest = &pb.CreateCommandRequest{Command: command}
	exited, err = service.CreateCommand(context.Background(), createCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, exitedAs(command, &pb.Command{ExitCode: 3, Output: filepath.Join(directory, "sub") + "\n"}), exited)

	command = &pb.Command{Command: "true", WorkingDirectory: "missing"}
	createCommandRequest = &pb.CreateCommandRequest{Command: command}
	_, err = service.CreateCommand(context.Background(), createCommandRequest)
	grpcrequire.Error(t, codes.NotFound, err)
	require.Contains(t, err.Error(), filepath.Join(directory, "missing"))
	require.NotContains(t, err.Error(), "bash")

	command = &pb.Command{Command: "true", WorkingDirectory: "sub/file.txt"}
	createCommandRequest = &pb.CreateCommandRequest{Command: command}
	_, err = service.CreateCommand(context.Background(), createCommandRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)
	require.Contains(t, err.Error(), filepath.Join(directory, "sub", "file.txt"))
}

func TestCreateCommandTimeoutKillsProcessGroup(t *testing.T) {
	service, directory := newTestService(t)
	marker := filepath.Join(directory, "marker")
	// The background child would outlive a kill of bash alone.
	command := &pb.Command{Command: "(sleep 2; touch " + marker + ") & echo started; wait", TimeoutSeconds: 1}
	start := time.Now()
	createCommandRequest := &pb.CreateCommandRequest{Command: command}
	exited, err := service.CreateCommand(context.Background(), createCommandRequest)
	require.NoError(t, err)
	require.Less(t, time.Since(start), 2*time.Second)
	grpcrequire.Equal(t, exitedAs(command, &pb.Command{ExitCode: -1, Output: "started\n", TimedOut: true}), exited)

	time.Sleep(1500 * time.Millisecond)
	_, err = os.Stat(marker)
	require.True(t, os.IsNotExist(err), "the background child survived the timeout")
}

func TestCreateCommandCancelled(t *testing.T) {
	service, _ := newTestService(t)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	command := &pb.Command{Command: "sleep 10"}
	createCommandRequest := &pb.CreateCommandRequest{Command: command}
	_, err := service.CreateCommand(ctx, createCommandRequest)
	grpcrequire.Error(t, codes.DeadlineExceeded, err)
	require.Less(t, time.Since(start), 2*time.Second)
}

func TestCreateCommandBackgroundProcessDoesNotBlock(t *testing.T) {
	service, _ := newTestService(t)
	start := time.Now()
	// The background sleep inherits the output pipe.
	command := &pb.Command{Command: "sleep 10 & echo done"}
	createCommandRequest := &pb.CreateCommandRequest{Command: command}
	exited, err := service.CreateCommand(context.Background(), createCommandRequest)
	require.NoError(t, err)
	require.Less(t, time.Since(start), 5*time.Second)
	grpcrequire.Equal(t, exitedAs(command, &pb.Command{Output: "done\n"}), exited)
}

func TestCreateCommandTerminatedBySignal(t *testing.T) {
	service, _ := newTestService(t)
	command := &pb.Command{Command: "echo dying; kill -TERM $$"}
	createCommandRequest := &pb.CreateCommandRequest{Command: command}
	exited, err := service.CreateCommand(context.Background(), createCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, exitedAs(command, &pb.Command{ExitCode: -1, Output: "dying\n"}), exited)
}

func TestCreateCommandTruncatesOutput(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	service, _ := newTestService(t)
	command := &pb.Command{Command: "printf 'HEAD'; head -c 100000 /dev/zero | tr '\\0' x; printf 'TAIL'"}
	createCommandRequest := &pb.CreateCommandRequest{Command: command}
	exited, err := service.CreateCommand(context.Background(), createCommandRequest)
	require.NoError(t, err)
	output := exited.GetOutput()
	require.True(t, strings.HasPrefix(output, "HEAD"))
	require.True(t, strings.HasSuffix(output, "TAIL"))
	// Booleans keep a failure from printing 64 KiB of output.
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

func TestCreateCommandWithIDRunsDetached(t *testing.T) {
	retention := commandRetention
	commandRetention = 500 * time.Millisecond
	t.Cleanup(func() { commandRetention = retention })
	service, directory := newTestService(t)
	marker := filepath.Join(directory, "runs")
	command := &pb.Command{Command: "sleep 1; echo run >> " + marker + "; cat " + marker}
	createCommandRequest := &pb.CreateCommandRequest{Command: command, CommandId: "job-1"}

	// The first call ends early: the command goes on without it, and another create under its id is refused.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := service.CreateCommand(ctx, createCommandRequest)
	grpcrequire.Error(t, codes.DeadlineExceeded, err)
	_, err = service.CreateCommand(context.Background(), createCommandRequest)
	grpcrequire.Error(t, codes.AlreadyExists, err)

	// A get reads it running without waiting.
	getCommandRequest := &pb.GetCommandRequest{Name: "commands/job-1"}
	got, err := service.GetCommand(context.Background(), getCommandRequest)
	require.NoError(t, err)
	running := proto.CloneOf(command)
	running.Name, running.State = "commands/job-1", pb.Command_STATE_RUNNING
	grpcrequire.Equal(t, running, got)

	// A caller reattaches while it runs.
	waitCommandRequest := &pb.WaitCommandRequest{Name: "commands/job-1"}
	exited, err := service.WaitCommand(context.Background(), waitCommandRequest)
	require.NoError(t, err)
	expected := exitedAs(command, &pb.Command{Output: "run\n"})
	expected.Name = "commands/job-1"
	grpcrequire.Equal(t, expected, exited)

	// Once exited, the pod keeps it for its retention: a get or wait reads it, and a create is still refused.
	got, err = service.GetCommand(context.Background(), getCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, expected, got)
	exited, err = service.WaitCommand(context.Background(), waitCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, expected, exited)
	_, err = service.CreateCommand(context.Background(), createCommandRequest)
	grpcrequire.Error(t, codes.AlreadyExists, err)

	// Past its retention, the pod forgets it: the same id runs it again.
	require.Eventually(t, func() bool {
		_, err := service.WaitCommand(context.Background(), waitCommandRequest)
		return status.HasCode(err, codes.NotFound)
	}, 2*time.Second, 50*time.Millisecond)
	_, err = service.GetCommand(context.Background(), getCommandRequest)
	grpcrequire.Error(t, codes.NotFound, err)
	exited, err = service.CreateCommand(context.Background(), createCommandRequest)
	require.NoError(t, err)
	expected.Output = "run\nrun\n"
	grpcrequire.Equal(t, expected, exited)
}

func TestGetCommandReadsOutputSoFar(t *testing.T) {
	service, _ := newTestService(t)
	createCommandRequest := &pb.CreateCommandRequest{Command: &pb.Command{Command: "echo started; sleep 10"}, CommandId: "job-1"}
	go service.CreateCommand(context.Background(), createCommandRequest)

	getCommandRequest := &pb.GetCommandRequest{Name: "commands/job-1"}
	require.Eventually(t, func() bool {
		command, err := service.GetCommand(context.Background(), getCommandRequest)
		return err == nil && command.GetOutput() == "started\n"
	}, 2*time.Second, 20*time.Millisecond)
	command, err := service.GetCommand(context.Background(), getCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.Command{Name: "commands/job-1", Command: "echo started; sleep 10", State: pb.Command_STATE_RUNNING, Output: "started\n"}, command)

	_, err = service.CancelCommand(context.Background(), &pb.CancelCommandRequest{Name: "commands/job-1"})
	require.NoError(t, err)
}

func TestCancelCommand(t *testing.T) {
	service, _ := newTestService(t)
	command := &pb.Command{Command: "sleep 10"}
	createCommandRequest := &pb.CreateCommandRequest{Command: command, CommandId: "job-1"}
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancelCommandRequest := &pb.CancelCommandRequest{Name: "commands/job-1"}
		cancelled, err := service.CancelCommand(context.Background(), cancelCommandRequest)
		assert.NoError(t, err)
		assert.Equal(t, pb.Command_STATE_RUNNING, cancelled.GetState())
	}()
	start := time.Now()
	_, err := service.CreateCommand(context.Background(), createCommandRequest)
	grpcrequire.Error(t, codes.Canceled, err)
	require.Less(t, time.Since(start), 2*time.Second)

	// Cancelling it again returns it killed; a name the pod never ran is not found.
	cancelCommandRequest := &pb.CancelCommandRequest{Name: "commands/job-1"}
	cancelled, err := service.CancelCommand(context.Background(), cancelCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.Command{Name: "commands/job-1", Command: "sleep 10", State: pb.Command_STATE_EXITED, ExitCode: -1}, cancelled)
	cancelCommandRequest.Name = "commands/job-2"
	_, err = service.CancelCommand(context.Background(), cancelCommandRequest)
	grpcrequire.Error(t, codes.NotFound, err)
}

// exitedAs is a command as it exited with an outcome's exit code, output and timeout.
func exitedAs(command *pb.Command, outcome *pb.Command) *pb.Command {
	exited := proto.CloneOf(command)
	exited.State = pb.Command_STATE_EXITED
	exited.ExitCode, exited.Output, exited.TimedOut = outcome.GetExitCode(), outcome.GetOutput(), outcome.GetTimedOut()
	return exited
}

func TestCreateCommandConcurrentLimit(t *testing.T) {
	retention := commandRetention
	commandRetention = time.Minute
	t.Cleanup(func() { commandRetention = retention })

	directory := t.TempDir()
	service, err := New(&Opts{Directory: directory, MaxConcurrentCommands: 2})
	require.NoError(t, err)

	inlineCtx, cancelInline := context.WithCancel(context.Background())
	defer cancelInline()
	inlineDone := make(chan error, 1)
	go func() {
		createCommandRequest := &pb.CreateCommandRequest{
			Command: &pb.Command{Command: "echo inline-started; sleep 10"},
		}
		_, runErr := service.CreateCommand(inlineCtx, createCommandRequest)
		inlineDone <- runErr
	}()

	detachedDone := make(chan error, 1)
	go func() {
		createCommandRequest := &pb.CreateCommandRequest{
			CommandId: "job-1",
			Command:   &pb.Command{Command: "echo detached-started; sleep 10"},
		}
		_, runErr := service.CreateCommand(context.Background(), createCommandRequest)
		detachedDone <- runErr
	}()

	require.Eventually(t, func() bool {
		service.commandsMutex.Lock()
		defer service.commandsMutex.Unlock()
		return service.activeCommands == 2
	}, 2*time.Second, 20*time.Millisecond)

	// Both inline and detached commands are rejected once the limit is reached.
	inlineRejectedRequest := &pb.CreateCommandRequest{Command: &pb.Command{Command: "true"}}
	_, err = service.CreateCommand(context.Background(), inlineRejectedRequest)
	grpcrequire.Error(t, codes.ResourceExhausted, err)

	detachedRejectedRequest := &pb.CreateCommandRequest{CommandId: "job-2", Command: &pb.Command{Command: "true"}}
	_, err = service.CreateCommand(context.Background(), detachedRejectedRequest)
	grpcrequire.Error(t, codes.ResourceExhausted, err)

	// Existing detached command ID still returns AlreadyExists even at capacity.
	duplicateRequest := &pb.CreateCommandRequest{CommandId: "job-1", Command: &pb.Command{Command: "true"}}
	_, err = service.CreateCommand(context.Background(), duplicateRequest)
	grpcrequire.Error(t, codes.AlreadyExists, err)

	// Cancelling the detached command releases its slot immediately, well before commandRetention.
	cancelCommandRequest := &pb.CancelCommandRequest{Name: "commands/job-1"}
	_, err = service.CancelCommand(context.Background(), cancelCommandRequest)
	require.NoError(t, err)
	grpcrequire.Error(t, codes.Canceled, <-detachedDone)

	// The exited detached command is still retained, yet its execution slot is free.
	replacementCommand := &pb.Command{Command: "echo ok"}
	replacementRequest := &pb.CreateCommandRequest{CommandId: "job-2", Command: replacementCommand}
	exited, err := service.CreateCommand(context.Background(), replacementRequest)
	require.NoError(t, err)
	expected := exitedAs(replacementCommand, &pb.Command{Output: "ok\n"})
	expected.Name = "commands/job-2"
	grpcrequire.Equal(t, expected, exited)

	cancelInline()
	grpcrequire.Error(t, codes.Canceled, <-inlineDone)
	require.Eventually(t, func() bool {
		service.commandsMutex.Lock()
		defer service.commandsMutex.Unlock()
		return service.activeCommands == 0
	}, 2*time.Second, 20*time.Millisecond)
}

func TestCreateCommandMaxTimeoutClamp(t *testing.T) {
	service, err := New(&Opts{Directory: t.TempDir(), MaxCommandTimeout: 400 * time.Millisecond})
	require.NoError(t, err)

	command := &pb.Command{Command: "echo started; sleep 10", TimeoutSeconds: 60}
	createCommandRequest := &pb.CreateCommandRequest{Command: command}
	start := time.Now()
	exited, err := service.CreateCommand(context.Background(), createCommandRequest)
	require.NoError(t, err)
	require.Less(t, time.Since(start), 2*time.Second)
	grpcrequire.Equal(t, exitedAs(command, &pb.Command{ExitCode: -1, Output: "started\n", TimedOut: true}), exited)
}
