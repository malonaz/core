package workspace_service

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/creack/pty"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

// newTestGRPCClient starts a real in-process gRPC server serving WorkspaceService so
// AttachTerminal bidirectional streams exercise real gRPC framing and lifecycle.
func newTestGRPCClient(t *testing.T) (*Service, pb.WorkspaceServiceClient, string, func()) {
	t.Helper()
	service, directory := newTestService(t)
	stopService, err := service.Start(context.Background(), nil)
	require.NoError(t, err)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer()
	pb.RegisterWorkspaceServiceServer(grpcServer, service)
	go func() {
		_ = grpcServer.Serve(listener)
	}()

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = conn.Close()
		stopService()
		grpcServer.GracefulStop()
		_ = listener.Close()
	})
	return service, pb.NewWorkspaceServiceClient(conn), directory, stopService
}

func attachStream(t *testing.T, ctx context.Context, client pb.WorkspaceServiceClient, name string, size *workspacepb.TerminalSize) pb.WorkspaceService_AttachTerminalClient {
	t.Helper()
	stream, err := client.AttachTerminal(ctx)
	require.NoError(t, err)
	attachRequest := &pb.AttachTerminalRequest{
		Content: &pb.AttachTerminalRequest_Configuration{
			Configuration: &pb.AttachTerminalConfiguration{Name: name, Size: size},
		},
	}
	require.NoError(t, stream.Send(attachRequest))
	return stream
}

func readUntilContains(t *testing.T, stream pb.WorkspaceService_AttachTerminalClient, needle string) string {
	t.Helper()
	var buf bytes.Buffer
	for {
		response, err := stream.Recv()
		require.NoError(t, err)
		switch payload := response.GetPayload().(type) {
		case *pb.AttachTerminalResponse_Replay:
			buf.Write(payload.Replay)
		case *pb.AttachTerminalResponse_Stdout:
			buf.Write(payload.Stdout)
		case *pb.AttachTerminalResponse_Exit:
			t.Fatalf("terminal exited before %q appeared; output so far: %q; exit: %v", needle, buf.String(), payload.Exit)
		}
		if strings.Contains(buf.String(), needle) {
			return buf.String()
		}
	}
}

func readUntilExit(t *testing.T, stream pb.WorkspaceService_AttachTerminalClient) (string, string, *workspacepb.TerminalExit) {
	t.Helper()
	var replayBuf, stdoutBuf bytes.Buffer
	var exitStatus *workspacepb.TerminalExit
	for {
		response, err := stream.Recv()
		if err == io.EOF {
			return replayBuf.String(), stdoutBuf.String(), exitStatus
		}
		require.NoError(t, err)
		switch payload := response.GetPayload().(type) {
		case *pb.AttachTerminalResponse_Replay:
			replayBuf.Write(payload.Replay)
		case *pb.AttachTerminalResponse_Stdout:
			stdoutBuf.Write(payload.Stdout)
		case *pb.AttachTerminalResponse_Exit:
			exitStatus = payload.Exit
		}
	}
}

func TestTerminalCreateGetListAndEnv(t *testing.T) {
	_, client, directory, _ := newTestGRPCClient(t)
	ctx := context.Background()
	subDir := filepath.Join(directory, "sub")
	require.NoError(t, os.MkdirAll(subDir, 0o755))

	// Pod secrets set via UpdateEnvironment must be exposed in terminals.
	updateEnvironmentRequest := &pb.UpdateEnvironmentRequest{
		Environment: &pb.Environment{
			Name:    "environment",
			Secrets: []*pb.Secret{{EnvVar: "SECRET_TOKEN", Value: []byte("s3cr3t")}},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"secrets"}},
	}
	_, err := client.UpdateEnvironment(ctx, updateEnvironmentRequest)
	require.NoError(t, err)

	createRequest := &pb.CreateTerminalRequest{
		TerminalId: "env-check",
		Terminal: &workspacepb.Terminal{
			Command:          []string{"sh", "-c", "printf 'DIR=%s TERM=%s SECRET=%s EXTRA=%s\\n' \"$PWD\" \"$TERM\" \"$SECRET_TOKEN\" \"$EXTRA_VAR\""},
			WorkingDirectory: "sub",
			Term:             "xterm-ghostty",
			Env:              map[string]string{"EXTRA_VAR": "custom-val"},
			Size:             &workspacepb.TerminalSize{Cols: 100, Rows: 30, WidthPx: 1000, HeightPx: 600},
		},
	}
	created, err := client.CreateTerminal(ctx, createRequest)
	require.NoError(t, err)
	require.NotNil(t, created.GetCreateTime())

	expectedBase := &workspacepb.Terminal{
		Name:             "terminals/env-check",
		Command:          createRequest.GetTerminal().GetCommand(),
		WorkingDirectory: subDir,
		Term:             "xterm-ghostty",
		Size:             &workspacepb.TerminalSize{Cols: 100, Rows: 30, WidthPx: 1000, HeightPx: 600},
		State:            workspacepb.Terminal_STATE_RUNNING,
	}
	// Env is INPUT_ONLY and must never be returned.
	require.Empty(t, cmp.Diff(expectedBase, created, protocmp.Transform(), protocmp.IgnoreFields(&workspacepb.Terminal{}, "create_time", "exit_time", "state", "exit_status")))

	stream := attachStream(t, ctx, client, "terminals/env-check", nil)
	replay, stdout, exitStatus := readUntilExit(t, stream)
	combined := replay + stdout
	require.Contains(t, combined, "DIR="+subDir+" TERM=xterm-ghostty SECRET=s3cr3t EXTRA=custom-val")
	grpcrequire.Equal(t, &workspacepb.TerminalExit{Reason: workspacepb.TerminalExit_REASON_EXITED, Code: 0}, exitStatus)

	getRequest := &pb.GetTerminalRequest{Name: "terminals/env-check"}
	got, err := client.GetTerminal(ctx, getRequest)
	require.NoError(t, err)
	require.NotNil(t, got.GetExitTime())
	expectedExited := &workspacepb.Terminal{
		Name:             "terminals/env-check",
		Command:          createRequest.GetTerminal().GetCommand(),
		WorkingDirectory: subDir,
		Term:             "xterm-ghostty",
		Size:             &workspacepb.TerminalSize{Cols: 100, Rows: 30, WidthPx: 1000, HeightPx: 600},
		State:            workspacepb.Terminal_STATE_EXITED,
		ExitStatus:       &workspacepb.TerminalExit{Reason: workspacepb.TerminalExit_REASON_EXITED, Code: 0},
	}
	require.Empty(t, cmp.Diff(expectedExited, got, protocmp.Transform(), protocmp.IgnoreFields(&workspacepb.Terminal{}, "create_time", "exit_time")))

	listTerminalsRequest := &pb.ListTerminalsRequest{}
	listResponse, err := client.ListTerminals(ctx, listTerminalsRequest)
	require.NoError(t, err)
	require.Len(t, listResponse.GetTerminals(), 1)
	require.Empty(t, cmp.Diff(expectedExited, listResponse.GetTerminals()[0], protocmp.Transform(), protocmp.IgnoreFields(&workspacepb.Terminal{}, "create_time", "exit_time")))

	// Failure paths.
	_, err = client.CreateTerminal(ctx, createRequest)
	grpcrequire.Error(t, codes.AlreadyExists, err)

	createTerminalRequest := &pb.CreateTerminalRequest{
		Terminal: &workspacepb.Terminal{WorkingDirectory: "does-not-exist"},
	}
	_, err = client.CreateTerminal(ctx, createTerminalRequest)
	grpcrequire.Error(t, codes.NotFound, err)

	filePath := filepath.Join(directory, "plain-file")
	writeTestFile(t, filePath, "x")
	createTerminalRequest2 := &pb.CreateTerminalRequest{
		Terminal: &workspacepb.Terminal{WorkingDirectory: "plain-file"},
	}
	_, err = client.CreateTerminal(ctx, createTerminalRequest2)
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	createTerminalRequest3 := &pb.CreateTerminalRequest{
		Terminal: &workspacepb.Terminal{Env: map[string]string{"BAD": "a\x00b"}},
	}
	_, err = client.CreateTerminal(ctx, createTerminalRequest3)
	grpcrequire.Error(t, codes.InvalidArgument, err)

	getTerminalRequest := &pb.GetTerminalRequest{Name: "terminals/missing"}
	_, err = client.GetTerminal(ctx, getTerminalRequest)
	grpcrequire.Error(t, codes.NotFound, err)
}

func TestTerminalInteractiveIOAndResize(t *testing.T) {
	service, client, _, _ := newTestGRPCClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	createTerminalRequest := &pb.CreateTerminalRequest{
		TerminalId: "shell",
		Terminal:   &workspacepb.Terminal{Command: []string{"sh"}},
	}
	created, err := client.CreateTerminal(ctx, createTerminalRequest)
	require.NoError(t, err)
	require.Equal(t, "terminals/shell", created.GetName())

	initialSize := &workspacepb.TerminalSize{Cols: 100, Rows: 30, WidthPx: 800, HeightPx: 600}
	stream := attachStream(t, ctx, client, "terminals/shell", initialSize)
	// First frame is replay confirmation.
	firstResp, err := stream.Recv()
	require.NoError(t, err)
	_, isReplay := firstResp.GetPayload().(*pb.AttachTerminalResponse_Replay)
	require.True(t, isReplay)

	attachTerminalRequest := &pb.AttachTerminalRequest{
		Content: &pb.AttachTerminalRequest_Stdin{Stdin: []byte("stty size\n")},
	}
	require.NoError(t, stream.Send(attachTerminalRequest))
	readUntilContains(t, stream, "30 100")

	// Resize with pixel dimensions and verify both PTY winsize ioctl and GetTerminal.
	resized := &workspacepb.TerminalSize{Cols: 120, Rows: 40, WidthPx: 1200, HeightPx: 900}
	attachTerminalRequest2 := &pb.AttachTerminalRequest{
		Content: &pb.AttachTerminalRequest_Size{Size: resized},
	}
	require.NoError(t, stream.Send(attachTerminalRequest2))

	require.Eventually(t, func() bool {
		getTerminalRequest := &pb.GetTerminalRequest{Name: "terminals/shell"}
		got, err := client.GetTerminal(ctx, getTerminalRequest)
		return err == nil && cmp.Equal(resized, got.GetSize(), protocmp.Transform())
	}, 2*time.Second, 20*time.Millisecond)

	managed, err := service.getTerminal("terminals/shell")
	require.NoError(t, err)
	winsize, err := pty.GetsizeFull(managed.ptmx)
	require.NoError(t, err)
	require.Equal(t, &pty.Winsize{Rows: 40, Cols: 120, X: 1200, Y: 900}, winsize)

	attachTerminalRequest3 := &pb.AttachTerminalRequest{
		Content: &pb.AttachTerminalRequest_Stdin{Stdin: []byte("stty size; exit 0\n")},
	}
	require.NoError(t, stream.Send(attachTerminalRequest3))
	_, stdout, exitStatus := readUntilExit(t, stream)
	require.Contains(t, stdout, "40 120")
	grpcrequire.Equal(t, &workspacepb.TerminalExit{Reason: workspacepb.TerminalExit_REASON_EXITED, Code: 0}, exitStatus)
}

func TestTerminalDetachAndReattachReplay(t *testing.T) {
	_, client, _, _ := newTestGRPCClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	createTerminalRequest := &pb.CreateTerminalRequest{
		TerminalId: "persist",
		Terminal:   &workspacepb.Terminal{Command: []string{"sh"}},
	}
	_, err := client.CreateTerminal(ctx, createTerminalRequest)
	require.NoError(t, err)

	// Client 1 attaches, runs a command, and explicitly detaches via CloseSend.
	stream1 := attachStream(t, ctx, client, "terminals/persist", nil)
	attachTerminalRequest := &pb.AttachTerminalRequest{
		Content: &pb.AttachTerminalRequest_Stdin{Stdin: []byte("echo BEFORE_DETACH\n")},
	}
	require.NoError(t, stream1.Send(attachTerminalRequest))
	readUntilContains(t, stream1, "BEFORE_DETACH")

	require.NoError(t, stream1.CloseSend())
	for {
		_, err := stream1.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
	}

	require.Eventually(t, func() bool {
		getTerminalRequest := &pb.GetTerminalRequest{Name: "terminals/persist"}
		got, err := client.GetTerminal(ctx, getTerminalRequest)
		return err == nil && got.GetState() == workspacepb.Terminal_STATE_RUNNING && got.GetAttachedCount() == 0
	}, 2*time.Second, 20*time.Millisecond)

	// Client 2 reattaches and receives scrollback replay containing BEFORE_DETACH,
	// then disconnects via CloseSend (EOF) leaving the shell running.
	stream2 := attachStream(t, ctx, client, "terminals/persist", nil)
	var replayBuf bytes.Buffer
	for {
		resp, err := stream2.Recv()
		require.NoError(t, err)
		if replay, ok := resp.GetPayload().(*pb.AttachTerminalResponse_Replay); ok {
			replayBuf.Write(replay.Replay)
			if strings.Contains(replayBuf.String(), "BEFORE_DETACH") {
				break
			}
		} else {
			t.Fatalf("expected replay containing BEFORE_DETACH before live output, got %T", resp.GetPayload())
		}
	}
	require.NoError(t, stream2.CloseSend())
	for {
		_, err := stream2.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
	}

	require.Eventually(t, func() bool {
		getTerminalRequest := &pb.GetTerminalRequest{Name: "terminals/persist"}
		got, err := client.GetTerminal(ctx, getTerminalRequest)
		return err == nil && got.GetState() == workspacepb.Terminal_STATE_RUNNING && got.GetAttachedCount() == 0
	}, 2*time.Second, 20*time.Millisecond)

	// Client 3 attaches and cleanly exits the still-running shell.
	stream3 := attachStream(t, ctx, client, "terminals/persist", nil)
	attachTerminalRequest2 := &pb.AttachTerminalRequest{
		Content: &pb.AttachTerminalRequest_Stdin{Stdin: []byte("echo STILL_ALIVE; exit 0\n")},
	}
	require.NoError(t, stream3.Send(attachTerminalRequest2))
	replay, stdout, exitStatus := readUntilExit(t, stream3)
	require.Contains(t, replay, "BEFORE_DETACH")
	require.Contains(t, stdout, "STILL_ALIVE")
	grpcrequire.Equal(t, &workspacepb.TerminalExit{Reason: workspacepb.TerminalExit_REASON_EXITED, Code: 0}, exitStatus)
}

func TestTerminalMultiAttachFanoutAndLastResizeWins(t *testing.T) {
	_, client, _, _ := newTestGRPCClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	createTerminalRequest := &pb.CreateTerminalRequest{
		TerminalId: "pair",
		Terminal:   &workspacepb.Terminal{Command: []string{"sh"}},
	}
	_, err := client.CreateTerminal(ctx, createTerminalRequest)
	require.NoError(t, err)

	stream1 := attachStream(t, ctx, client, "terminals/pair", &workspacepb.TerminalSize{Cols: 90, Rows: 25})
	_, err = stream1.Recv()
	require.NoError(t, err)

	stream2 := attachStream(t, ctx, client, "terminals/pair", &workspacepb.TerminalSize{Cols: 110, Rows: 35, WidthPx: 990, HeightPx: 700})
	_, err = stream2.Recv()
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		getTerminalRequest := &pb.GetTerminalRequest{Name: "terminals/pair"}
		got, err := client.GetTerminal(ctx, getTerminalRequest)
		return err == nil && got.GetAttachedCount() == 2 &&
			cmp.Equal(&workspacepb.TerminalSize{Cols: 110, Rows: 35, WidthPx: 990, HeightPx: 700}, got.GetSize(), protocmp.Transform())
	}, 2*time.Second, 20*time.Millisecond)

	// Input from client 1 fans out to both client 1 and client 2.
	attachTerminalRequest := &pb.AttachTerminalRequest{
		Content: &pb.AttachTerminalRequest_Stdin{Stdin: []byte("echo SHARED_OUTPUT\n")},
	}
	require.NoError(t, stream1.Send(attachTerminalRequest))
	readUntilContains(t, stream1, "SHARED_OUTPUT")
	readUntilContains(t, stream2, "SHARED_OUTPUT")

	// Detach client 1 via CloseSend; client 2 stays attached and receives exit.
	require.NoError(t, stream1.CloseSend())
	require.Eventually(t, func() bool {
		getTerminalRequest := &pb.GetTerminalRequest{Name: "terminals/pair"}
		got, err := client.GetTerminal(ctx, getTerminalRequest)
		return err == nil && got.GetAttachedCount() == 1
	}, 2*time.Second, 20*time.Millisecond)

	attachTerminalRequest2 := &pb.AttachTerminalRequest{
		Content: &pb.AttachTerminalRequest_Stdin{Stdin: []byte("exit 0\n")},
	}
	require.NoError(t, stream2.Send(attachTerminalRequest2))
	_, _, exitStatus := readUntilExit(t, stream2)
	grpcrequire.Equal(t, &workspacepb.TerminalExit{Reason: workspacepb.TerminalExit_REASON_EXITED, Code: 0}, exitStatus)
}

func TestTerminalExitCodeAndSignalExit(t *testing.T) {
	_, client, _, _ := newTestGRPCClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Non-zero exit code.
	createTerminalRequest := &pb.CreateTerminalRequest{
		TerminalId: "exit-code",
		Terminal:   &workspacepb.Terminal{Command: []string{"sh", "-c", "echo FAILING; exit 7"}},
	}
	_, err := client.CreateTerminal(ctx, createTerminalRequest)
	require.NoError(t, err)
	stream := attachStream(t, ctx, client, "terminals/exit-code", nil)
	replay, stdout, exitStatus := readUntilExit(t, stream)
	require.Contains(t, replay+stdout, "FAILING")
	grpcrequire.Equal(t, &workspacepb.TerminalExit{Reason: workspacepb.TerminalExit_REASON_EXITED, Code: 7}, exitStatus)

	// Late attach to an already-exited terminal replays scrollback and emits exit immediately.
	lateStream := attachStream(t, ctx, client, "terminals/exit-code", nil)
	lateReplay, lateStdout, lateExit := readUntilExit(t, lateStream)
	require.Contains(t, lateReplay, "FAILING")
	require.Empty(t, lateStdout)
	grpcrequire.Equal(t, &workspacepb.TerminalExit{Reason: workspacepb.TerminalExit_REASON_EXITED, Code: 7}, lateExit)

	// Signal termination.
	createTerminalRequest2 := &pb.CreateTerminalRequest{
		TerminalId: "signaled",
		Terminal:   &workspacepb.Terminal{Command: []string{"sh", "-c", "echo DYING; kill -TERM $$"}},
	}
	_, err = client.CreateTerminal(ctx, createTerminalRequest2)
	require.NoError(t, err)
	sigStream := attachStream(t, ctx, client, "terminals/signaled", nil)
	sigReplay, sigStdout, sigExit := readUntilExit(t, sigStream)
	require.Contains(t, sigReplay+sigStdout, "DYING")
	grpcrequire.Equal(t, &workspacepb.TerminalExit{
		Reason:     workspacepb.TerminalExit_REASON_SIGNALED,
		Code:       -1,
		Signal:     15,
		SignalName: "SIGTERM",
	}, sigExit)
}

func TestTerminalDeleteSIGHUPAndSIGKILLGrace(t *testing.T) {
	origGrace := deleteGracePeriod
	deleteGracePeriod = 200 * time.Millisecond
	t.Cleanup(func() { deleteGracePeriod = origGrace })

	_, client, directory, _ := newTestGRPCClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Case 1: process responds to SIGHUP immediately.
	createTerminalRequest := &pb.CreateTerminalRequest{
		TerminalId: "hup-target",
		Terminal:   &workspacepb.Terminal{Command: []string{"sh", "-c", "echo READY_HUP; sleep 30"}},
	}
	_, err := client.CreateTerminal(ctx, createTerminalRequest)
	require.NoError(t, err)
	hupStream := attachStream(t, ctx, client, "terminals/hup-target", nil)
	readUntilContains(t, hupStream, "READY_HUP")

	deleteTerminalRequest := &pb.DeleteTerminalRequest{Name: "terminals/hup-target"}
	_, err = client.DeleteTerminal(ctx, deleteTerminalRequest)
	require.NoError(t, err)
	_, _, hupExit := readUntilExit(t, hupStream)
	grpcrequire.Equal(t, &workspacepb.TerminalExit{
		Reason:     workspacepb.TerminalExit_REASON_DELETED,
		Code:       -1,
		Signal:     1,
		SignalName: "SIGHUP",
	}, hupExit)

	getTerminalRequest := &pb.GetTerminalRequest{Name: "terminals/hup-target"}
	_, err = client.GetTerminal(ctx, getTerminalRequest)
	grpcrequire.Error(t, codes.NotFound, err)

	// Case 2: process traps/ignores SIGHUP and spawns a background child; DeleteTerminal
	// escalates to SIGKILL on the whole process group after deleteGracePeriod.
	marker := filepath.Join(directory, "survivor")
	createTerminalRequest2 := &pb.CreateTerminalRequest{
		TerminalId: "kill-target",
		Terminal: &workspacepb.Terminal{
			Command: []string{"sh", "-c", `trap "" HUP; (sleep 1; touch ` + marker + `) & echo READY_KILL; sleep 30`},
		},
	}
	_, err = client.CreateTerminal(ctx, createTerminalRequest2)
	require.NoError(t, err)
	killStream := attachStream(t, ctx, client, "terminals/kill-target", nil)
	readUntilContains(t, killStream, "READY_KILL")

	start := time.Now()
	deleteTerminalRequest2 := &pb.DeleteTerminalRequest{Name: "terminals/kill-target"}
	_, err = client.DeleteTerminal(ctx, deleteTerminalRequest2)
	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(start), 180*time.Millisecond)
	_, _, killExit := readUntilExit(t, killStream)
	grpcrequire.Equal(t, &workspacepb.TerminalExit{
		Reason:     workspacepb.TerminalExit_REASON_DELETED,
		Code:       -1,
		Signal:     9,
		SignalName: "SIGKILL",
	}, killExit)

	time.Sleep(1200 * time.Millisecond)
	_, err = os.Stat(marker)
	require.True(t, os.IsNotExist(err), "background child survived DeleteTerminal SIGKILL")

	// Case 3: deleting a missing terminal obeys allow_missing.
	deleteTerminalRequest3 := &pb.DeleteTerminalRequest{Name: "terminals/missing"}
	_, err = client.DeleteTerminal(ctx, deleteTerminalRequest3)
	grpcrequire.Error(t, codes.NotFound, err)
	deleteTerminalRequest4 := &pb.DeleteTerminalRequest{Name: "terminals/missing", AllowMissing: true}
	_, err = client.DeleteTerminal(ctx, deleteTerminalRequest4)
	require.NoError(t, err)
}

func TestTerminalShutdownWorkspaceStopped(t *testing.T) {
	origGrace := shutdownGracePeriod
	shutdownGracePeriod = 200 * time.Millisecond
	t.Cleanup(func() { shutdownGracePeriod = origGrace })

	_, client, _, stopService := newTestGRPCClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	createTerminalRequest := &pb.CreateTerminalRequest{
		TerminalId: "stopping",
		Terminal:   &workspacepb.Terminal{Command: []string{"sh", "-c", "echo RUNNING; sleep 30"}},
	}
	_, err := client.CreateTerminal(ctx, createTerminalRequest)
	require.NoError(t, err)
	stream := attachStream(t, ctx, client, "terminals/stopping", nil)
	readUntilContains(t, stream, "RUNNING")

	stopService()

	_, _, exitStatus := readUntilExit(t, stream)
	require.NotNil(t, exitStatus)
	require.Equal(t, workspacepb.TerminalExit_REASON_WORKSPACE_STOPPED, exitStatus.GetReason())

	createTerminalRequest2 := &pb.CreateTerminalRequest{
		Terminal: &workspacepb.Terminal{Command: []string{"sh"}},
	}
	_, err = client.CreateTerminal(ctx, createTerminalRequest2)
	grpcrequire.Error(t, codes.Unavailable, err)
}

func TestTerminalAttachErrors(t *testing.T) {
	service, client, _, _ := newTestGRPCClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Immediate EOF without attach.
	eofStream, err := client.AttachTerminal(ctx)
	require.NoError(t, err)
	require.NoError(t, eofStream.CloseSend())
	_, err = eofStream.Recv()
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// Stdin before configuration.
	badFirst, err := client.AttachTerminal(ctx)
	require.NoError(t, err)
	attachTerminalRequest := &pb.AttachTerminalRequest{
		Content: &pb.AttachTerminalRequest_Stdin{Stdin: []byte("hi")},
	}
	require.NoError(t, badFirst.Send(attachTerminalRequest))
	_, err = badFirst.Recv()
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// Missing terminal.
	missingStream := attachStream(t, ctx, client, "terminals/nope", nil)
	_, err = missingStream.Recv()
	grpcrequire.Error(t, codes.NotFound, err)

	// Second configuration mid-stream.
	createTerminalRequest := &pb.CreateTerminalRequest{
		TerminalId: "dup-attach",
		Terminal:   &workspacepb.Terminal{Command: []string{"sh", "-c", "echo HI; sleep 30"}},
	}
	_, err = client.CreateTerminal(ctx, createTerminalRequest)
	require.NoError(t, err)
	dupStream := attachStream(t, ctx, client, "terminals/dup-attach", nil)
	readUntilContains(t, dupStream, "HI")
	attachTerminalRequest2 := &pb.AttachTerminalRequest{
		Content: &pb.AttachTerminalRequest_Configuration{
			Configuration: &pb.AttachTerminalConfiguration{Name: "terminals/dup-attach"},
		},
	}
	require.NoError(t, dupStream.Send(attachTerminalRequest2))
	_, err = dupStream.Recv()
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// Slow subscriber eviction surfaces ResourceExhausted over gRPC.
	service.subscriberBufferSize = 1
	createTerminalRequest2 := &pb.CreateTerminalRequest{
		TerminalId: "flood",
		Terminal:   &workspacepb.Terminal{Command: []string{"sh", "-c", "sleep 0.1; i=0; while [ $i -lt 500 ]; do echo line-$i; i=$((i+1)); done"}},
	}
	_, err = client.CreateTerminal(ctx, createTerminalRequest2)
	require.NoError(t, err)
	slowStream := attachStream(t, ctx, client, "terminals/flood", nil)
	// Wait for the flood to overflow the 1-slot subscriber channel before reading.
	time.Sleep(400 * time.Millisecond)
	var gotErr error
	for {
		_, err := slowStream.Recv()
		if err != nil {
			gotErr = err
			break
		}
	}
	grpcrequire.Error(t, codes.ResourceExhausted, gotErr)
}

func TestTerminalExitRaceWithStdinAndResize(t *testing.T) {
	service, client, _, _ := newTestGRPCClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Exercise real short-lived terminals under concurrent stdin and resize writes:
	// PTY close races must never surface as codes.Internal.
	for iteration := range 15 {
		terminalID := fmt.Sprintf("short-%d", iteration)
		createRequest := &pb.CreateTerminalRequest{
			TerminalId: terminalID,
			Terminal:   &workspacepb.Terminal{Command: []string{"sh", "-c", "echo SHORT; exit 0"}},
		}
		_, err := client.CreateTerminal(ctx, createRequest)
		require.NoError(t, err)

		stream := attachStream(t, ctx, client, "terminals/"+terminalID, &workspacepb.TerminalSize{Cols: 90, Rows: 25})
		var sendWG sync.WaitGroup
		sendWG.Add(1)
		go func() {
			defer sendWG.Done()
			for step := range 20 {
				attachTerminalRequest := &pb.AttachTerminalRequest{
					Content: &pb.AttachTerminalRequest_Stdin{Stdin: []byte("x")},
				}
				if err := stream.Send(attachTerminalRequest); err != nil {
					return
				}
				attachTerminalRequest2 := &pb.AttachTerminalRequest{
					Content: &pb.AttachTerminalRequest_Size{
						Size: &workspacepb.TerminalSize{Cols: uint32(80 + step), Rows: 24},
					},
				}
				if err := stream.Send(attachTerminalRequest2); err != nil {
					return
				}
			}
		}()

		_, _, exitStatus := readUntilExit(t, stream)
		sendWG.Wait()
		grpcrequire.Equal(t, &workspacepb.TerminalExit{
			Reason: workspacepb.TerminalExit_REASON_EXITED,
			Code:   0,
		}, exitStatus)
	}

	// Deterministic window: PTY closed before finish() marks terminal closed.
	// Trapping HUP keeps the child alive after closePTY() so terminal.isClosed() stays false
	// while stdin and resize hit os.ErrClosed / syscall.EBADF.
	createRequest := &pb.CreateTerminalRequest{
		TerminalId: "preclosed-pty",
		Terminal:   &workspacepb.Terminal{Command: []string{"sh", "-c", `trap "" HUP; echo READY; sleep 30`}},
	}
	_, err := client.CreateTerminal(ctx, createRequest)
	require.NoError(t, err)

	managed, err := service.getTerminal("terminals/preclosed-pty")
	require.NoError(t, err)

	// Wait for process startup, then close the PTY master before finish() runs.
	stream := attachStream(t, ctx, client, "terminals/preclosed-pty", nil)
	readUntilContains(t, stream, "READY")

	managed.closePTY()
	require.False(t, managed.isClosed())

	// Mid-stream stdin and resize on the closed PTY must not abort with codes.Internal;
	// instead the stream delivers the authoritative TerminalExit once the process exits.
	attachTerminalRequest := &pb.AttachTerminalRequest{
		Content: &pb.AttachTerminalRequest_Stdin{Stdin: []byte("ignored\n")},
	}
	require.NoError(t, stream.Send(attachTerminalRequest))
	attachTerminalRequest2 := &pb.AttachTerminalRequest{
		Content: &pb.AttachTerminalRequest_Size{
			Size: &workspacepb.TerminalSize{Cols: 100, Rows: 30},
		},
	}
	require.NoError(t, stream.Send(attachTerminalRequest2))

	// Initial resize during attach while PTY is already closed must also ignore PTY-closed errors.
	lateStream := attachStream(t, ctx, client, "terminals/preclosed-pty", &workspacepb.TerminalSize{Cols: 110, Rows: 35})
	readUntilContains(t, lateStream, "READY")

	managed.terminate(150*time.Millisecond, true, false)

	expectedDeletedExit := &workspacepb.TerminalExit{
		Reason:     workspacepb.TerminalExit_REASON_DELETED,
		Code:       -1,
		Signal:     9,
		SignalName: "SIGKILL",
	}
	_, _, exitStatus := readUntilExit(t, stream)
	grpcrequire.Equal(t, expectedDeletedExit, exitStatus)

	_, _, lateExitStatus := readUntilExit(t, lateStream)
	grpcrequire.Equal(t, expectedDeletedExit, lateExitStatus)
}

func TestTerminalSizeValidation(t *testing.T) {
	_, client, _, _ := newTestGRPCClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	invalidSizes := []struct {
		name string
		size *workspacepb.TerminalSize
	}{
		{name: "zero_cols", size: &workspacepb.TerminalSize{Cols: 0, Rows: 24}},
		{name: "zero_rows", size: &workspacepb.TerminalSize{Cols: 80, Rows: 0}},
		{name: "overflow_cols", size: &workspacepb.TerminalSize{Cols: 65536, Rows: 24}},
		{name: "too_many_rows", size: &workspacepb.TerminalSize{Cols: 80, Rows: 10001}},
		{name: "overflow_width_px", size: &workspacepb.TerminalSize{Cols: 80, Rows: 24, WidthPx: 70000}},
		{name: "overflow_height_px", size: &workspacepb.TerminalSize{Cols: 80, Rows: 24, HeightPx: 70000}},
	}

	// 1. CreateTerminal rejects invalid sizes.
	for _, testCase := range invalidSizes {
		t.Run("create/"+testCase.name, func(t *testing.T) {
			createRequest := &pb.CreateTerminalRequest{
				Terminal: &workspacepb.Terminal{
					Command: []string{"sh"},
					Size:    testCase.size,
				},
			}
			_, err := client.CreateTerminal(ctx, createRequest)
			grpcrequire.Error(t, codes.InvalidArgument, err)
		})
	}

	// Create a valid running terminal to test AttachTerminal initial size and mid-stream resize.
	createRequest := &pb.CreateTerminalRequest{
		TerminalId: "size-target",
		Terminal:   &workspacepb.Terminal{Command: []string{"sh", "-c", "echo READY_SIZE; sleep 30"}},
	}
	_, err := client.CreateTerminal(ctx, createRequest)
	require.NoError(t, err)

	// 2. AttachTerminal rejects invalid initial attach.size before subscribing/resizing.
	for _, testCase := range invalidSizes {
		t.Run("attach/"+testCase.name, func(t *testing.T) {
			stream := attachStream(t, ctx, client, "terminals/size-target", testCase.size)
			_, err := stream.Recv()
			grpcrequire.Error(t, codes.InvalidArgument, err)
		})
	}

	// 3. AttachTerminal rejects invalid mid-stream resize frames (including nil).
	resizeCases := append(invalidSizes, struct {
		name string
		size *workspacepb.TerminalSize
	}{name: "nil_size", size: nil})
	for _, testCase := range resizeCases {
		t.Run("resize/"+testCase.name, func(t *testing.T) {
			stream := attachStream(t, ctx, client, "terminals/size-target", nil)
			_, err := stream.Recv()
			require.NoError(t, err)

			resizeRequest := &pb.AttachTerminalRequest{
				Content: &pb.AttachTerminalRequest_Size{Size: testCase.size},
			}
			require.NoError(t, stream.Send(resizeRequest))
			_, err = stream.Recv()
			grpcrequire.Error(t, codes.InvalidArgument, err)
		})
	}

	// Verify maximum valid dimensions pass validation and convert cleanly without uint16 overflow.
	maxSize := &workspacepb.TerminalSize{Cols: 10000, Rows: 10000, WidthPx: 65535, HeightPx: 65535}
	require.NoError(t, validateTerminalSize(maxSize))
	require.Equal(t, &pty.Winsize{Cols: 10000, Rows: 10000, X: 65535, Y: 65535}, toWinsize(maxSize))
}

func TestTerminalShutdownWaitsForPendingCreates(t *testing.T) {
	service, client, _, stopService := newTestGRPCClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Deterministically hold an in-flight create and verify shutdownTerminals waits for it.
	service.terminalsMutex.Lock()
	service.pendingCreates.Add(1)
	service.terminalsMutex.Unlock()

	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		stopService()
	}()

	select {
	case <-shutdownDone:
		t.Fatal("shutdownTerminals returned before in-flight CreateTerminal completed")
	case <-time.After(100 * time.Millisecond):
	}

	// Once shuttingDown is set, new CreateTerminal calls are rejected immediately.
	createRequest := &pb.CreateTerminalRequest{
		Terminal: &workspacepb.Terminal{Command: []string{"sh"}},
	}
	_, err := client.CreateTerminal(ctx, createRequest)
	grpcrequire.Error(t, codes.Unavailable, err)

	service.pendingCreates.Done()
	select {
	case <-shutdownDone:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdownTerminals did not return after pendingCreates completed")
	}

	// Concurrent CreateTerminal calls racing with shutdown must cleanly finish without leaking.
	_, raceClient, _, stopRaceService := newTestGRPCClient(t)
	var createWG sync.WaitGroup
	for index := range 8 {
		createWG.Add(1)
		go func() {
			defer createWG.Done()
			raceCreateRequest := &pb.CreateTerminalRequest{
				TerminalId: fmt.Sprintf("race-%d", index),
				Terminal:   &workspacepb.Terminal{Command: []string{"sh", "-c", "sleep 30"}},
			}
			_, createErr := raceClient.CreateTerminal(ctx, raceCreateRequest)
			if createErr != nil {
				grpcrequire.Error(t, codes.Unavailable, createErr)
			}
		}()
	}
	time.Sleep(10 * time.Millisecond)
	stopRaceService()
	createWG.Wait()
}

func TestTerminalDeleteTimeoutStillEvictsOnExit(t *testing.T) {
	origGrace := deleteGracePeriod
	deleteGracePeriod = 200 * time.Millisecond
	t.Cleanup(func() { deleteGracePeriod = origGrace })

	_, client, _, _ := newTestGRPCClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	createRequest := &pb.CreateTerminalRequest{
		TerminalId: "evict-on-timeout",
		Terminal: &workspacepb.Terminal{
			Command: []string{"sh", "-c", `trap "" HUP; echo READY_EVICT; sleep 30`},
		},
	}
	_, err := client.CreateTerminal(ctx, createRequest)
	require.NoError(t, err)

	stream := attachStream(t, ctx, client, "terminals/evict-on-timeout", nil)
	readUntilContains(t, stream, "READY_EVICT")

	// Time out DeleteTerminal before deleteGracePeriod elapses.
	shortCtx, shortCancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer shortCancel()
	deleteRequest := &pb.DeleteTerminalRequest{Name: "terminals/evict-on-timeout"}
	_, err = client.DeleteTerminal(shortCtx, deleteRequest)
	grpcrequire.Error(t, codes.DeadlineExceeded, err)

	// Once the SIGKILL terminates the process, onExit must evict the terminal immediately
	// rather than keeping it for terminalRetention.
	_, _, exitStatus := readUntilExit(t, stream)
	grpcrequire.Equal(t, &workspacepb.TerminalExit{
		Reason:     workspacepb.TerminalExit_REASON_DELETED,
		Code:       -1,
		Signal:     9,
		SignalName: "SIGKILL",
	}, exitStatus)

	require.Eventually(t, func() bool {
		listTerminalsRequest := &pb.ListTerminalsRequest{}
		listResponse, listErr := client.ListTerminals(ctx, listTerminalsRequest)
		return listErr == nil && len(listResponse.GetTerminals()) == 0
	}, 2*time.Second, 20*time.Millisecond)

	getRequest := &pb.GetTerminalRequest{Name: "terminals/evict-on-timeout"}
	_, err = client.GetTerminal(ctx, getRequest)
	grpcrequire.Error(t, codes.NotFound, err)
}

func TestTerminalCreateCommandErrorsAndStdinTimeout(t *testing.T) {
	_, client, _, _ := newTestGRPCClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Missing bare command name in $PATH returns NotFound, not Internal.
	createTerminalRequest := &pb.CreateTerminalRequest{
		Terminal: &workspacepb.Terminal{Command: []string{"nonexistent-binary-for-terminal-test"}},
	}
	_, err := client.CreateTerminal(ctx, createTerminalRequest)
	grpcrequire.Error(t, codes.NotFound, err)

	// NUL byte in command args returns InvalidArgument.
	createTerminalRequest2 := &pb.CreateTerminalRequest{
		Terminal: &workspacepb.Terminal{Command: []string{"sh", "-c", "echo hi\x00there"}},
	}
	_, err = client.CreateTerminal(ctx, createTerminalRequest2)
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// Blocked PTY stdin write times out with DeadlineExceeded instead of stalling forever.
	origTimeout := stdinWriteTimeout
	stdinWriteTimeout = 100 * time.Millisecond
	t.Cleanup(func() { stdinWriteTimeout = origTimeout })

	createTerminalRequest3 := &pb.CreateTerminalRequest{
		TerminalId: "stdin-timeout",
		Terminal: &workspacepb.Terminal{
			Command: []string{"sh", "-c", "stty -echo raw; echo READY_RAW; sleep 30"},
		},
	}
	_, err = client.CreateTerminal(ctx, createTerminalRequest3)
	require.NoError(t, err)
	defer func() {
		deleteTerminalRequest := &pb.DeleteTerminalRequest{Name: "terminals/stdin-timeout", AllowMissing: true}
		_, _ = client.DeleteTerminal(ctx, deleteTerminalRequest)
	}()

	stream := attachStream(t, ctx, client, "terminals/stdin-timeout", nil)
	readUntilContains(t, stream, "READY_RAW")

	// Fill the kernel PTY input buffer while the process never reads stdin.
	chunk := bytes.Repeat([]byte("a"), 8192)
	for range 32 {
		attachTerminalRequest := &pb.AttachTerminalRequest{
			Content: &pb.AttachTerminalRequest_Stdin{Stdin: chunk},
		}
		if sendErr := stream.Send(attachTerminalRequest); sendErr != nil {
			break
		}
	}
	var recvErr error
	for {
		_, recvErr = stream.Recv()
		if recvErr != nil {
			break
		}
	}
	grpcrequire.Error(t, codes.DeadlineExceeded, recvErr)
}
