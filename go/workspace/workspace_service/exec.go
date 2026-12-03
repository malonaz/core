package workspace_service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	defaultTimeout = 120 * time.Second
	// outputLimit caps the output returned, split between its head and tail.
	outputLimit = 16 << 10
	// outputFileLimit caps the full output saved once it is truncated.
	outputFileLimit = 64 << 20
)

// commandRetention is how long a finished command with an id stays for its caller to reattach.
const commandRetention = 15 * time.Minute

// detachedCommand is a command run detached from its calls, under its id.
type detachedCommand struct {
	cancel context.CancelFunc
	// done is closed once response or err is set.
	done     chan struct{}
	response *pb.RunCommandResponse
	err      error
	// doneTime is set with the outcome, under the commands mutex.
	doneTime time.Time
}

// RunCommand implements the interface.
func (s *Service) RunCommand(ctx context.Context, request *pb.RunCommandRequest) (*pb.RunCommandResponse, error) {
	if request.GetId() == "" {
		return s.runCommand(ctx, request)
	}
	command, attached := s.startCommand(request)
	select {
	case <-ctx.Done():
		return nil, status.FromError(ctx.Err(), "waiting for command").Err()
	case <-command.done:
	}
	if command.err != nil {
		return nil, command.err
	}
	response := proto.CloneOf(command.response)
	response.Attached = attached
	return response, nil
}

// CancelCommand implements the interface.
func (s *Service) CancelCommand(ctx context.Context, request *pb.CancelCommandRequest) (*pb.CancelCommandResponse, error) {
	s.commandsMutex.Lock()
	defer s.commandsMutex.Unlock()
	if command, ok := s.idToCommand[request.GetId()]; ok {
		command.cancel()
	}
	return &pb.CancelCommandResponse{}, nil
}

// startCommand returns the command running or recently run under the request's id, else starts it.
// It reports whether the command was already there.
func (s *Service) startCommand(request *pb.RunCommandRequest) (*detachedCommand, bool) {
	s.commandsMutex.Lock()
	defer s.commandsMutex.Unlock()
	now := time.Now()
	for id, command := range s.idToCommand {
		if !command.doneTime.IsZero() && now.Sub(command.doneTime) > commandRetention {
			delete(s.idToCommand, id)
		}
	}
	if command, ok := s.idToCommand[request.GetId()]; ok {
		return command, true
	}
	ctx, cancel := context.WithCancel(context.Background())
	command := &detachedCommand{cancel: cancel, done: make(chan struct{})}
	s.idToCommand[request.GetId()] = command
	go func() {
		defer cancel()
		response, err := s.runCommand(ctx, request)
		s.commandsMutex.Lock()
		command.response, command.err, command.doneTime = response, err, time.Now()
		s.commandsMutex.Unlock()
		close(command.done)
	}()
	return command, false
}

// runCommand runs a command until it exits, its timeout or ctx ends.
func (s *Service) runCommand(ctx context.Context, request *pb.RunCommandRequest) (*pb.RunCommandResponse, error) {
	timeout := defaultTimeout
	if request.GetTimeoutSeconds() > 0 {
		timeout = time.Duration(request.GetTimeoutSeconds()) * time.Second
	}
	timeoutCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	command := exec.CommandContext(timeoutCtx, "bash", "-c", request.GetCommand())
	command.Dir = s.resolvePath(request.GetWorkingDirectory())
	command.Env = s.commandEnv()
	// Its own process group, so a kill reaches every process the command started.
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGKILL) }
	// Stops a background process holding the output pipe from blocking the call.
	command.WaitDelay = time.Second
	output := newCappedBuffer(outputLimit / 2)
	defer output.Close()
	command.Stdout = output
	command.Stderr = output
	err := command.Run()
	if ctx.Err() != nil {
		return nil, status.FromError(ctx.Err(), "running command").Err()
	}

	var exitError *exec.ExitError
	switch {
	case timeoutCtx.Err() != nil:
		return &pb.RunCommandResponse{ExitCode: -1, Output: output.String(), TimedOut: true}, nil
	case err == nil, errors.Is(err, exec.ErrWaitDelay):
		// ErrWaitDelay follows a clean exit: a background process kept the pipe open.
		return &pb.RunCommandResponse{Output: output.String()}, nil
	case errors.As(err, &exitError):
		// ExitCode is -1 when a signal killed the command.
		return &pb.RunCommandResponse{ExitCode: int32(exitError.ExitCode()), Output: output.String()}, nil
	default:
		return nil, fileError(err)
	}
}

// cappedBuffer keeps the head and tail of what is written to it, so a
// command's output costs bounded memory however much it prints. Once it
// truncates, the full output goes to a file, so it can be grepped, not rerun.
type cappedBuffer struct {
	limit int
	head  []byte
	tail  []byte
	total int

	file       *os.File
	fileSize   int
	fileFailed bool
}

func newCappedBuffer(limit int) *cappedBuffer {
	return &cappedBuffer{limit: limit}
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	if b.total+len(p) > 2*b.limit {
		b.saveToFile(p)
	}
	b.total += len(p)
	headSize := min(b.limit-len(b.head), len(p))
	b.head = append(b.head, p[:headSize]...)
	b.tail = append(b.tail, p[headSize:]...)
	// Trimmed only once it doubled, so trimming copies amortize.
	if len(b.tail) > 2*b.limit {
		b.tail = append(b.tail[:0], b.tail[len(b.tail)-b.limit:]...)
	}
	return len(p), nil
}

// saveToFile appends p to the output file, opening it with the output so far
// on first use. A failure only loses the file, never the output returned.
func (b *cappedBuffer) saveToFile(p []byte) {
	if b.fileFailed {
		return
	}
	if b.file == nil {
		file, err := os.CreateTemp("", "exec-*.log")
		if err != nil {
			b.fileFailed = true
			return
		}
		b.file = file
		// Nothing was trimmed yet: the output so far is head and tail.
		p = slices.Concat(b.head, b.tail, p)
	}
	p = p[:min(len(p), outputFileLimit-b.fileSize)]
	n, err := b.file.Write(p)
	b.fileSize += n
	if err != nil {
		b.fileFailed = true
	}
}

// Close closes the output file, removing it if it could not be fully written.
func (b *cappedBuffer) Close() error {
	if b.file == nil {
		return nil
	}
	err := b.file.Close()
	if b.fileFailed {
		return errors.Join(err, os.Remove(b.file.Name()))
	}
	return err
}

// String returns the output kept, marking what was dropped. Proto strings must
// be UTF-8, so invalid bytes are replaced.
func (b *cappedBuffer) String() string {
	tail := b.tail
	if len(tail) > b.limit {
		tail = tail[len(tail)-b.limit:]
	}
	output := string(b.head)
	if truncated := b.total - len(b.head) - len(tail); truncated > 0 {
		output += fmt.Sprintf("\n[... %d bytes truncated%s ...]\n", truncated, b.fileNote())
	}
	return strings.ToValidUTF8(output+string(tail), "\uFFFD")
}

// fileNote names the file holding the full output, if it was saved.
func (b *cappedBuffer) fileNote() string {
	switch {
	case b.file == nil, b.fileFailed:
		return ""
	case b.fileSize >= outputFileLimit:
		return fmt.Sprintf("; its first %d MiB are in %s", outputFileLimit>>20, b.file.Name())
	default:
		return "; full output in " + b.file.Name()
	}
}
