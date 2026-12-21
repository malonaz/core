package workspace_service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	defaultTimeout = 120 * time.Second
	// outputLimit caps the output returned, split between its head and tail.
	outputLimit = 64 << 10
	// outputFileLimit caps the full output saved once it is truncated.
	outputFileLimit = 64 << 20
)

// commandRetention is how long the pod keeps a command once it exited, so a caller that lost its call can still read
// its outcome rather than run it again.
var commandRetention = 15 * time.Minute

// runningCommand is a command created with an id, running detached from its calls, kept for commandRetention once
// it exited.
type runningCommand struct {
	cancel context.CancelFunc
	// started is the command as it runs, and output what it printed so far.
	started *pb.Command
	output  *cappedBuffer
	// done is closed once exited or err is set.
	done   chan struct{}
	exited *pb.Command
	err    error
}

// CreateCommand implements the interface.
func (s *Service) CreateCommand(ctx context.Context, request *pb.CreateCommandRequest) (*pb.Command, error) {
	workingDirectory, err := s.resolveWorkingDirectory(request.GetCommand().GetWorkingDirectory())
	if err != nil {
		return nil, err
	}
	if request.GetCommandId() == "" {
		if err := s.acquireCommandSlot(); err != nil {
			return nil, err
		}
		defer s.releaseCommandSlot()
		return s.runCommand(ctx, "", request.GetCommand(), workingDirectory, newCappedBuffer(outputLimit/2))
	}
	running, err := s.startCommand("commands/"+request.GetCommandId(), request.GetCommand(), workingDirectory)
	if err != nil {
		return nil, err
	}
	return waitCommand(ctx, running)
}

func (s *Service) acquireCommandSlot() error {
	s.commandsMutex.Lock()
	defer s.commandsMutex.Unlock()
	if s.maxConcurrentCommands > 0 && s.activeCommands >= s.maxConcurrentCommands {
		return status.Errorf(codes.ResourceExhausted, "concurrent command limit (%d) reached", s.maxConcurrentCommands).Err()
	}
	s.activeCommands++
	return nil
}

func (s *Service) releaseCommandSlot() {
	s.commandsMutex.Lock()
	defer s.commandsMutex.Unlock()
	if s.activeCommands > 0 {
		s.activeCommands--
	}
}

// GetCommand implements the interface.
func (s *Service) GetCommand(ctx context.Context, request *pb.GetCommandRequest) (*pb.Command, error) {
	running, err := s.getCommand(request.GetName())
	if err != nil {
		return nil, err
	}
	return running.current(), nil
}

// WaitCommand implements the interface.
func (s *Service) WaitCommand(ctx context.Context, request *pb.WaitCommandRequest) (*pb.Command, error) {
	running, err := s.getCommand(request.GetName())
	if err != nil {
		return nil, err
	}
	return waitCommand(ctx, running)
}

// CancelCommand implements the interface.
func (s *Service) CancelCommand(ctx context.Context, request *pb.CancelCommandRequest) (*pb.Command, error) {
	running, err := s.getCommand(request.GetName())
	if err != nil {
		return nil, err
	}
	running.cancel()
	return running.current(), nil
}

// current returns the command as it is now: running with its output so far, exited, or killed by a cancel before it exited on its own.
func (r *runningCommand) current() *pb.Command {
	select {
	case <-r.done:
	default:
		running := proto.CloneOf(r.started)
		running.Output = r.output.String()
		return running
	}
	if r.exited != nil {
		return proto.CloneOf(r.exited)
	}
	killed := proto.CloneOf(r.started)
	killed.State, killed.ExitCode = pb.Command_STATE_EXITED, -1
	return killed
}

// getCommand returns the command of a name, running or exited.
func (s *Service) getCommand(name string) (*runningCommand, error) {
	s.commandsMutex.Lock()
	defer s.commandsMutex.Unlock()
	running, ok := s.nameToCommand[name]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "command %s does not exist", name).Err()
	}
	return running, nil
}

// startCommand starts a command under a name, detached from the call. It fails ALREADY_EXISTS while the pod keeps a
// command under that name: until commandRetention after it exited.
func (s *Service) startCommand(name string, command *pb.Command, workingDirectory string) (*runningCommand, error) {
	s.commandsMutex.Lock()
	defer s.commandsMutex.Unlock()
	if _, ok := s.nameToCommand[name]; ok {
		return nil, status.Errorf(codes.AlreadyExists, "command %s already exists", name).Err()
	}
	if s.maxConcurrentCommands > 0 && s.activeCommands >= s.maxConcurrentCommands {
		return nil, status.Errorf(codes.ResourceExhausted, "concurrent command limit (%d) reached", s.maxConcurrentCommands).Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	started := proto.CloneOf(command)
	started.Name, started.State = name, pb.Command_STATE_RUNNING
	started.ExitCode, started.Output, started.TimedOut = 0, "", false
	running := &runningCommand{cancel: cancel, started: started, output: newCappedBuffer(outputLimit / 2), done: make(chan struct{})}
	s.activeCommands++
	s.nameToCommand[name] = running
	retention := commandRetention
	go func() {
		defer cancel()
		running.exited, running.err = s.runCommand(ctx, name, command, workingDirectory, running.output)
		s.releaseCommandSlot()
		close(running.done)
		time.AfterFunc(retention, func() {
			s.commandsMutex.Lock()
			defer s.commandsMutex.Unlock()
			delete(s.nameToCommand, name)
		})
	}()
	return running, nil
}

// waitCommand waits for a running command to exit, or ctx to end.
func waitCommand(ctx context.Context, running *runningCommand) (*pb.Command, error) {
	select {
	case <-ctx.Done():
		return nil, status.FromError(ctx.Err(), "waiting for command").Err()
	case <-running.done:
	}
	if running.err != nil {
		return nil, running.err
	}
	return proto.CloneOf(running.exited), nil
}

// runCommand runs a command until it exits, its timeout or ctx ends, and returns it exited. Its output goes to
// output.
func (s *Service) runCommand(ctx context.Context, name string, request *pb.Command, workingDirectory string, output *cappedBuffer) (*pb.Command, error) {
	timeout := defaultTimeout
	if request.GetTimeoutSeconds() > 0 {
		timeout = time.Duration(request.GetTimeoutSeconds()) * time.Second
	}
	if s.maxCommandTimeout > 0 && timeout > s.maxCommandTimeout {
		timeout = s.maxCommandTimeout
	}
	timeoutCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	command := exec.CommandContext(timeoutCtx, "bash", "-c", request.GetCommand())
	command.Dir = workingDirectory
	command.Env = s.commandEnv()
	// Its own process group, so a kill reaches every process the command started.
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGKILL) }
	// Stops a background process holding the output pipe from blocking the call.
	command.WaitDelay = time.Second
	defer output.Close()
	command.Stdout = output
	command.Stderr = output
	err := command.Run()
	if ctx.Err() != nil {
		return nil, status.FromError(ctx.Err(), "running command").Err()
	}

	exited := proto.CloneOf(request)
	exited.Name, exited.State, exited.Output = name, pb.Command_STATE_EXITED, output.String()
	var exitError *exec.ExitError
	switch {
	case timeoutCtx.Err() != nil:
		exited.ExitCode, exited.TimedOut = -1, true
	case err == nil, errors.Is(err, exec.ErrWaitDelay):
		// ErrWaitDelay follows a clean exit: a background process kept the pipe open.
		exited.ExitCode, exited.TimedOut = 0, false
	case errors.As(err, &exitError):
		// ExitCode is -1 when a signal killed the command.
		exited.ExitCode, exited.TimedOut = int32(exitError.ExitCode()), false
	default:
		return nil, fileError(err)
	}
	return exited, nil
}

// cappedBuffer keeps the head and tail of what is written to it, so a
// command's output costs bounded memory however much it prints. Once it
// truncates, the full output goes to a file, so it can be grepped, not rerun.
// It is read while the command writes to it.
type cappedBuffer struct {
	mutex sync.Mutex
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
	b.mutex.Lock()
	defer b.mutex.Unlock()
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
	b.mutex.Lock()
	defer b.mutex.Unlock()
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
	b.mutex.Lock()
	defer b.mutex.Unlock()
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
