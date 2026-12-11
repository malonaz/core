package workspace_service

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"maps"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/creack/pty"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	// defaultScrollbackBytes is the per-terminal scrollback buffer size (~1 MiB).
	defaultScrollbackBytes = 1 << 20
	// defaultSubscriberChannelSize bounds queued live stdout chunks per attached client
	// before a stalled subscriber is evicted so it cannot block the PTY reader.
	defaultSubscriberChannelSize = 256
	// replayChunkBytes caps each replay frame sent on AttachTerminal so browser WebSocket
	// bridges and gRPC flow control stream smoothly.
	replayChunkBytes = 64 << 10
	// ptyReadChunkBytes is the read buffer size per PTY read syscall.
	ptyReadChunkBytes = 32 << 10

	defaultTerm         = "xterm-256color"
	defaultTerminalCols = 80
	defaultTerminalRows = 24
	maxTerminalColsRows = 10000
	maxTerminalPixels   = 65535
	maxTerminals        = 64
	terminalNamePrefix  = "terminals/"
)

var podTerminalNamePattern = regexp.MustCompile(`^terminals/[a-z0-9](-?[a-z0-9])*$`)

// Variables overridden in tests for deterministic fast timings.
var (
	deleteGracePeriod   = 5 * time.Second
	shutdownGracePeriod = 2 * time.Second
	ptyDrainTimeout     = 200 * time.Millisecond
	terminalRetention   = time.Hour
	stdinWriteTimeout   = 5 * time.Second
)

type terminalSubscriber struct {
	ch      chan []byte
	evicted atomic.Bool
}

// managedTerminal owns a running (or recently exited) PTY process, its scrollback
// ring buffer, and its attached subscribers.
type managedTerminal struct {
	name             string
	createTime       time.Time
	command          []string
	workingDirectory string
	term             string

	ptmx      *os.File
	closeOnce sync.Once
	stdinMu   sync.Mutex
	pid       int

	mu          sync.Mutex
	buffer      *ringBuffer
	subscribers map[*terminalSubscriber]struct{}
	size        *workspacepb.TerminalSize
	state       workspacepb.Terminal_State
	exitStatus  *workspacepb.TerminalExit
	exitTime    time.Time
	deleted     bool
	stopped     bool
	closed      bool

	terminateOnce sync.Once
	// done closes once the process has exited, PTY output has drained, and all
	// subscriber channels have been closed.
	done chan struct{}
}

// CreateTerminal implements the interface.
func (s *Service) CreateTerminal(ctx context.Context, request *pb.CreateTerminalRequest) (*workspacepb.Terminal, error) {
	terminalConfig := request.GetTerminal()
	workingDirectory := s.resolvePath(terminalConfig.GetWorkingDirectory())
	info, err := os.Stat(workingDirectory)
	if err != nil {
		return nil, fileError(err)
	}
	if !info.IsDir() {
		return nil, status.Errorf(codes.FailedPrecondition, "%s is not a directory", workingDirectory).Err()
	}

	term := terminalConfig.GetTerm()
	if term == "" {
		term = defaultTerm
	}
	if strings.IndexByte(term, 0) >= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "term contains a NUL byte").Err()
	}
	for key, value := range terminalConfig.GetEnv() {
		if strings.IndexByte(key, 0) >= 0 || strings.IndexByte(value, 0) >= 0 {
			return nil, status.Errorf(codes.InvalidArgument, "env %s contains a NUL byte", key).Err()
		}
	}

	commandArgs := slices.Clone(terminalConfig.GetCommand())
	if len(commandArgs) == 0 {
		commandArgs = []string{defaultShell()}
	} else {
		if commandArgs[0] == "" {
			return nil, status.Errorf(codes.InvalidArgument, "command[0] must not be empty").Err()
		}
		for i, arg := range commandArgs {
			if strings.IndexByte(arg, 0) >= 0 {
				return nil, status.Errorf(codes.InvalidArgument, "command[%d] contains a NUL byte", i).Err()
			}
		}
	}

	size := &workspacepb.TerminalSize{Cols: defaultTerminalCols, Rows: defaultTerminalRows}
	if requestedSize := terminalConfig.GetSize(); requestedSize != nil {
		if err := validateTerminalSize(requestedSize); err != nil {
			return nil, err
		}
		size = proto.CloneOf(requestedSize)
	}

	terminalID := request.GetTerminalId()
	if terminalID == "" {
		terminalID = generateTerminalID()
	}
	name := terminalNamePrefix + terminalID

	// Reserve the terminal name before fork/exec so concurrent creates cannot race
	// while avoiding holding terminalsMutex across PTY startup.
	s.terminalsMutex.Lock()
	if s.shuttingDown {
		s.terminalsMutex.Unlock()
		return nil, status.Errorf(codes.Unavailable, "workspace is stopping").Err()
	}
	if _, exists := s.nameToTerminal[name]; exists {
		s.terminalsMutex.Unlock()
		return nil, status.Errorf(codes.AlreadyExists, "terminal %s already exists", name).Err()
	}
	if _, pending := s.pendingTerminalNameSet[name]; pending {
		s.terminalsMutex.Unlock()
		return nil, status.Errorf(codes.AlreadyExists, "terminal %s already exists", name).Err()
	}
	if len(s.nameToTerminal)+len(s.pendingTerminalNameSet) >= maxTerminals {
		s.terminalsMutex.Unlock()
		return nil, status.Errorf(codes.ResourceExhausted, "maximum number of terminals (%d) reached", maxTerminals).Err()
	}
	s.pendingTerminalNameSet[name] = struct{}{}
	s.pendingCreates.Add(1)
	s.terminalsMutex.Unlock()

	releasePending := true
	defer func() {
		if releasePending {
			s.terminalsMutex.Lock()
			delete(s.pendingTerminalNameSet, name)
			s.terminalsMutex.Unlock()
		}
		s.pendingCreates.Done()
	}()

	command := exec.Command(commandArgs[0], commandArgs[1:]...)
	command.Dir = workingDirectory
	command.Env = s.terminalEnv(term, terminalConfig.GetEnv())
	ptmx, err := pty.StartWithSize(command, toWinsize(size))
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "%v", err).Err()
		}
		return nil, fileError(err)
	}

	terminal := &managedTerminal{
		name:             name,
		createTime:       time.Now(),
		command:          commandArgs,
		workingDirectory: workingDirectory,
		term:             term,
		ptmx:             ptmx,
		pid:              command.Process.Pid,
		buffer:           newRingBuffer(s.scrollbackBytes),
		subscribers:      map[*terminalSubscriber]struct{}{},
		size:             size,
		state:            workspacepb.Terminal_STATE_RUNNING,
		done:             make(chan struct{}),
	}

	s.terminalsMutex.Lock()
	delete(s.pendingTerminalNameSet, name)
	releasePending = false
	if s.shuttingDown {
		s.terminalsMutex.Unlock()
		terminal.startLifecycle(command, func() {})
		terminal.terminate(shutdownGracePeriod, false, true)
		<-terminal.done
		return nil, status.Errorf(codes.Unavailable, "workspace is stopping").Err()
	}
	s.nameToTerminal[name] = terminal
	s.terminalsMutex.Unlock()

	retention := terminalRetention
	terminal.startLifecycle(command, func() {
		if terminal.isDeleted() {
			s.removeTerminal(name, terminal)
			return
		}
		s.scheduleTerminalEviction(name, terminal, retention)
	})
	return terminal.proto(), nil
}

// GetTerminal implements the interface.
func (s *Service) GetTerminal(ctx context.Context, request *pb.GetTerminalRequest) (*workspacepb.Terminal, error) {
	terminal, err := s.getTerminal(request.GetName())
	if err != nil {
		return nil, err
	}
	return terminal.proto(), nil
}

// ListTerminals implements the interface.
func (s *Service) ListTerminals(ctx context.Context, request *pb.ListTerminalsRequest) (*pb.ListTerminalsResponse, error) {
	s.terminalsMutex.Lock()
	terminals := make([]*managedTerminal, 0, len(s.nameToTerminal))
	for _, terminal := range s.nameToTerminal {
		terminals = append(terminals, terminal)
	}
	s.terminalsMutex.Unlock()

	slices.SortFunc(terminals, func(a, b *managedTerminal) int {
		if c := a.createTime.Compare(b.createTime); c != 0 {
			return c
		}
		return cmp.Compare(a.name, b.name)
	})

	response := &pb.ListTerminalsResponse{
		Terminals: make([]*workspacepb.Terminal, len(terminals)),
	}
	for i, terminal := range terminals {
		response.Terminals[i] = terminal.proto()
	}
	return response, nil
}

// DeleteTerminal implements the interface.
func (s *Service) DeleteTerminal(ctx context.Context, request *pb.DeleteTerminalRequest) (*emptypb.Empty, error) {
	terminal, err := s.getTerminal(request.GetName())
	if err != nil {
		if request.GetAllowMissing() && status.HasCode(err, codes.NotFound) {
			return &emptypb.Empty{}, nil
		}
		return nil, err
	}

	terminal.terminate(deleteGracePeriod, true, false)

	select {
	case <-terminal.done:
	case <-ctx.Done():
		return nil, status.FromError(ctx.Err(), "waiting for terminal %s to exit", request.GetName()).Err()
	}

	s.removeTerminal(request.GetName(), terminal)
	return &emptypb.Empty{}, nil
}

// AttachTerminal implements the interface.
func (s *Service) AttachTerminal(stream pb.WorkspaceService_AttachTerminalServer) error {
	first, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return status.Errorf(codes.InvalidArgument, "missing initial attach configuration").Err()
		}
		return status.FromError(err, "receiving attach configuration").Err()
	}
	configuration := first.GetConfiguration()
	if configuration == nil {
		return status.Errorf(codes.InvalidArgument, "first message must be configuration").Err()
	}
	name := configuration.GetName()
	if !podTerminalNamePattern.MatchString(name) {
		return status.Errorf(codes.InvalidArgument, "invalid terminal name %q", name).Err()
	}
	initialSize := configuration.GetSize()
	if initialSize != nil {
		if err := validateTerminalSize(initialSize); err != nil {
			return err
		}
	}

	terminal, err := s.getTerminal(name)
	if err != nil {
		return err
	}

	replay, subscriber, exitStatus := terminal.subscribe(s.subscriberBufferSize)
	if subscriber == nil {
		if err := sendReplay(stream, replay); err != nil {
			return err
		}
		exitResponse := &pb.AttachTerminalResponse{
			Payload: &pb.AttachTerminalResponse_Exit{Exit: exitStatus},
		}
		if err := stream.Send(exitResponse); err != nil {
			return status.FromError(err, "sending terminal exit").Err()
		}
		return nil
	}
	defer terminal.unsubscribe(subscriber)

	if initialSize != nil {
		if err := terminal.resize(initialSize); err != nil && !isPTYClosedError(err) && !terminal.isClosed() {
			return status.Errorf(codes.Internal, "resizing terminal: %v", err).Err()
		}
	}

	if err := sendReplay(stream, replay); err != nil {
		return err
	}

	clientDone := make(chan error, 1)
	go func() {
		for {
			request, err := stream.Recv()
			if err != nil {
				if errors.Is(err, io.EOF) {
					clientDone <- nil
					return
				}
				clientDone <- err
				return
			}
			switch content := request.GetContent().(type) {
			case *pb.AttachTerminalRequest_Stdin:
				if len(content.Stdin) > 0 {
					if err := terminal.writeStdin(content.Stdin); err != nil && !isPTYClosedError(err) && !terminal.isClosed() {
						if errors.Is(err, os.ErrDeadlineExceeded) {
							clientDone <- status.Errorf(codes.DeadlineExceeded, "writing terminal stdin: terminal input buffer full").Err()
							return
						}
						clientDone <- status.Errorf(codes.Internal, "writing terminal stdin: %v", err).Err()
						return
					}
				}
			case *pb.AttachTerminalRequest_Size:
				if err := validateTerminalSize(content.Size); err != nil {
					clientDone <- err
					return
				}
				if err := terminal.resize(content.Size); err != nil && !isPTYClosedError(err) && !terminal.isClosed() {
					clientDone <- status.Errorf(codes.Internal, "resizing terminal: %v", err).Err()
					return
				}
			case *pb.AttachTerminalRequest_Configuration:
				clientDone <- status.Errorf(codes.InvalidArgument, "unexpected configuration message after initial configuration").Err()
				return
			default:
				clientDone <- status.Errorf(codes.InvalidArgument, "empty attach terminal content").Err()
				return
			}
		}
	}()

	for {
		select {
		case err := <-clientDone:
			if err != nil {
				return status.FromError(err, "receiving terminal input").Err()
			}
			return nil
		case <-stream.Context().Done():
			return status.FromError(stream.Context().Err(), "terminal stream closed").Err()
		case chunk, ok := <-subscriber.ch:
			if !ok {
				if subscriber.evicted.Load() {
					return status.Errorf(codes.ResourceExhausted, "terminal attachment fell behind output buffer; reattach to resume").Err()
				}
				exitResponse := &pb.AttachTerminalResponse{
					Payload: &pb.AttachTerminalResponse_Exit{Exit: terminal.exit()},
				}
				if err := stream.Send(exitResponse); err != nil {
					return status.FromError(err, "sending terminal exit").Err()
				}
				return nil
			}
			stdoutResponse := &pb.AttachTerminalResponse{
				Payload: &pb.AttachTerminalResponse_Stdout{Stdout: chunk},
			}
			if err := stream.Send(stdoutResponse); err != nil {
				return status.FromError(err, "sending terminal output").Err()
			}
		}
	}
}

// shutdownTerminals notifies all attached streams with REASON_WORKSPACE_STOPPED and
// terminates every running PTY cleanly before the gRPC server stops.
func (s *Service) shutdownTerminals() {
	s.terminalsMutex.Lock()
	s.shuttingDown = true
	terminals := make([]*managedTerminal, 0, len(s.nameToTerminal))
	for _, terminal := range s.nameToTerminal {
		terminals = append(terminals, terminal)
	}
	s.terminalsMutex.Unlock()

	var running []*managedTerminal
	for _, terminal := range terminals {
		terminal.mu.Lock()
		terminal.stopped = true
		closed := terminal.closed
		terminal.mu.Unlock()
		if !closed {
			running = append(running, terminal)
			_ = syscall.Kill(-terminal.pid, syscall.SIGHUP)
		}
	}
	if len(running) > 0 {
		allDone := make(chan struct{})
		go func() {
			for _, terminal := range running {
				<-terminal.done
			}
			close(allDone)
		}()

		select {
		case <-allDone:
		case <-time.After(shutdownGracePeriod):
			for _, terminal := range running {
				if !terminal.isClosed() {
					_ = syscall.Kill(-terminal.pid, syscall.SIGKILL)
				}
			}
			<-allDone
		}
	}
	s.pendingCreates.Wait()
}

func (s *Service) getTerminal(name string) (*managedTerminal, error) {
	s.terminalsMutex.Lock()
	defer s.terminalsMutex.Unlock()
	terminal, ok := s.nameToTerminal[name]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "terminal %s does not exist", name).Err()
	}
	return terminal, nil
}

func (s *Service) removeTerminal(name string, terminal *managedTerminal) {
	s.terminalsMutex.Lock()
	defer s.terminalsMutex.Unlock()
	if s.nameToTerminal[name] == terminal {
		delete(s.nameToTerminal, name)
	}
}

func (s *Service) scheduleTerminalEviction(name string, terminal *managedTerminal, retention time.Duration) {
	time.AfterFunc(retention, func() {
		s.removeTerminal(name, terminal)
	})
}

// terminalEnv builds the deduplicated environment for a terminal: pod env, pod secrets,
// caller-supplied env, and TERM.
func (s *Service) terminalEnv(term string, extraEnv map[string]string) []string {
	keyToValue := map[string]string{}
	addPair := func(entry string) {
		if key, value, ok := strings.Cut(entry, "="); ok {
			keyToValue[key] = value
		}
	}
	for _, entry := range os.Environ() {
		addPair(entry)
	}
	s.secretsMutex.RLock()
	for _, entry := range s.secretEnv {
		addPair(entry)
	}
	s.secretsMutex.RUnlock()
	for key, value := range extraEnv {
		keyToValue[key] = value
	}
	keyToValue["TERM"] = term

	keys := slices.Sorted(maps.Keys(keyToValue))
	env := make([]string, 0, len(keys))
	for _, key := range keys {
		env = append(env, key+"="+keyToValue[key])
	}
	return env
}

func (t *managedTerminal) startLifecycle(command *exec.Cmd, onExit func()) {
	drainTimeout := ptyDrainTimeout
	processDone := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = command.Wait()
		close(processDone)
	}()

	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		buffer := make([]byte, ptyReadChunkBytes)
		for {
			n, err := t.ptmx.Read(buffer)
			if n > 0 {
				t.publishOutput(bytes.Clone(buffer[:n]))
			}
			if err != nil {
				return
			}
		}
	}()

	go func() {
		<-processDone
		select {
		case <-readDone:
		case <-time.After(drainTimeout):
			t.closePTY()
			<-readDone
		}
		t.closePTY()
		t.finish(waitErr)
		onExit()
	}()
}

func (t *managedTerminal) closePTY() {
	t.closeOnce.Do(func() {
		_ = t.ptmx.Close()
	})
}

func (t *managedTerminal) publishOutput(chunk []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	t.buffer.Write(chunk)
	for subscriber := range t.subscribers {
		select {
		case subscriber.ch <- chunk:
		default:
			subscriber.evicted.Store(true)
			delete(t.subscribers, subscriber)
			close(subscriber.ch)
		}
	}
}

func (t *managedTerminal) finish(waitErr error) {
	t.mu.Lock()
	exitStatus := buildTerminalExit(waitErr, t.deleted, t.stopped)
	t.state = workspacepb.Terminal_STATE_EXITED
	t.exitStatus = exitStatus
	t.exitTime = time.Now()
	t.closed = true
	for subscriber := range t.subscribers {
		delete(t.subscribers, subscriber)
		close(subscriber.ch)
	}
	t.mu.Unlock()
	close(t.done)
}

// subscribe atomically snapshots the scrollback buffer and registers a live subscriber
// under the same mutex so no bytes can be missed or duplicated between replay and stdout.
// When the terminal has already exited, subscriber is nil and exitStatus is populated.
func (t *managedTerminal) subscribe(channelSize int) ([]byte, *terminalSubscriber, *workspacepb.TerminalExit) {
	t.mu.Lock()
	defer t.mu.Unlock()
	replay := t.buffer.Bytes()
	if t.closed {
		return replay, nil, proto.CloneOf(t.exitStatus)
	}
	subscriber := &terminalSubscriber{ch: make(chan []byte, channelSize)}
	t.subscribers[subscriber] = struct{}{}
	return replay, subscriber, nil
}

func (t *managedTerminal) unsubscribe(subscriber *terminalSubscriber) {
	t.mu.Lock()
	delete(t.subscribers, subscriber)
	t.mu.Unlock()
}

func (t *managedTerminal) resize(size *workspacepb.TerminalSize) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return os.ErrClosed
	}
	if err := setPTYSize(t.ptmx, size); err != nil {
		return err
	}
	t.size = proto.CloneOf(size)
	return nil
}

func (t *managedTerminal) writeStdin(data []byte) error {
	timeout := stdinWriteTimeout
	t.stdinMu.Lock()
	defer t.stdinMu.Unlock()
	if timeout > 0 {
		_ = t.ptmx.SetWriteDeadline(time.Now().Add(timeout))
		defer func() {
			_ = t.ptmx.SetWriteDeadline(time.Time{})
		}()
	}
	_, err := t.ptmx.Write(data)
	return err
}

func (t *managedTerminal) terminate(gracePeriod time.Duration, deleted, stopped bool) {
	t.mu.Lock()
	if stopped {
		t.stopped = true
	}
	if deleted {
		t.deleted = true
	}
	closed := t.closed
	t.mu.Unlock()
	if closed {
		return
	}
	t.terminateOnce.Do(func() {
		go func() {
			_ = syscall.Kill(-t.pid, syscall.SIGHUP)
			select {
			case <-t.done:
				return
			case <-time.After(gracePeriod):
			}
			_ = syscall.Kill(-t.pid, syscall.SIGKILL)
		}()
	})
}

func (t *managedTerminal) isClosed() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.closed
}

func (t *managedTerminal) isDeleted() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.deleted
}

func (t *managedTerminal) exit() *workspacepb.TerminalExit {
	t.mu.Lock()
	defer t.mu.Unlock()
	return proto.CloneOf(t.exitStatus)
}

func (t *managedTerminal) proto() *workspacepb.Terminal {
	t.mu.Lock()
	defer t.mu.Unlock()
	terminal := &workspacepb.Terminal{
		Name:             t.name,
		CreateTime:       timestamppb.New(t.createTime),
		Command:          slices.Clone(t.command),
		WorkingDirectory: t.workingDirectory,
		Term:             t.term,
		Size:             proto.CloneOf(t.size),
		State:            t.state,
		ExitStatus:       proto.CloneOf(t.exitStatus),
		AttachedCount:    int32(len(t.subscribers)),
	}
	if !t.exitTime.IsZero() {
		terminal.ExitTime = timestamppb.New(t.exitTime)
	}
	return terminal
}

func sendReplay(stream pb.WorkspaceService_AttachTerminalServer, replay []byte) error {
	if len(replay) == 0 {
		replayResponse := &pb.AttachTerminalResponse{
			Payload: &pb.AttachTerminalResponse_Replay{Replay: nil},
		}
		if err := stream.Send(replayResponse); err != nil {
			return status.FromError(err, "sending terminal replay").Err()
		}
		return nil
	}
	for offset := 0; offset < len(replay); offset += replayChunkBytes {
		end := min(offset+replayChunkBytes, len(replay))
		replayResponse := &pb.AttachTerminalResponse{
			Payload: &pb.AttachTerminalResponse_Replay{Replay: replay[offset:end]},
		}
		if err := stream.Send(replayResponse); err != nil {
			return status.FromError(err, "sending terminal replay").Err()
		}
	}
	return nil
}

func buildTerminalExit(waitErr error, deleted, stopped bool) *workspacepb.TerminalExit {
	exit := &workspacepb.TerminalExit{
		Reason: workspacepb.TerminalExit_REASON_EXITED,
		Code:   0,
	}
	var exitError *exec.ExitError
	if errors.As(waitErr, &exitError) {
		if waitStatus, ok := exitError.Sys().(syscall.WaitStatus); ok && waitStatus.Signaled() {
			signal := waitStatus.Signal()
			exit.Reason = workspacepb.TerminalExit_REASON_SIGNALED
			exit.Code = -1
			exit.Signal = int32(signal)
			exit.SignalName = unix.SignalName(signal)
		} else {
			exit.Code = int32(exitError.ExitCode())
		}
	} else if waitErr != nil {
		exit.Code = -1
	}
	switch {
	case stopped:
		exit.Reason = workspacepb.TerminalExit_REASON_WORKSPACE_STOPPED
	case deleted:
		exit.Reason = workspacepb.TerminalExit_REASON_DELETED
	}
	return exit
}

func isPTYClosedError(err error) bool {
	return errors.Is(err, os.ErrClosed) || errors.Is(err, syscall.EIO) || errors.Is(err, syscall.EBADF)
}

func validateTerminalSize(size *workspacepb.TerminalSize) error {
	if size == nil {
		return status.Errorf(codes.InvalidArgument, "terminal size is required").Err()
	}
	if size.GetCols() < 1 || size.GetCols() > maxTerminalColsRows {
		return status.Errorf(codes.InvalidArgument, "terminal cols must be between 1 and %d", maxTerminalColsRows).Err()
	}
	if size.GetRows() < 1 || size.GetRows() > maxTerminalColsRows {
		return status.Errorf(codes.InvalidArgument, "terminal rows must be between 1 and %d", maxTerminalColsRows).Err()
	}
	if size.GetWidthPx() > maxTerminalPixels || size.GetHeightPx() > maxTerminalPixels {
		return status.Errorf(codes.InvalidArgument, "terminal pixel dimensions must be at most %d", maxTerminalPixels).Err()
	}
	return nil
}

// setPTYSize applies TIOCSWINSZ via SyscallConn.Control so the underlying poll.FD stays
// pinned across the ioctl instead of calling os.File.Fd(), which races with ptmx.Close().
func setPTYSize(ptmx *os.File, size *workspacepb.TerminalSize) error {
	rawConn, err := ptmx.SyscallConn()
	if err != nil {
		return err
	}
	winsize := &unix.Winsize{
		Col:    uint16(size.GetCols()),
		Row:    uint16(size.GetRows()),
		Xpixel: uint16(size.GetWidthPx()),
		Ypixel: uint16(size.GetHeightPx()),
	}
	var ioctlErr error
	if err := rawConn.Control(func(fd uintptr) {
		ioctlErr = unix.IoctlSetWinsize(int(fd), unix.TIOCSWINSZ, winsize)
	}); err != nil {
		if errors.Is(err, os.ErrInvalid) {
			return err
		}
		// os.File's rawConn.Control returns unexported internal/poll.ErrFileClosing
		// when the file is already closed without wrapping it as os.ErrClosed.
		return os.ErrClosed
	}
	return ioctlErr
}

func toWinsize(size *workspacepb.TerminalSize) *pty.Winsize {
	return &pty.Winsize{
		Cols: uint16(size.GetCols()),
		Rows: uint16(size.GetRows()),
		X:    uint16(size.GetWidthPx()),
		Y:    uint16(size.GetHeightPx()),
	}
}

func defaultShell() string {
	if shell := os.Getenv("SHELL"); shell != "" {
		return shell
	}
	if bash, err := exec.LookPath("bash"); err == nil {
		return bash
	}
	return "/bin/sh"
}

func generateTerminalID() string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	return "t-" + hex.EncodeToString(raw[:])
}
