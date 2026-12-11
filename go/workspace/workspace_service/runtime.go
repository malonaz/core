// Package workspace_service runs commands in one directory, the workspace: WorkspaceService on a
// workspace's pod.
package workspace_service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/go/grpc/status"
)

type Opts struct {
	Directory string `long:"directory" env:"DIRECTORY" required:"true" description:"The workspace: the directory commands run in and relative paths resolve against"`
}

type runtime struct {
	directory string
	// secretsMutex guards the environment UpdateEnvironment last set: its secrets' env vars, and their KEY=value env.
	secretsMutex  sync.RWMutex
	secretEnvVars []string
	secretEnv     []string
	// commandsMutex guards nameToCommand, the commands created with an id, kept for
	// commandRetention once they exited.
	commandsMutex sync.Mutex
	nameToCommand map[string]*runningCommand
	// terminalsMutex guards nameToTerminal, pendingTerminalNameSet, and shuttingDown.
	terminalsMutex         sync.Mutex
	nameToTerminal         map[string]*managedTerminal
	pendingTerminalNameSet map[string]struct{}
	pendingCreates         sync.WaitGroup
	shuttingDown           bool
	scrollbackBytes        int
	subscriberBufferSize   int
	// editMutex serializes EditFile calls so concurrent edits compose instead of racing.
	editMutex sync.Mutex
	// procRoot is the procfs mount point read by ListListeningPorts (defaults to "/proc").
	procRoot string
	// selfPID is workspace-server's own PID whose listening ports are hidden from ListListeningPorts
	// and blocked from DialPort. Defaults to os.Getpid(); set to 0 in tests that host echo servers in-process.
	selfPID int
}

func newRuntime(opts *Opts) (*runtime, error) {
	directory, err := filepath.Abs(opts.Directory)
	if err != nil {
		return nil, fmt.Errorf("resolving directory: %w", err)
	}
	info, err := os.Stat(directory)
	if err != nil {
		return nil, fmt.Errorf("opening directory: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%s is not a directory", directory)
	}
	return &runtime{
		directory:              directory,
		nameToCommand:          map[string]*runningCommand{},
		nameToTerminal:         map[string]*managedTerminal{},
		pendingTerminalNameSet: map[string]struct{}{},
		scrollbackBytes:        defaultScrollbackBytes,
		subscriberBufferSize:   defaultSubscriberChannelSize,
		procRoot:               "/proc",
		selfPID:                os.Getpid(),
	}, nil
}

// SetSelfPID overrides the PID whose listening ports are excluded from ListListeningPorts and blocked from DialPort.
func (s *Service) SetSelfPID(pid int) {
	s.selfPID = pid
}

func (s *Service) start(context.Context) (func(), error) {
	return s.shutdownTerminals, nil
}

// resolvePath resolves a path against the workspace, unless absolute. It
// confines nothing: a caller holding a shell can reach anywhere anyway.
func (r *runtime) resolvePath(path string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(r.directory, path)
}

// fileError returns a filesystem error as the gRPC status its cause maps to.
func fileError(err error) error {
	code := codes.Internal
	switch {
	case errors.Is(err, fs.ErrNotExist):
		code = codes.NotFound
	case errors.Is(err, fs.ErrPermission):
		code = codes.PermissionDenied
	case errors.Is(err, syscall.EISDIR), errors.Is(err, syscall.ENOTDIR):
		code = codes.FailedPrecondition
	}
	return status.Errorf(code, "%v", err).Err()
}
