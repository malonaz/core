// Package workspace_service runs commands in one directory, the workspace: WorkspaceService on a
// workspace's pod.
package workspace_service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/http/ssrf"
)

type Opts struct {
	Directory                string        `long:"directory" env:"DIRECTORY" required:"true" description:"The workspace: the directory commands run in and relative paths resolve against"`
	BlockPrivateIPs          bool          `long:"block-private-ips" env:"BLOCK_PRIVATE_IPS" description:"Block FetchPage and Chromium requests to private, loopback, and link-local IP addresses"`
	MaxConcurrentCommands    int           `long:"max-concurrent-commands" env:"MAX_CONCURRENT_COMMANDS" default:"16" description:"Maximum number of commands allowed to run concurrently; 0 is unlimited"`
	MaxCommandTimeout        time.Duration `long:"max-command-timeout" env:"MAX_COMMAND_TIMEOUT" default:"1h" description:"Maximum timeout any command may request; 0 is unlimited"`
	MaxConcurrentBrowserTabs int           `long:"max-concurrent-browser-tabs" env:"MAX_CONCURRENT_BROWSER_TABS" default:"4" description:"Maximum number of concurrent Chromium tabs; 0 is unlimited"`
	MaxBrowserResponseBytes  int64         `long:"max-browser-response-bytes" env:"MAX_BROWSER_RESPONSE_BYTES" default:"10485760" description:"Maximum rendered HTML size in bytes and cumulative per-tunnel HTTPS/HTTP response size through the Chromium SSRF proxy; 0 is unlimited"`
}

type runtime struct {
	directory string
	// secretsMutex guards the environment UpdateEnvironment last set: its secrets' env vars, and their KEY=value env.
	secretsMutex  sync.RWMutex
	secretEnvVars []string
	secretEnv     []string
	// commandsMutex guards nameToCommand (commands created with an id, kept for commandRetention
	// once exited) and activeCommands (inline and detached commands currently executing).
	commandsMutex         sync.Mutex
	nameToCommand         map[string]*runningCommand
	activeCommands        int
	maxConcurrentCommands int
	maxCommandTimeout     time.Duration
	blockPrivateIPs       bool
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
	// selfPID is workspace-server's own PID whose listening ports are hidden from ListListeningPorts.
	// Defaults to os.Getpid().
	selfPID int
	// chromium manages the lazily started headless Chromium browser shared across FetchPage and browser RPCs.
	chromium *chromiumManager
	// renderer executes browser rendering for FetchPage (defaults to chromium; overridden in tests).
	renderer pageRenderer
	// fetchedDir is the root directory where FetchPage saves extracted content (defaults to "/tmp/fetched").
	fetchedDir string
	// maxFetchBodyBytes caps the static HTTP response body read by FetchPage (defaults to 10 MiB).
	maxFetchBodyBytes int64
	// httpTransport overrides http.DefaultTransport for FetchPage static HTTP requests in tests.
	httpTransport http.RoundTripper
	// fetchCacheTTL controls how long external-host 2xx FetchPage responses are cached (defaults to 15m).
	fetchCacheTTL time.Duration
	// externalHostMinInterval sets the minimum delay between requests to the same external host (defaults to 1s).
	externalHostMinInterval time.Duration
	// fetchMutex guards urlToFetchCacheEntry and hostToNextAllowedTime.
	fetchMutex            sync.Mutex
	urlToFetchCacheEntry  map[string]fetchCacheEntry
	hostToNextAllowedTime map[string]time.Time
}

func newRuntime(opts *Opts) (*runtime, error) {
	if opts.MaxConcurrentCommands < 0 {
		return nil, fmt.Errorf("max-concurrent-commands must be non-negative")
	}
	if opts.MaxCommandTimeout < 0 {
		return nil, fmt.Errorf("max-command-timeout must be non-negative")
	}
	if opts.MaxConcurrentBrowserTabs < 0 {
		return nil, fmt.Errorf("max-concurrent-browser-tabs must be non-negative")
	}
	if opts.MaxBrowserResponseBytes < 0 {
		return nil, fmt.Errorf("max-browser-response-bytes must be non-negative")
	}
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
	chromium := newChromiumManager()
	chromium.blockPrivateIPs = opts.BlockPrivateIPs
	chromium.maxConcurrentTabs = opts.MaxConcurrentBrowserTabs
	chromium.maxResponseBytes = opts.MaxBrowserResponseBytes
	var httpTransport http.RoundTripper
	if opts.BlockPrivateIPs {
		httpTransport = ssrf.NewPublicTransport(nil)
	}
	return &runtime{
		directory:               directory,
		nameToCommand:           map[string]*runningCommand{},
		maxConcurrentCommands:   opts.MaxConcurrentCommands,
		maxCommandTimeout:       opts.MaxCommandTimeout,
		blockPrivateIPs:         opts.BlockPrivateIPs,
		nameToTerminal:          map[string]*managedTerminal{},
		pendingTerminalNameSet:  map[string]struct{}{},
		scrollbackBytes:         defaultScrollbackBytes,
		subscriberBufferSize:    defaultSubscriberChannelSize,
		procRoot:                "/proc",
		selfPID:                 os.Getpid(),
		chromium:                chromium,
		renderer:                chromium,
		fetchedDir:              defaultFetchedDir,
		maxFetchBodyBytes:       defaultMaxFetchBodyBytes,
		httpTransport:           httpTransport,
		fetchCacheTTL:           defaultFetchCacheTTL,
		externalHostMinInterval: defaultExternalHostMinInterval,
		urlToFetchCacheEntry:    map[string]fetchCacheEntry{},
		hostToNextAllowedTime:   map[string]time.Time{},
	}, nil
}

// SetSelfPID overrides the PID whose listening ports are excluded from ListListeningPorts.
func (s *Service) SetSelfPID(pid int) {
	s.selfPID = pid
}

func (s *Service) start(context.Context) (func(), error) {
	return func() {
		s.shutdownTerminals()
		s.chromium.shutdown()
	}, nil
}

// resolvePath resolves a path against the workspace, unless absolute. It
// confines nothing: a caller holding a shell can reach anywhere anyway.
func (r *runtime) resolvePath(path string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(r.directory, path)
}

// resolveWorkingDirectory resolves a working directory and checks that it exists and is a directory, so spawning a
// child never surfaces a missing directory as a misleading fork/exec error on the shell binary.
func (r *runtime) resolveWorkingDirectory(path string) (string, error) {
	workingDirectory := r.resolvePath(path)
	info, err := os.Stat(workingDirectory)
	if err != nil {
		return "", fileError(err)
	}
	if !info.IsDir() {
		return "", status.Errorf(codes.FailedPrecondition, "%s is not a directory", workingDirectory).Err()
	}
	return workingDirectory, nil
}

// fileError returns a filesystem error as the gRPC status its cause maps to.
func fileErrorCode(err error) codes.Code {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return codes.NotFound
	case errors.Is(err, fs.ErrPermission):
		return codes.PermissionDenied
	case errors.Is(err, syscall.EISDIR), errors.Is(err, syscall.ENOTDIR):
		return codes.FailedPrecondition
	default:
		return codes.Internal
	}
}

func fileError(err error) error {
	return status.Errorf(fileErrorCode(err), "%v", err).Err()
}
