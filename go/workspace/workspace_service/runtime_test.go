package workspace_service

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// newTestService returns a service over a fresh workspace, and its directory.
func newTestService(t *testing.T) (*Service, string) {
	t.Helper()
	directory := t.TempDir()
	service, err := New(&Opts{Directory: directory})
	require.NoError(t, err)
	return service, directory
}

func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
}

func TestNewResolvesDirectory(t *testing.T) {
	directory := t.TempDir()
	t.Chdir(directory)
	service, err := New(&Opts{Directory: "."})
	require.NoError(t, err)
	require.Equal(t, directory, service.directory)

	writeTestFile(t, filepath.Join(directory, "file"), "")
	for _, invalidDirectory := range []string{"missing", "file"} {
		_, err := New(&Opts{Directory: invalidDirectory})
		require.Error(t, err, invalidDirectory)
	}
}

func TestResolvePath(t *testing.T) {
	runtime := &runtime{directory: "/work"}
	require.Equal(t, "/work/a/b", runtime.resolvePath("a/b"))
	require.Equal(t, "/work", runtime.resolvePath(""))
	require.Equal(t, "/other", runtime.resolvePath("/other/./"))
	require.Equal(t, "/sibling", runtime.resolvePath("../sibling"))
}

func TestNewHardeningOpts(t *testing.T) {
	directory := t.TempDir()

	for _, testCase := range []struct {
		name string
		opts *Opts
	}{
		{name: "negative max concurrent commands", opts: &Opts{Directory: directory, MaxConcurrentCommands: -1}},
		{name: "negative max command timeout", opts: &Opts{Directory: directory, MaxCommandTimeout: -time.Second}},
		{name: "negative max concurrent browser tabs", opts: &Opts{Directory: directory, MaxConcurrentBrowserTabs: -1}},
		{name: "negative max browser response bytes", opts: &Opts{Directory: directory, MaxBrowserResponseBytes: -1}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := New(testCase.opts)
			require.Error(t, err)
		})
	}

	service, err := New(&Opts{
		Directory:                directory,
		BlockPrivateIPs:          true,
		MaxConcurrentCommands:    8,
		MaxCommandTimeout:        5 * time.Minute,
		MaxConcurrentBrowserTabs: 3,
		MaxBrowserResponseBytes:  4 << 20,
	})
	require.NoError(t, err)
	require.True(t, service.blockPrivateIPs)
	require.NotNil(t, service.httpTransport)
	require.Equal(t, 8, service.maxConcurrentCommands)
	require.Equal(t, 5*time.Minute, service.maxCommandTimeout)
	require.True(t, service.chromium.blockPrivateIPs)
	require.Equal(t, 3, service.chromium.maxConcurrentTabs)
	require.Equal(t, int64(4<<20), service.chromium.maxResponseBytes)
}
