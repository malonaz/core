package node_service

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/format/index"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	nodeservicepb "github.com/malonaz/core/genproto/workspace/node_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/uuid"
)

const testFilesystem = "organizations/o/users/u/filesystems/repo"

// fakeObjects is an in-memory bucket, shared by the nodes of a test.
type fakeObjects struct {
	mutex       sync.Mutex
	keyToBytes  map[string][]byte
	gets        []string
	headError   map[string]error
	putError    map[string]error
	getError    map[string]error
	deleteError map[string]error
	listError   error
}

func newFakeObjects() *fakeObjects {
	return &fakeObjects{
		keyToBytes:  map[string][]byte{},
		headError:   map[string]error{},
		putError:    map[string]error{},
		getError:    map[string]error{},
		deleteError: map[string]error{},
	}
}

func (f *fakeObjects) Head(ctx context.Context, key string) (objectInfo, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if err := f.headError[key]; err != nil {
		return objectInfo{}, err
	}
	value, ok := f.keyToBytes[key]
	if !ok {
		return objectInfo{}, fs.ErrNotExist
	}
	sum := sha256.Sum256(value)
	return objectInfo{ETag: `"` + hex.EncodeToString(sum[:16]) + `"`, Size: int64(len(value))}, nil
}

func (f *fakeObjects) List(ctx context.Context, prefix string) ([]object, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.listError != nil {
		return nil, f.listError
	}
	var listed []object
	for key, value := range f.keyToBytes {
		if strings.HasPrefix(key, prefix) {
			listed = append(listed, object{Key: key, Size: int64(len(value))})
		}
	}
	return listed, nil
}

func (f *fakeObjects) Put(ctx context.Context, key string, file *os.File) error {
	f.mutex.Lock()
	err := f.putError[key]
	f.mutex.Unlock()
	if err != nil {
		return err
	}
	value, err := io.ReadAll(file)
	if err != nil {
		return err
	}
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.keyToBytes[key] = value
	return nil
}

func (f *fakeObjects) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.gets = append(f.gets, key)
	if err := f.getError[key]; err != nil {
		return nil, err
	}
	value, ok := f.keyToBytes[key]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(value)), nil
}

func (f *fakeObjects) Delete(ctx context.Context, keys []string) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	for _, key := range keys {
		if err := f.deleteError[key]; err != nil {
			return err
		}
	}
	for _, key := range keys {
		delete(f.keyToBytes, key)
	}
	return nil
}

func (f *fakeObjects) keys() []string {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return slices.Sorted(maps.Keys(f.keyToBytes))
}

func (f *fakeObjects) takeGets() []string {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	gets := slices.Clone(f.gets)
	f.gets = nil
	return gets
}

// bind is a bind mount the fake mounter made.
type bind struct {
	Source   string
	ReadOnly bool
}

// overlay is an overlay mount the fake mounter made.
type overlay struct {
	Lower    string
	Upper    string
	Work     string
	ReadOnly bool
}

// fakeMounter records binds and overlays instead of mounting.
type fakeMounter struct {
	mutex           sync.Mutex
	targetToBind    map[string]bind
	targetToOverlay map[string]overlay
	bindError       error
	overlayError    error
	activeError     error
}

func (f *fakeMounter) Mounted(target string) (bool, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if _, ok := f.targetToBind[target]; ok {
		return true, nil
	}
	_, ok := f.targetToOverlay[target]
	return ok, nil
}

func (f *fakeMounter) Bind(source, target string, readOnly bool) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.bindError != nil {
		return f.bindError
	}
	f.targetToBind[target] = bind{Source: source, ReadOnly: readOnly}
	return nil
}

func (f *fakeMounter) Overlay(lower, upper, work, target string, readOnly bool) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.overlayError != nil {
		return f.overlayError
	}
	f.targetToOverlay[target] = overlay{Lower: lower, Upper: upper, Work: work, ReadOnly: readOnly}
	return nil
}

func (f *fakeMounter) Unmount(target string) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	delete(f.targetToBind, target)
	delete(f.targetToOverlay, target)
	return nil
}

func (f *fakeMounter) ActiveOverlayLowers() (map[string]struct{}, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.activeError != nil {
		return nil, f.activeError
	}
	lowers := map[string]struct{}{}
	for _, mounted := range f.targetToOverlay {
		lowers[filepath.Clean(mounted.Lower)] = struct{}{}
	}
	return lowers, nil
}

func (f *fakeMounter) ActiveBinds(root string) (map[string]string, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.activeError != nil {
		return nil, f.activeError
	}
	prefix := filepath.Clean(root) + string(filepath.Separator)
	targetToSource := map[string]string{}
	for target, mounted := range f.targetToBind {
		source := filepath.Clean(mounted.Source)
		if strings.HasPrefix(source, prefix) {
			targetToSource[filepath.Clean(target)] = source
		}
	}
	return targetToSource, nil
}

// fakeQuotas records projects and limits instead of setting them.
type fakeQuotas struct {
	mutex          sync.Mutex
	pathToProject  map[string]uint32
	projectToLimit map[uint32]int64
	projectToUsage map[uint32]quotaUsage
	// usageError fails every Usage when set.
	usageError error
}

func (f *fakeQuotas) SetProject(path string, project uint32) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.pathToProject[path] = project
	return nil
}

func (f *fakeQuotas) SetLimit(project uint32, quotaBytes int64) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if quotaBytes == 0 {
		delete(f.projectToLimit, project)
		return nil
	}
	f.projectToLimit[project] = quotaBytes
	return nil
}

func (f *fakeQuotas) Usage(project uint32) (quotaUsage, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.usageError != nil {
		return quotaUsage{}, f.usageError
	}
	usage := f.projectToUsage[project]
	_, usage.Limited = f.projectToLimit[project]
	return usage, nil
}

// fakeDisk returns controllable disk stats.
type fakeDisk struct {
	mutex      sync.Mutex
	stats      diskStats
	statsFn    func() (diskStats, error)
	statsError error
}

func (f *fakeDisk) Stats() (diskStats, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.statsError != nil {
		return diskStats{}, f.statsError
	}
	if f.statsFn != nil {
		return f.statsFn()
	}
	return f.stats, nil
}

// fakeTainter records disk-pressure taint changes.
type fakeTainter struct {
	mutex     sync.Mutex
	pressured bool
	setCalls  []bool
	setError  error
	getError  error
}

func (f *fakeTainter) SetDiskPressure(_ context.Context, pressured bool) (bool, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.setCalls = append(f.setCalls, pressured)
	if f.setError != nil {
		return false, f.setError
	}
	changed := f.pressured != pressured
	f.pressured = pressured
	return changed, nil
}

func (f *fakeTainter) DiskPressure(context.Context) (bool, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.getError != nil {
		return false, f.getError
	}
	return f.pressured, nil
}

// testNode is one node's agent over its own disk.
type testNode struct {
	service *Service
	mounter *fakeMounter
	quotas  *fakeQuotas
	disk    *fakeDisk
	tainter *fakeTainter
	clock   time.Time
	csi     *nodeServer
}

func newTestNode(t *testing.T, objects *fakeObjects, caches ...string) *testNode {
	t.Helper()
	return newTestNodeWithOpts(t, objects, &Opts{Directory: t.TempDir(), NodeName: "node", Caches: caches})
}

func newTestNodeWithOpts(t *testing.T, objects *fakeObjects, opts *Opts) *testNode {
	t.Helper()
	service, err := New(opts)
	require.NoError(t, err)
	mounter := &fakeMounter{targetToBind: map[string]bind{}, targetToOverlay: map[string]overlay{}}
	quotas := &fakeQuotas{pathToProject: map[string]uint32{}, projectToLimit: map[uint32]int64{}, projectToUsage: map[uint32]quotaUsage{}}
	disk := &fakeDisk{stats: diskStats{TotalBytes: 100 << 30, UsedBytes: 10 << 30}}
	tainter := &fakeTainter{}
	node := &testNode{
		service: service,
		mounter: mounter,
		quotas:  quotas,
		disk:    disk,
		tainter: tainter,
		clock:   time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC),
		csi:     &nodeServer{service: service},
	}
	service.objects, service.mounter, service.quotas, service.disk, service.tainter = objects, mounter, quotas, disk, tainter
	service.now = func() time.Time { return node.clock }
	require.NoError(t, service.createLayout())
	return node
}

// publish mounts the test filesystem as a workspace pod would, and returns its copy's path.
func (n *testNode) publish(t *testing.T, kind string, readOnly bool) string {
	t.Helper()
	volumeContext := map[string]string{filesystemAttribute: testFilesystem, kindAttribute: kind, "readOnly": "false"}
	return n.publishVolume(t, volumeContext, readOnly)
}

func (n *testNode) publishVolume(t *testing.T, volumeContext map[string]string, readOnly bool) string {
	t.Helper()
	target := filepath.Join(t.TempDir(), "mount")
	request := &csi.NodePublishVolumeRequest{TargetPath: target, Readonly: readOnly, VolumeContext: volumeContext}
	_, err := n.csi.NodePublishVolume(context.Background(), request)
	require.NoError(t, err)
	return n.mounter.targetToBind[target].Source
}

func (n *testNode) snapshot(t *testing.T, requestID string) (*pb.Snapshot, error) {
	t.Helper()
	request := &nodeservicepb.SnapshotFilesystemRequest{
		Snapshot:  &pb.Snapshot{Name: testFilesystem + "/snapshots/" + requestID, Trigger: pb.Snapshot_TRIGGER_TURN, Turn: "turn"},
		RequestId: requestID,
	}
	return n.service.SnapshotFilesystem(context.Background(), request)
}

// testFile is what a test compares of a path.
type testFile struct {
	Mode    fs.FileMode
	Content string
}

// readTree returns every path of a directory with its mode and content, or link target.
func readTree(t *testing.T, directory string) map[string]testFile {
	t.Helper()
	pathToFile := map[string]testFile{}
	walk := func(path string, entry fs.DirEntry, err error) error {
		require.NoError(t, err)
		if path == directory {
			return nil
		}
		relativePath, err := filepath.Rel(directory, path)
		require.NoError(t, err)
		info, err := entry.Info()
		require.NoError(t, err)
		file := testFile{Mode: info.Mode()}
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			file.Content, err = os.Readlink(path)
			require.NoError(t, err)
		case info.Mode().IsRegular():
			content, err := os.ReadFile(path)
			require.NoError(t, err)
			file.Content = string(content)
		}
		pathToFile[relativePath] = file
		return nil
	}
	require.NoError(t, filepath.WalkDir(directory, walk))
	return pathToFile
}

func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
}

// snapshotPaths returns a snapshot's added, changed and deleted paths.
func snapshotPaths(snapshot *pb.Snapshot) [3][]string {
	return [3][]string{snapshot.GetAdded(), snapshot.GetChanged(), snapshot.GetDeleted()}
}

func TestSnapshotAndRestore(t *testing.T) {
	objects := newFakeObjects()
	nodeA := newTestNode(t, objects)

	// A new filesystem mounts as an empty copy.
	copyA := nodeA.publish(t, kindLocal, false)
	require.Equal(t, nodeA.service.localPath(testFilesystem), copyA)
	require.Empty(t, readTree(t, copyA))

	writeTestFile(t, filepath.Join(copyA, "a.txt"), "a")
	writeTestFile(t, filepath.Join(copyA, "directory", "b.txt"), "b")
	require.NoError(t, os.Symlink("a.txt", filepath.Join(copyA, "link")))
	firstRequestID := uuid.MustNewV7().String()
	first, err := nodeA.snapshot(t, firstRequestID)
	require.NoError(t, err)
	require.Equal(t, [3][]string{{"a.txt", "directory", "directory/b.txt", "link"}, nil, nil}, snapshotPaths(first))
	require.Positive(t, first.GetSizeBytes())

	// A retry answers the first attempt's snapshot, though the copy changed since.
	writeTestFile(t, filepath.Join(copyA, "a.txt"), "a, changed")
	retried, err := nodeA.snapshot(t, firstRequestID)
	require.NoError(t, err)
	grpcrequire.Equal(t, first, retried)

	require.NoError(t, os.Remove(filepath.Join(copyA, "directory", "b.txt")))
	writeTestFile(t, filepath.Join(copyA, "c.txt"), "c")
	second, err := nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)
	require.Equal(t, [3][]string{{"c.txt"}, {"a.txt"}, {"directory/b.txt"}}, snapshotPaths(second))

	// An unchanged copy stores nothing.
	third, err := nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)
	require.Equal(t, [3][]string{}, snapshotPaths(third))
	require.Zero(t, third.GetSizeBytes())
	expectedKeys := []string{
		testFilesystem + "/00000000000000000001.full.tar.zst",
		testFilesystem + "/00000000000000000002.incremental.tar.zst",
	}
	require.Equal(t, expectedKeys, objects.keys())

	// Another node restores the full snapshot and its increment.
	nodeB := newTestNode(t, objects)
	copyB := nodeB.publish(t, kindLocal, false)
	require.Equal(t, readTree(t, copyA), readTree(t, copyB))

	// Node A finds its copy stale once B snapshots, and restores B's state.
	require.NoError(t, os.RemoveAll(filepath.Join(copyB, "directory")))
	fourth, err := nodeB.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)
	require.Equal(t, [3][]string{nil, nil, {"directory"}}, snapshotPaths(fourth))
	writeTestFile(t, filepath.Join(copyA, "unsnapshotted.txt"), "lost")
	copyA = nodeA.publish(t, kindLocal, false)
	require.Equal(t, readTree(t, copyB), readTree(t, copyA))
}

func TestSnapshotWritesFullAfterIncrementalsPileUp(t *testing.T) {
	objects := newFakeObjects()
	node := newTestNode(t, objects)
	copyPath := node.publish(t, kindLocal, false)
	// A big, unchanging file keeps every increment under the ratio.
	big := make([]byte, 1<<16)
	_, err := rand.Read(big)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(copyPath, "big.bin"), big, 0o644))
	// A full, fullSnapshotTurns incrementals, then a full again.
	var expectedKeys []string
	for sequence := int64(1); sequence <= fullSnapshotTurns+2; sequence++ {
		writeTestFile(t, filepath.Join(copyPath, "file.txt"), strings.Repeat("x", int(sequence)))
		_, err := node.snapshot(t, uuid.MustNewV7().String())
		require.NoError(t, err)
		full := sequence == 1 || sequence == fullSnapshotTurns+2
		expectedKeys = append(expectedKeys, objectKey(testFilesystem, sequence, full))
	}
	require.Equal(t, expectedKeys, objects.keys())

	// A restore starts from the latest full.
	delete(objects.keyToBytes, expectedKeys[0])
	restored := newTestNode(t, objects).publish(t, kindLocal, false)
	require.Equal(t, readTree(t, copyPath), readTree(t, restored))
}

func TestSnapshotFindsEditKeepingSizeAndModTime(t *testing.T) {
	node := newTestNode(t, newFakeObjects())
	copyPath := node.publish(t, kindLocal, false)
	path := filepath.Join(copyPath, "a.txt")
	writeTestFile(t, path, "a")
	info, err := os.Stat(path)
	require.NoError(t, err)
	_, err = node.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)

	// Wait past one coarse kernel tick so ctime advances on pre-6.13 kernels without multigrain timestamps.
	time.Sleep(15 * time.Millisecond)
	writeTestFile(t, path, "b")
	require.NoError(t, os.Chtimes(path, info.ModTime(), info.ModTime()))
	snapshot, err := node.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)
	require.Equal(t, [3][]string{nil, {"a.txt"}, nil}, snapshotPaths(snapshot))
}

// writeTestIndex writes a git index tracking names into a repository's .git.
func writeTestIndex(t *testing.T, gitDir string, names ...string) {
	t.Helper()
	idx := &index.Index{Version: 2}
	for _, name := range names {
		idx.Entries = append(idx.Entries, &index.Entry{Name: name, Mode: filemode.Regular})
	}
	var buffer bytes.Buffer
	require.NoError(t, index.NewEncoder(&buffer).Encode(idx))
	writeTestFile(t, filepath.Join(gitDir, "index"), buffer.String())
}

func TestWalkCopyLeavesOutIgnoredFiles(t *testing.T) {
	copyPath := t.TempDir()
	for name, content := range map[string]string{
		// Outside any repository nothing is ignored.
		"notes.log": "",
		// The repository: info/exclude, then .gitignore files, the deeper taking precedence.
		"repo/.git/info/exclude": "*.log\n",
		"repo/.gitignore":        "# build outputs\nplz-out/\nbuild/\n!keep.log\n",
		"repo/a.go":              "",
		"repo/x.log":             "",
		"repo/keep.log":          "",
		"repo/plz-out/bin/tool":  "",
		"repo/build/out.o":       "",
		"repo/build/tracked.txt": "",
		"repo/sub/.gitignore":    "*.tmp\n",
		"repo/sub/c.tmp":         "",
		"repo/c.tmp":             "",
		// A nested repository has only its own rules.
		"repo/vendor/lib/.git/HEAD":  "",
		"repo/vendor/lib/.gitignore": "*.go\n",
		"repo/vendor/lib/x.go":       "",
		"repo/vendor/lib/y.log":      "",
		// A linked worktree whose gitdir is outside the copy still applies .gitignore.
		"worktree/.git":       "gitdir: /elsewhere",
		"worktree/.gitignore": "*.log\n",
		"worktree/z.log":      "",
		"worktree/keep.go":    "",
	} {
		writeTestFile(t, filepath.Join(copyPath, name), content)
	}
	// Tracked files are kept though a pattern matches them.
	writeTestIndex(t, filepath.Join(copyPath, "repo", ".git"), "a.go", "build/tracked.txt")

	root, err := os.OpenRoot(copyPath)
	require.NoError(t, err)
	defer root.Close()
	files, err := walkCopy(root)
	require.NoError(t, err)
	expected := []string{
		"notes.log",
		"repo",
		"repo/.git",
		"repo/.git/index",
		"repo/.git/info",
		"repo/.git/info/exclude",
		"repo/.gitignore",
		"repo/a.go",
		"repo/build",
		"repo/build/tracked.txt",
		"repo/c.tmp",
		"repo/keep.log",
		"repo/sub",
		"repo/sub/.gitignore",
		"repo/vendor",
		"repo/vendor/lib",
		"repo/vendor/lib/.git",
		"repo/vendor/lib/.git/HEAD",
		"repo/vendor/lib/.gitignore",
		"repo/vendor/lib/y.log",
		"worktree",
		"worktree/.git",
		"worktree/.gitignore",
		"worktree/keep.go",
	}
	require.Equal(t, expected, filePaths(files))
}

func TestWalkCopyLinkedWorktrees(t *testing.T) {
	t.Run("relative gitdir with commondir and nested gitignore", func(t *testing.T) {
		copyPath := t.TempDir()
		for name, content := range map[string]string{
			"repo/.git/info/exclude":            "*.log\n",
			"repo/.git/worktrees/rel/commondir": "../..\n",
			"wt/rel/.git":                       "gitdir: ../../repo/.git/worktrees/rel\n",
			"wt/rel/.gitignore":                 "node_modules/\n.pnpm-store/\nplz-out/\nbuild/\n",
			"wt/rel/src.ts":                     "",
			"wt/rel/tracked.log":                "",
			"wt/rel/untracked.log":              "",
			"wt/rel/node_modules/pkg/index.js":  "",
			"wt/rel/.pnpm-store/v3/files/ab":    "",
			"wt/rel/plz-out/bin/tool":           "",
			"wt/rel/build/out.o":                "",
			"wt/rel/build/tracked.txt":          "",
			"wt/rel/sub/.gitignore":             "*.tmp\n",
			"wt/rel/sub/a.tmp":                  "",
			"wt/rel/a.tmp":                      "",
		} {
			writeTestFile(t, filepath.Join(copyPath, name), content)
		}
		writeTestIndex(t, filepath.Join(copyPath, "repo", ".git", "worktrees", "rel"), "tracked.log", "build/tracked.txt")

		root, err := os.OpenRoot(copyPath)
		require.NoError(t, err)
		defer root.Close()
		files, err := walkCopy(root)
		require.NoError(t, err)
		expected := []string{
			"repo",
			"repo/.git",
			"repo/.git/info",
			"repo/.git/info/exclude",
			"repo/.git/worktrees",
			"repo/.git/worktrees/rel",
			"repo/.git/worktrees/rel/commondir",
			"repo/.git/worktrees/rel/index",
			"wt",
			"wt/rel",
			"wt/rel/.git",
			"wt/rel/.gitignore",
			"wt/rel/a.tmp",
			"wt/rel/build",
			"wt/rel/build/tracked.txt",
			"wt/rel/src.ts",
			"wt/rel/sub",
			"wt/rel/sub/.gitignore",
			"wt/rel/tracked.log",
		}
		require.Equal(t, expected, filePaths(files))
	})

	t.Run("absolute gitdir under pod mount prefix", func(t *testing.T) {
		copyPath := t.TempDir()
		for name, content := range map[string]string{
			"repo/.git/info/exclude":            "*.log\n",
			"repo/.git/worktrees/abs/commondir": "/workspace/repo/.git\n",
			"wt/abs/.git":                       "gitdir: /workspace/repo/.git/worktrees/abs\n",
			"wt/abs/.gitignore":                 "node_modules/\n.pnpm-store/\nplz-out/\n",
			"wt/abs/src.ts":                     "",
			"wt/abs/tracked.log":                "",
			"wt/abs/untracked.log":              "",
			"wt/abs/node_modules/pkg/index.js":  "",
			"wt/abs/.pnpm-store/v3/files/ab":    "",
			"wt/abs/plz-out/bin/tool":           "",
		} {
			writeTestFile(t, filepath.Join(copyPath, name), content)
		}
		writeTestIndex(t, filepath.Join(copyPath, "repo", ".git", "worktrees", "abs"), "tracked.log")

		root, err := os.OpenRoot(copyPath)
		require.NoError(t, err)
		defer root.Close()
		files, err := walkCopy(root)
		require.NoError(t, err)
		expected := []string{
			"repo",
			"repo/.git",
			"repo/.git/info",
			"repo/.git/info/exclude",
			"repo/.git/worktrees",
			"repo/.git/worktrees/abs",
			"repo/.git/worktrees/abs/commondir",
			"repo/.git/worktrees/abs/index",
			"wt",
			"wt/abs",
			"wt/abs/.git",
			"wt/abs/.gitignore",
			"wt/abs/src.ts",
			"wt/abs/tracked.log",
		}
		require.Equal(t, expected, filePaths(files))
	})

	t.Run("unreachable gitdir applies gitignore and nested gitignore", func(t *testing.T) {
		copyPath := t.TempDir()
		for name, content := range map[string]string{
			// A plain directory named "wt" must not false-match "/elsewhere/repo/.git/worktrees/wt".
			"wt/keep.txt":                      "",
			"wt-abs/.git":                      "gitdir: /elsewhere/repo/.git/worktrees/wt\n",
			"wt-abs/.gitignore":                "node_modules/\n.pnpm-store/\nplz-out/\n",
			"wt-abs/src.ts":                    "",
			"wt-abs/node_modules/pkg/index.js": "",
			"wt-abs/.pnpm-store/v3/files/ab":   "",
			"wt-abs/plz-out/bin/tool":          "",
			"wt-abs/sub/.gitignore":            "*.tmp\n",
			"wt-abs/sub/x.tmp":                 "",
			"wt-abs/x.tmp":                     "",
			"wt-rel/.git":                      "gitdir: ../../outside/.git/worktrees/wt\n",
			"wt-rel/.gitignore":                "node_modules/\n.pnpm-store/\nplz-out/\n",
			"wt-rel/src.ts":                    "",
			"wt-rel/node_modules/pkg/index.js": "",
			"wt-rel/.pnpm-store/v3/files/ab":   "",
			"wt-rel/plz-out/bin/tool":          "",
		} {
			writeTestFile(t, filepath.Join(copyPath, name), content)
		}

		root, err := os.OpenRoot(copyPath)
		require.NoError(t, err)
		defer root.Close()
		files, err := walkCopy(root)
		require.NoError(t, err)
		expected := []string{
			"wt",
			"wt-abs",
			"wt-abs/.git",
			"wt-abs/.gitignore",
			"wt-abs/src.ts",
			"wt-abs/sub",
			"wt-abs/sub/.gitignore",
			"wt-abs/x.tmp",
			"wt-rel",
			"wt-rel/.git",
			"wt-rel/.gitignore",
			"wt-rel/src.ts",
			"wt/keep.txt",
		}
		require.Equal(t, expected, filePaths(files))
	})

	t.Run("unreachable commondir keeps worktree index and gitignore", func(t *testing.T) {
		copyPath := t.TempDir()
		for name, content := range map[string]string{
			"repo/.git/worktrees/wt/commondir": "/outside/.git\n",
			"wt/.git":                          "gitdir: ../repo/.git/worktrees/wt\n",
			"wt/.gitignore":                    "*.log\n",
			"wt/tracked.log":                   "",
			"wt/untracked.log":                 "",
		} {
			writeTestFile(t, filepath.Join(copyPath, name), content)
		}
		writeTestIndex(t, filepath.Join(copyPath, "repo", ".git", "worktrees", "wt"), "tracked.log")

		root, err := os.OpenRoot(copyPath)
		require.NoError(t, err)
		defer root.Close()
		files, err := walkCopy(root)
		require.NoError(t, err)
		expected := []string{
			"repo",
			"repo/.git",
			"repo/.git/worktrees",
			"repo/.git/worktrees/wt",
			"repo/.git/worktrees/wt/commondir",
			"repo/.git/worktrees/wt/index",
			"wt",
			"wt/.git",
			"wt/.gitignore",
			"wt/tracked.log",
		}
		require.Equal(t, expected, filePaths(files))
	})

	t.Run("failure paths fall back to unknown", func(t *testing.T) {
		copyPath := t.TempDir()
		for name, content := range map[string]string{
			"bad-file/.git":                     "not a gitdir\n",
			"bad-file/.gitignore":               "*.log\n",
			"bad-file/a.log":                    "",
			"empty-target/.git":                 "gitdir:   \n",
			"empty-target/.gitignore":           "*.log\n",
			"empty-target/a.log":                "",
			"corrupt-index/.git":                "gitdir: ../repo/.git/worktrees/corrupt\n",
			"corrupt-index/.gitignore":          "*.log\n",
			"corrupt-index/a.log":               "",
			"repo/.git/worktrees/corrupt/index": "not a valid index",
			"symlink-git/.gitignore":            "*.log\n",
			"symlink-git/a.log":                 "",
		} {
			writeTestFile(t, filepath.Join(copyPath, name), content)
		}
		require.NoError(t, os.Symlink("../repo/.git", filepath.Join(copyPath, "symlink-git", ".git")))

		root, err := os.OpenRoot(copyPath)
		require.NoError(t, err)
		defer root.Close()
		files, err := walkCopy(root)
		require.NoError(t, err)
		expected := []string{
			"bad-file",
			"bad-file/.git",
			"bad-file/.gitignore",
			"bad-file/a.log",
			"corrupt-index",
			"corrupt-index/.git",
			"corrupt-index/.gitignore",
			"corrupt-index/a.log",
			"empty-target",
			"empty-target/.git",
			"empty-target/.gitignore",
			"empty-target/a.log",
			"repo",
			"repo/.git",
			"repo/.git/worktrees",
			"repo/.git/worktrees/corrupt",
			"repo/.git/worktrees/corrupt/index",
			"symlink-git",
			"symlink-git/.git",
			"symlink-git/.gitignore",
			"symlink-git/a.log",
		}
		require.Equal(t, expected, filePaths(files))
	})
}

func TestDiffCopy(t *testing.T) {
	// `a.txt` sorts before `a/b` though a walk visits it after.
	previous := []*nodeservicepb.CopyFile{
		{Path: "a", Mode: uint32(fs.ModeDir)},
		{Path: "a.txt", Size: 1},
		{Path: "a/b", Size: 1},
		{Path: "gone"},
	}
	current := []*nodeservicepb.CopyFile{
		{Path: "a", Mode: uint32(fs.ModeDir)},
		{Path: "a.txt", Size: 2},
		{Path: "a/b", Size: 1},
		{Path: "a/c", Size: 1},
		{Path: "new"},
	}
	changes := diffCopy(previous, current)
	require.Equal(t, [3][]string{{"a/c", "new"}, {"a.txt"}, {"gone"}}, [3][]string{filePaths(changes.added), filePaths(changes.changed), changes.deleted})
}

func TestQuotas(t *testing.T) {
	objects := newFakeObjects()
	node := newTestNode(t, objects)
	publishWithQuota := func(quotaBytes string) string {
		volumeContext := map[string]string{filesystemAttribute: testFilesystem, kindAttribute: kindLocal, quotaBytesAttribute: quotaBytes}
		return node.publishVolume(t, volumeContext, false)
	}
	readProject := func() uint32 {
		state, err := node.service.readState(testFilesystem)
		require.NoError(t, err)
		return state.GetProject()
	}

	// A restored copy is restored into a project of its own, then limited.
	copyPath := publishWithQuota("1048576")
	project := readProject()
	require.NotZero(t, project)
	require.Equal(t, []uint32{project}, slices.Collect(maps.Values(node.quotas.pathToProject)))
	require.Equal(t, map[uint32]int64{project: 1 << 20}, node.quotas.projectToLimit)

	// A snapshot reports the project's usage.
	writeTestFile(t, filepath.Join(copyPath, "a.txt"), "a")
	node.quotas.projectToUsage[project] = quotaUsage{Bytes: 4096, Inodes: 2}
	snapshot, err := node.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)
	require.Equal(t, int64(4096), snapshot.GetUsedBytes())

	// A kept copy takes a changed quota.
	publishWithQuota("2097152")
	require.Equal(t, map[uint32]int64{project: 2 << 20}, node.quotas.projectToLimit)

	// A kept copy made before quotas joins a project, every directory and file in it.
	state, err := node.service.readState(testFilesystem)
	require.NoError(t, err)
	state.Project = 0
	require.NoError(t, node.service.writeState(testFilesystem, state))
	clear(node.quotas.pathToProject)
	clear(node.quotas.projectToLimit)
	publishWithQuota("1048576")
	project = readProject()
	require.NotZero(t, project)
	expectedPathToProject := map[string]uint32{copyPath: project, filepath.Join(copyPath, "a.txt"): project}
	require.Equal(t, expectedPathToProject, node.quotas.pathToProject)
	require.Equal(t, map[uint32]int64{project: 1 << 20}, node.quotas.projectToLimit)

	// Purging lifts the limits.
	purgeFilesystemRequest := &nodeservicepb.PurgeFilesystemRequest{Filesystem: testFilesystem}
	_, err = node.service.PurgeFilesystem(context.Background(), purgeFilesystemRequest)
	require.NoError(t, err)
	require.Empty(t, node.quotas.projectToLimit)

	// An invalid quota is refused.
	for _, quotaBytes := range []string{"-1", "ten"} {
		target := filepath.Join(t.TempDir(), "mount")
		volumeContext := map[string]string{filesystemAttribute: testFilesystem, kindAttribute: kindLocal, quotaBytesAttribute: quotaBytes}
		request := &csi.NodePublishVolumeRequest{TargetPath: target, VolumeContext: volumeContext}
		_, err := node.csi.NodePublishVolume(context.Background(), request)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	}
}

// TestQuotaABIMatchesKernel checks the structs and derived requests against the values the
// kernel headers expand to on amd64.
func TestQuotaABIMatchesKernel(t *testing.T) {
	require.Equal(t, [2]uintptr{28, 112}, [2]uintptr{unsafe.Sizeof(fsxattr{}), unsafe.Sizeof(diskQuota{})})
	expected := [4]uintptr{0x801c581f, 0x401c5820, 0x580302, 0x580402}
	require.Equal(t, expected, [4]uintptr{fsIocFSGetXattr, fsIocFSSetXattr, quotaCommand(xqmGetQuota), quotaCommand(xqmSetLimits)})
}

func TestQuotaFailuresSpareCopies(t *testing.T) {
	publishWithQuota := func(node *testNode) string {
		volumeContext := map[string]string{filesystemAttribute: testFilesystem, kindAttribute: kindLocal, quotaBytesAttribute: "1048576"}
		return node.publishVolume(t, volumeContext, false)
	}
	purge := func(node *testNode) {
		purgeFilesystemRequest := &nodeservicepb.PurgeFilesystemRequest{Filesystem: testFilesystem}
		_, err := node.service.PurgeFilesystem(context.Background(), purgeFilesystemRequest)
		require.NoError(t, err)
	}

	t.Run("a state without its copy still lifts the limits", func(t *testing.T) {
		node := newTestNode(t, newFakeObjects())
		copyPath := publishWithQuota(node)
		require.NoError(t, os.RemoveAll(copyPath))
		purge(node)
		require.Empty(t, node.quotas.projectToLimit)
	})

	t.Run("a corrupt state still removes the copy, keeping the limits", func(t *testing.T) {
		node := newTestNode(t, newFakeObjects())
		copyPath := publishWithQuota(node)
		require.NoError(t, os.WriteFile(node.service.statePath(testFilesystem), []byte("corrupt"), 0o644))
		purge(node)
		require.NoDirExists(t, copyPath)
		require.NoFileExists(t, node.service.statePath(testFilesystem))
		require.Len(t, node.quotas.projectToLimit, 1)
	})

	t.Run("a failed usage read still snapshots", func(t *testing.T) {
		node := newTestNode(t, newFakeObjects())
		copyPath := publishWithQuota(node)
		writeTestFile(t, filepath.Join(copyPath, "a.txt"), "a")
		node.quotas.usageError = errors.New("quotactl failed")
		snapshot, err := node.snapshot(t, uuid.MustNewV7().String())
		require.NoError(t, err)
		require.Equal(t, [3][]string{{"a.txt"}, nil, nil}, snapshotPaths(snapshot))
		require.Zero(t, snapshot.GetUsedBytes())
	})
}

func TestAllocateProjectSkipsLimitedProjects(t *testing.T) {
	node := newTestNode(t, newFakeObjects())
	// Every project left limited, none holding files: none is free.
	node.service.quotas = limitedQuotas{node.quotas}
	_, err := node.service.allocateProject()
	require.ErrorContains(t, err, "no unused project")
}

// limitedQuotas reports every project limited and empty.
type limitedQuotas struct{ *fakeQuotas }

func (limitedQuotas) Usage(uint32) (quotaUsage, error) {
	return quotaUsage{Limited: true}, nil
}

func TestSnapshotWithoutCopy(t *testing.T) {
	node := newTestNode(t, newFakeObjects())
	_, err := node.snapshot(t, uuid.MustNewV7().String())
	grpcrequire.Error(t, codes.FailedPrecondition, err)
}

func TestPurgeFilesystem(t *testing.T) {
	objects := newFakeObjects()
	node := newTestNode(t, objects)
	otherNode := newTestNode(t, objects)
	copyPath := node.publish(t, kindLocal, false)
	writeTestFile(t, filepath.Join(copyPath, "a.txt"), "a")
	_, err := node.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)
	otherNode.publish(t, kindLocal, false)

	request := &nodeservicepb.PurgeFilesystemRequest{Filesystem: testFilesystem}
	for range 2 {
		_, err := node.service.PurgeFilesystem(context.Background(), request)
		require.NoError(t, err)
	}
	require.Empty(t, objects.keys())
	_, err = os.Lstat(copyPath)
	require.ErrorIs(t, err, fs.ErrNotExist)

	// The other node's copy is stale: a filesystem made again under the name starts empty.
	require.Empty(t, readTree(t, otherNode.publish(t, kindLocal, false)))
}

func TestPublishAndUnpublish(t *testing.T) {
	node := newTestNode(t, newFakeObjects())
	target := filepath.Join(t.TempDir(), "mount")
	publishRequest := &csi.NodePublishVolumeRequest{
		TargetPath:    target,
		Readonly:      true,
		VolumeContext: map[string]string{filesystemAttribute: testFilesystem, kindAttribute: kindShared},
	}
	// Publishing twice binds once.
	for range 2 {
		_, err := node.csi.NodePublishVolume(context.Background(), publishRequest)
		require.NoError(t, err)
	}
	expected := map[string]bind{target: {Source: node.service.sharedPath(testFilesystem), ReadOnly: true}}
	require.Equal(t, expected, node.mounter.targetToBind)
	require.DirExists(t, node.service.sharedPath(testFilesystem))

	unpublishRequest := &csi.NodeUnpublishVolumeRequest{TargetPath: target}
	for range 2 {
		_, err := node.csi.NodeUnpublishVolume(context.Background(), unpublishRequest)
		require.NoError(t, err)
	}
	require.Empty(t, node.mounter.targetToBind)
	require.NoDirExists(t, target)

	for _, volumeContext := range []map[string]string{
		{filesystemAttribute: "../escape", kindAttribute: kindLocal},
		{filesystemAttribute: testFilesystem, kindAttribute: "other"},
	} {
		invalidRequest := &csi.NodePublishVolumeRequest{TargetPath: target, VolumeContext: volumeContext}
		_, err := node.csi.NodePublishVolume(context.Background(), invalidRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	}
}

// writeTestSnapshot writes a snapshot of raw tar entries, as an attacker might.
func writeTestSnapshot(t *testing.T, header *snapshotHeader, entries []*tar.Header) []byte {
	t.Helper()
	buffer := &bytes.Buffer{}
	encoder, err := zstd.NewWriter(buffer)
	require.NoError(t, err)
	tarWriter := tar.NewWriter(encoder)
	headerBytes := []byte(`{"snapshot":"s","full":true}`)
	if len(header.Deleted) > 0 {
		headerBytes = []byte(`{"snapshot":"s","full":true,"deleted":["` + strings.Join(header.Deleted, `","`) + `"]}`)
	}
	require.NoError(t, tarWriter.WriteHeader(&tar.Header{Name: "snapshot.json", Mode: 0o644, Size: int64(len(headerBytes))}))
	_, err = tarWriter.Write(headerBytes)
	require.NoError(t, err)
	for _, entry := range entries {
		// Owned by the test's user, so only the escape can fail it.
		entry.Uid, entry.Gid = os.Getuid(), os.Getgid()
		require.NoError(t, tarWriter.WriteHeader(entry))
	}
	require.NoError(t, tarWriter.Close())
	require.NoError(t, encoder.Close())
	return buffer.Bytes()
}

func TestExtractStaysInsideCopy(t *testing.T) {
	outside := t.TempDir()
	expectedError := map[string]string{
		"parent path":         "path is not local",
		"through symlink":     "path escapes from parent",
		"deleted parent path": "is not local",
	}
	for name, snapshot := range map[string][]byte{
		"parent path": writeTestSnapshot(t, &snapshotHeader{}, []*tar.Header{{Name: "../escaped", Typeflag: tar.TypeReg, Mode: 0o644}}),
		"through symlink": writeTestSnapshot(t, &snapshotHeader{}, []*tar.Header{
			{Name: "link", Typeflag: tar.TypeSymlink, Linkname: outside},
			{Name: "link/escaped", Typeflag: tar.TypeReg, Mode: 0o644},
		}),
		"deleted parent path": writeTestSnapshot(t, &snapshotHeader{Deleted: []string{"../escaped"}}, nil),
	} {
		root, err := os.OpenRoot(t.TempDir())
		require.NoError(t, err)
		err = extractSnapshot(root, bytes.NewReader(snapshot))
		require.ErrorContains(t, err, expectedError[name], name)
		require.NoError(t, root.Close())
	}
	require.Empty(t, readTree(t, outside))
}

func TestUnescapeMountPoint(t *testing.T) {
	require.Equal(t, "/var/lib/a b", unescapeMountPoint(`/var/lib/a\040b`))
	require.Equal(t, "/plain", unescapeMountPoint("/plain"))
}

// allocatedBytes sums the blocks allocated to paths, as du counts them.
func allocatedBytes(t *testing.T, paths ...string) int64 {
	t.Helper()
	var total int64
	for _, path := range paths {
		info, err := os.Lstat(path)
		require.NoError(t, err)
		total += info.Sys().(*syscall.Stat_t).Blocks * 512
	}
	return total
}

func TestMeasureSharedFilesystem(t *testing.T) {
	node := newTestNode(t, newFakeObjects())
	notes := node.service.sharedPath(testFilesystem)
	writeTestFile(t, filepath.Join(notes, "a.txt"), strings.Repeat("a", 10000))
	writeTestFile(t, filepath.Join(notes, "directory", "b.txt"), "b")
	// A hard link counts once, a symlink is not followed.
	require.NoError(t, os.Link(filepath.Join(notes, "a.txt"), filepath.Join(notes, "directory", "hard")))
	outside := filepath.Join(t.TempDir(), "outside.txt")
	writeTestFile(t, outside, strings.Repeat("o", 100000))
	require.NoError(t, os.Symlink(outside, filepath.Join(notes, "link")))
	// Another filesystem's files are not counted.
	writeTestFile(t, node.service.sharedPath("organizations/o/users/u/filesystems/other/c.txt"), strings.Repeat("c", 10000))

	measureSharedFilesystemRequest := &nodeservicepb.MeasureSharedFilesystemRequest{Filesystem: testFilesystem}
	response, err := node.service.MeasureSharedFilesystem(context.Background(), measureSharedFilesystemRequest)
	require.NoError(t, err)
	expected := &nodeservicepb.MeasureSharedFilesystemResponse{
		UsedBytes: allocatedBytes(t, notes, filepath.Join(notes, "a.txt"), filepath.Join(notes, "directory"),
			filepath.Join(notes, "directory", "b.txt"), filepath.Join(notes, "link")),
	}
	grpcrequire.Equal(t, expected, response)
	require.Greater(t, response.GetUsedBytes(), int64(10000))

	// A filesystem without a directory holds nothing.
	measureSharedFilesystemRequest = &nodeservicepb.MeasureSharedFilesystemRequest{Filesystem: "organizations/o/users/u/filesystems/missing"}
	response, err = node.service.MeasureSharedFilesystem(context.Background(), measureSharedFilesystemRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &nodeservicepb.MeasureSharedFilesystemResponse{}, response)

	measureSharedFilesystemRequest = &nodeservicepb.MeasureSharedFilesystemRequest{Filesystem: "../escape"}
	_, err = node.service.MeasureSharedFilesystem(context.Background(), measureSharedFilesystemRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)
}

func TestRequireSharedMount(t *testing.T) {
	node := newTestNode(t, newFakeObjects())
	node.service.opts.RequireSharedMount = true
	target := filepath.Join(t.TempDir(), "mount")
	publishRequest := &csi.NodePublishVolumeRequest{
		TargetPath:    target,
		VolumeContext: map[string]string{filesystemAttribute: testFilesystem, kindAttribute: kindShared},
	}
	measureSharedFilesystemRequest := &nodeservicepb.MeasureSharedFilesystemRequest{Filesystem: testFilesystem}

	// Nothing mounted at shared/: SHARED files would land on the node's disk.
	_, err := node.csi.NodePublishVolume(context.Background(), publishRequest)
	grpcrequire.Error(t, codes.Unavailable, err)
	_, err = node.service.MeasureSharedFilesystem(context.Background(), measureSharedFilesystemRequest)
	grpcrequire.Error(t, codes.Unavailable, err)
	require.NoDirExists(t, node.service.sharedPath(testFilesystem))
	require.Empty(t, node.mounter.targetToBind)

	// A LOCAL filesystem mounts regardless.
	node.publish(t, kindLocal, false)

	sharedRoot := filepath.Join(node.service.directory, sharedDirectory)
	require.NoError(t, node.mounter.Bind("efs", sharedRoot, false))
	_, err = node.csi.NodePublishVolume(context.Background(), publishRequest)
	require.NoError(t, err)
	_, err = node.service.MeasureSharedFilesystem(context.Background(), measureSharedFilesystemRequest)
	require.NoError(t, err)
	expected := bind{Source: node.service.sharedPath(testFilesystem)}
	require.Equal(t, expected, node.mounter.targetToBind[target])
}

func TestHeadSnapshotAndRestore(t *testing.T) {
	objects := newFakeObjects()
	nodeA := newTestNode(t, objects)
	nodeA.service.opts.HeadMaxBytes = 1024

	copyA := nodeA.publish(t, kindLocal, false)
	writeTestFile(t, filepath.Join(copyA, "a.txt"), "a")
	writeTestFile(t, filepath.Join(copyA, "dir", "b.txt"), "b")
	require.NoError(t, os.Symlink("a.txt", filepath.Join(copyA, "link")))
	_, err := nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)
	require.Equal(t, []string{
		objectKey(testFilesystem, 1, true),
		headKey(testFilesystem),
	}, objects.keys())

	// Incremental snapshot updates head in place.
	writeTestFile(t, filepath.Join(copyA, "a.txt"), "a, changed")
	writeTestFile(t, filepath.Join(copyA, "c.txt"), "c")
	require.NoError(t, os.Remove(filepath.Join(copyA, "dir", "b.txt")))
	_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)
	require.Equal(t, []string{
		objectKey(testFilesystem, 1, true),
		objectKey(testFilesystem, 2, false),
		headKey(testFilesystem),
	}, objects.keys())

	// An unchanged copy leaves head untouched.
	headBefore := slices.Clone(objects.keyToBytes[headKey(testFilesystem)])
	_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)
	require.Equal(t, headBefore, objects.keyToBytes[headKey(testFilesystem)])

	// Another node restores from head alone, never downloading the chain.
	objects.takeGets()
	nodeB := newTestNode(t, objects)
	nodeB.service.opts.HeadMaxBytes = 1024
	copyB := nodeB.publish(t, kindLocal, false)
	require.Equal(t, []string{headKey(testFilesystem)}, objects.takeGets())
	require.Equal(t, readTree(t, copyA), readTree(t, copyB))

	// Chain compaction counters survive a head restore.
	stateB, err := nodeB.service.readState(testFilesystem)
	require.NoError(t, err)
	expectedChain := [4]int64{
		2,
		int64(len(objects.keyToBytes[objectKey(testFilesystem, 1, true)])),
		1,
		int64(len(objects.keyToBytes[objectKey(testFilesystem, 2, false)])),
	}
	require.Equal(t, expectedChain, [4]int64{
		stateB.GetSequence(),
		stateB.GetFullBytes(),
		int64(stateB.GetIncrementals()),
		stateB.GetIncrementalBytes(),
	})
	require.True(t, stateB.GetHasHead())

	// Purging deletes head along with the chain.
	purgeRequest := &nodeservicepb.PurgeFilesystemRequest{Filesystem: testFilesystem}
	_, err = nodeB.service.PurgeFilesystem(context.Background(), purgeRequest)
	require.NoError(t, err)
	require.Empty(t, objects.keys())
}

func TestHeadGrowsPastLimitAndShrinksBack(t *testing.T) {
	objects := newFakeObjects()
	nodeA := newTestNode(t, objects)
	nodeA.service.opts.HeadMaxBytes = 1024

	copyA := nodeA.publish(t, kindLocal, false)
	writeTestFile(t, filepath.Join(copyA, "small.txt"), "hello")
	_, err := nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)
	require.Contains(t, objects.keys(), headKey(testFilesystem))

	// Growing past --head-max-bytes deletes head.
	writeTestFile(t, filepath.Join(copyA, "big.bin"), strings.Repeat("x", 2048))
	_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)
	require.Equal(t, []string{
		objectKey(testFilesystem, 1, true),
		objectKey(testFilesystem, 2, false),
	}, objects.keys())

	// Restoring downloads the chain without trying head.
	objects.takeGets()
	nodeB := newTestNode(t, objects)
	nodeB.service.opts.HeadMaxBytes = 1024
	copyB := nodeB.publish(t, kindLocal, false)
	require.Equal(t, []string{
		objectKey(testFilesystem, 1, true),
		objectKey(testFilesystem, 2, false),
	}, objects.takeGets())
	require.Equal(t, readTree(t, copyA), readTree(t, copyB))

	// Shrinking back under the limit writes head again.
	require.NoError(t, os.Remove(filepath.Join(copyB, "big.bin")))
	_, err = nodeB.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)
	require.Contains(t, objects.keys(), headKey(testFilesystem))

	objects.takeGets()
	nodeC := newTestNode(t, objects)
	copyC := nodeC.publish(t, kindLocal, false)
	require.Equal(t, []string{headKey(testFilesystem)}, objects.takeGets())
	require.Equal(t, readTree(t, copyB), readTree(t, copyC))
}

func TestHeadFallbacks(t *testing.T) {
	t.Run("stale head after failed upload falls back to chain", func(t *testing.T) {
		objects := newFakeObjects()
		nodeA := newTestNode(t, objects)
		nodeA.service.opts.HeadMaxBytes = 1024

		copyA := nodeA.publish(t, kindLocal, false)
		writeTestFile(t, filepath.Join(copyA, "a.txt"), "v1")
		_, err := nodeA.snapshot(t, uuid.MustNewV7().String())
		require.NoError(t, err)

		// Failing the head upload still commits the incremental snapshot.
		objects.putError[headKey(testFilesystem)] = errors.New("put head failed")
		writeTestFile(t, filepath.Join(copyA, "a.txt"), "v2-updated")
		_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
		require.NoError(t, err)

		objects.takeGets()
		nodeB := newTestNode(t, objects)
		copyB := nodeB.publish(t, kindLocal, false)
		require.Equal(t, []string{
			headKey(testFilesystem),
			objectKey(testFilesystem, 1, true),
			objectKey(testFilesystem, 2, false),
		}, objects.takeGets())
		require.Equal(t, readTree(t, copyA), readTree(t, copyB))
	})

	t.Run("corrupt head mid-extract falls back to chain cleanly", func(t *testing.T) {
		objects := newFakeObjects()
		nodeA := newTestNode(t, objects)
		nodeA.service.opts.HeadMaxBytes = 1024

		copyA := nodeA.publish(t, kindLocal, false)
		writeTestFile(t, filepath.Join(copyA, "a.txt"), "v1")
		_, err := nodeA.snapshot(t, uuid.MustNewV7().String())
		require.NoError(t, err)
		writeTestFile(t, filepath.Join(copyA, "b.txt"), "v2")
		_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
		require.NoError(t, err)

		// Build a head tar at sequence 2 that extracts junk.txt and then truncates mid-entry.
		var buffer bytes.Buffer
		encoder, err := zstd.NewWriter(&buffer)
		require.NoError(t, err)
		tarWriter := tar.NewWriter(encoder)
		headerBytes := []byte(`{"snapshot":"s","sequence":2,"full":true}`)
		require.NoError(t, tarWriter.WriteHeader(&tar.Header{Name: "snapshot.json", Mode: 0o644, Size: int64(len(headerBytes)), Typeflag: tar.TypeReg}))
		_, err = tarWriter.Write(headerBytes)
		require.NoError(t, err)
		require.NoError(t, tarWriter.WriteHeader(&tar.Header{Name: "junk.txt", Mode: 0o644, Size: 4, Typeflag: tar.TypeReg, Uid: os.Getuid(), Gid: os.Getgid()}))
		_, err = tarWriter.Write([]byte("junk"))
		require.NoError(t, err)
		// Declare a 100-byte entry and close zstd without writing its body.
		require.NoError(t, tarWriter.WriteHeader(&tar.Header{Name: "truncated.txt", Mode: 0o644, Size: 100, Typeflag: tar.TypeReg, Uid: os.Getuid(), Gid: os.Getgid()}))
		require.NoError(t, encoder.Close())
		objects.keyToBytes[headKey(testFilesystem)] = buffer.Bytes()

		nodeB := newTestNode(t, objects)
		copyB := nodeB.publish(t, kindLocal, false)
		require.Equal(t, readTree(t, copyA), readTree(t, copyB))
	})

	t.Run("failed head get falls back to chain", func(t *testing.T) {
		objects := newFakeObjects()
		nodeA := newTestNode(t, objects)
		nodeA.service.opts.HeadMaxBytes = 1024

		copyA := nodeA.publish(t, kindLocal, false)
		writeTestFile(t, filepath.Join(copyA, "a.txt"), "v1")
		_, err := nodeA.snapshot(t, uuid.MustNewV7().String())
		require.NoError(t, err)

		objects.getError[headKey(testFilesystem)] = errors.New("get head failed")
		nodeB := newTestNode(t, objects)
		copyB := nodeB.publish(t, kindLocal, false)
		require.Equal(t, readTree(t, copyA), readTree(t, copyB))
	})

	t.Run("failed head delete still snapshots and retries on next snapshot", func(t *testing.T) {
		objects := newFakeObjects()
		nodeA := newTestNode(t, objects)
		nodeA.service.opts.HeadMaxBytes = 1024

		copyA := nodeA.publish(t, kindLocal, false)
		writeTestFile(t, filepath.Join(copyA, "a.txt"), "v1")
		_, err := nodeA.snapshot(t, uuid.MustNewV7().String())
		require.NoError(t, err)

		objects.deleteError[headKey(testFilesystem)] = errors.New("delete head failed")
		writeTestFile(t, filepath.Join(copyA, "big.bin"), strings.Repeat("x", 2048))
		_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
		require.NoError(t, err)
		require.Contains(t, objects.keys(), headKey(testFilesystem))

		// Stale head is ignored on restore.
		nodeB := newTestNode(t, objects)
		copyB := nodeB.publish(t, kindLocal, false)
		require.Equal(t, readTree(t, copyA), readTree(t, copyB))

		// Once deletes work again, the next snapshot removes the stale head.
		delete(objects.deleteError, headKey(testFilesystem))
		writeTestFile(t, filepath.Join(copyA, "a.txt"), "v2-updated")
		_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
		require.NoError(t, err)
		require.NotContains(t, objects.keys(), headKey(testFilesystem))
	})

	t.Run("negative head-max-bytes is rejected", func(t *testing.T) {
		_, err := New(&Opts{Directory: t.TempDir(), NodeName: "node", HeadMaxBytes: -1})
		require.Error(t, err)
	})
}

func writePlainTarZst(t *testing.T, entries []struct {
	Header  *tar.Header
	Content string
}) []byte {
	t.Helper()
	buffer := &bytes.Buffer{}
	encoder, err := zstd.NewWriter(buffer)
	require.NoError(t, err)
	tarWriter := tar.NewWriter(encoder)
	for _, entry := range entries {
		header := *entry.Header
		if header.Typeflag == tar.TypeReg {
			header.Size = int64(len(entry.Content))
		}
		require.NoError(t, tarWriter.WriteHeader(&header))
		if len(entry.Content) > 0 {
			_, err := tarWriter.Write([]byte(entry.Content))
			require.NoError(t, err)
		}
	}
	require.NoError(t, tarWriter.Close())
	require.NoError(t, encoder.Close())
	return buffer.Bytes()
}

func TestCacheSyncOverlayAndGC(t *testing.T) {
	objects := newFakeObjects()
	const cacheKey = "caches/gomodcache.tar.zst"
	objects.keyToBytes[cacheKey] = writePlainTarZst(t, []struct {
		Header  *tar.Header
		Content string
	}{
		{Header: &tar.Header{Name: "./", Typeflag: tar.TypeDir, Mode: 0o755}},
		{Header: &tar.Header{Name: "./example.com/mod@v1/go.mod", Typeflag: tar.TypeReg, Mode: 0o644}, Content: "module example.com/mod\n"},
		{Header: &tar.Header{Name: "./example.com/latest", Typeflag: tar.TypeSymlink, Linkname: "mod@v1"}},
	})
	node := newTestNode(t, objects, "gomodcache="+cacheKey)

	// First sync unpacks; second sync with same ETag skips download.
	require.NoError(t, node.service.syncCaches(context.Background()))
	require.Equal(t, []string{cacheKey}, objects.takeGets())
	require.NoError(t, node.service.syncCaches(context.Background()))
	require.Empty(t, objects.takeGets())

	lowerV1 := node.service.currentCacheLower("gomodcache")
	require.Equal(t, map[string]testFile{
		"example.com":               {Mode: fs.ModeDir | 0o755},
		"example.com/latest":        {Mode: fs.ModeSymlink | 0o777, Content: "mod@v1"},
		"example.com/mod@v1":        {Mode: fs.ModeDir | 0o755},
		"example.com/mod@v1/go.mod": {Mode: 0o644, Content: "module example.com/mod\n"},
	}, readTree(t, lowerV1))

	// Pod A mounts v1 (idempotent on retry).
	targetA := filepath.Join(t.TempDir(), "pod-a")
	publishA := &csi.NodePublishVolumeRequest{
		TargetPath:    targetA,
		VolumeContext: map[string]string{kindAttribute: kindCache, cacheAttribute: "gomodcache"},
	}
	for range 2 {
		_, err := node.csi.NodePublishVolume(context.Background(), publishA)
		require.NoError(t, err)
	}
	overlayA := node.service.overlayPath(targetA)
	require.Equal(t, map[string]overlay{targetA: {
		Lower: lowerV1,
		Upper: filepath.Join(overlayA, "upper"),
		Work:  filepath.Join(overlayA, "work"),
	}}, node.mounter.targetToOverlay)

	// Update seed in S3: v1 stays on disk while Pod A mounts it; Pod B gets v2.
	objects.keyToBytes[cacheKey] = writePlainTarZst(t, []struct {
		Header  *tar.Header
		Content string
	}{
		{Header: &tar.Header{Name: "mod@v2/b.go", Typeflag: tar.TypeReg, Mode: 0o644}, Content: "v2"},
	})
	require.NoError(t, node.service.syncCaches(context.Background()))
	lowerV2 := node.service.currentCacheLower("gomodcache")
	require.NotEqual(t, lowerV1, lowerV2)
	require.DirExists(t, lowerV1)
	require.DirExists(t, lowerV2)

	targetB := filepath.Join(t.TempDir(), "pod-b")
	nodePublishVolumeRequest := &csi.NodePublishVolumeRequest{
		TargetPath:    targetB,
		VolumeContext: map[string]string{kindAttribute: kindCache, cacheAttribute: "gomodcache"},
	}
	_, err := node.csi.NodePublishVolume(context.Background(), nodePublishVolumeRequest)
	require.NoError(t, err)
	require.Equal(t, lowerV2, node.mounter.targetToOverlay[targetB].Lower)

	// Unpublishing Pod A removes its overlay dir and lets the next sync GC v1.
	nodeUnpublishVolumeRequest := &csi.NodeUnpublishVolumeRequest{TargetPath: targetA}
	_, err = node.csi.NodeUnpublishVolume(context.Background(), nodeUnpublishVolumeRequest)
	require.NoError(t, err)
	require.NoDirExists(t, targetA)
	require.NoDirExists(t, overlayA)
	require.NoError(t, node.service.syncCaches(context.Background()))
	require.NoDirExists(t, lowerV1)
	require.DirExists(t, lowerV2)
}

func TestCacheFallbacksAndErrors(t *testing.T) {
	t.Run("missing S3 object mounts empty overlay", func(t *testing.T) {
		node := newTestNode(t, newFakeObjects(), "gomodcache=caches/gomodcache.tar.zst")
		require.NoError(t, node.service.syncCaches(context.Background()))
		target := filepath.Join(t.TempDir(), "mount")
		nodePublishVolumeRequest := &csi.NodePublishVolumeRequest{
			TargetPath:    target,
			VolumeContext: map[string]string{kindAttribute: kindCache, cacheAttribute: "gomodcache"},
		}
		_, err := node.csi.NodePublishVolume(context.Background(), nodePublishVolumeRequest)
		require.NoError(t, err)
		require.Equal(t, node.service.emptyLowerPath(), node.mounter.targetToOverlay[target].Lower)
	})

	t.Run("sync failure and mountinfo error keep existing versions", func(t *testing.T) {
		objects := newFakeObjects()
		const cacheKey = "caches/gomodcache.tar.zst"
		objects.keyToBytes[cacheKey] = writePlainTarZst(t, []struct {
			Header  *tar.Header
			Content string
		}{{Header: &tar.Header{Name: "a.go", Typeflag: tar.TypeReg, Mode: 0o644}, Content: "v1"}})
		node := newTestNode(t, objects, "gomodcache="+cacheKey)
		require.NoError(t, node.service.syncCaches(context.Background()))
		lowerV1 := node.service.currentCacheLower("gomodcache")

		objects.headError[cacheKey] = errors.New("head failed")
		require.Error(t, node.service.syncCaches(context.Background()))
		delete(objects.headError, cacheKey)

		objects.keyToBytes[cacheKey] = []byte("corrupt")
		require.Error(t, node.service.syncCaches(context.Background()))
		require.Equal(t, lowerV1, node.service.currentCacheLower("gomodcache"))

		node.mounter.activeError = errors.New("mountinfo failed")
		objects.keyToBytes[cacheKey] = writePlainTarZst(t, []struct {
			Header  *tar.Header
			Content string
		}{{Header: &tar.Header{Name: "b.go", Typeflag: tar.TypeReg, Mode: 0o644}, Content: "v2"}})
		require.NoError(t, node.service.syncCaches(context.Background()))
		require.DirExists(t, lowerV1)
	})

	t.Run("mount failure cleans up overlay dir", func(t *testing.T) {
		node := newTestNode(t, newFakeObjects())
		node.mounter.overlayError = errors.New("overlay failed")
		target := filepath.Join(t.TempDir(), "mount")
		nodePublishVolumeRequest := &csi.NodePublishVolumeRequest{
			TargetPath:    target,
			VolumeContext: map[string]string{kindAttribute: kindCache, cacheAttribute: "gomodcache"},
		}
		_, err := node.csi.NodePublishVolume(context.Background(), nodePublishVolumeRequest)
		grpcrequire.Error(t, codes.Internal, err)
		require.NoDirExists(t, node.service.overlayPath(target))
	})

	t.Run("invalid requests and opts rejected", func(t *testing.T) {
		node := newTestNode(t, newFakeObjects())
		target := filepath.Join(t.TempDir(), "mount")
		for _, cacheName := range []string{"", "../escape", "bad,name"} {
			nodePublishVolumeRequest := &csi.NodePublishVolumeRequest{
				TargetPath:    target,
				VolumeContext: map[string]string{kindAttribute: kindCache, cacheAttribute: cacheName},
			}
			_, err := node.csi.NodePublishVolume(context.Background(), nodePublishVolumeRequest)
			grpcrequire.Error(t, codes.InvalidArgument, err)
		}
		for _, caches := range [][]string{{"missing-equals"}, {"../bad=key"}, {"gomodcache="}, {"a=1", "a=2"}} {
			_, err := New(&Opts{Directory: t.TempDir(), NodeName: "node", Caches: caches})
			require.Error(t, err)
		}
	})
}

func TestParseOverlayLowerDirs(t *testing.T) {
	mountInfo := strings.Join([]string{
		"36 35 98:0 / /var/lib/workspaces rw - xfs /dev/xvdb rw,prjquota",
		`90 36 0:55 / /var/lib/kubelet/pods/p1/mount rw - overlay overlay rw,lowerdir=/var/lib/workspaces/caches/gomodcache/versions/v1:/var/lib/workspaces/caches/extra\040dir,upperdir=/var/lib/workspaces/overlays/ov1/upper,workdir=/var/lib/workspaces/overlays/ov1/work`,
	}, "\n")
	lowers, err := parseOverlayLowerDirs(strings.NewReader(mountInfo))
	require.NoError(t, err)
	require.Equal(t, map[string]struct{}{
		"/var/lib/workspaces/caches/gomodcache/versions/v1": {},
		"/var/lib/workspaces/caches/extra dir":              {},
	}, lowers)
}
