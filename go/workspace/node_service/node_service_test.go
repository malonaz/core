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
	keyToETag   map[string]string
	gets        []string
	headError   map[string]error
	putError    map[string]error
	getError    map[string]error
	deleteError map[string]error
}

func newFakeObjects() *fakeObjects {
	return &fakeObjects{
		keyToBytes:  map[string][]byte{},
		keyToETag:   map[string]string{},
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
	etag := f.keyToETag[key]
	if etag == "" {
		sum := sha256.Sum256(value)
		etag = `"` + hex.EncodeToString(sum[:16]) + `"`
	}
	return objectInfo{ETag: etag, Size: int64(len(value))}, nil
}

func (f *fakeObjects) List(ctx context.Context, prefix string) ([]object, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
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
	mutex               sync.Mutex
	targetToBind        map[string]bind
	targetToOverlay     map[string]overlay
	overlayError        error
	activeOverlaysError error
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

func (f *fakeMounter) ActiveOverlays() (overlayMounts, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.activeOverlaysError != nil {
		return overlayMounts{}, f.activeOverlaysError
	}
	active := overlayMounts{
		lowerDirSet: map[string]struct{}{},
		upperDirSet: map[string]struct{}{},
	}
	for _, mounted := range f.targetToOverlay {
		active.lowerDirSet[filepath.Clean(mounted.Lower)] = struct{}{}
		active.upperDirSet[filepath.Clean(mounted.Upper)] = struct{}{}
	}
	return active, nil
}

// fakeQuotas records projects and limits instead of setting them.
type fakeQuotas struct {
	mutex          sync.Mutex
	pathToProject  map[string]uint32
	projectToLimit map[uint32]int64
	projectToUsage map[uint32]quotaUsage
	// usageError fails every Usage when set; projectError fails every Project when set.
	usageError   error
	projectError error
}

func (f *fakeQuotas) Project(path string) (uint32, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.projectError != nil {
		return 0, f.projectError
	}
	return f.pathToProject[path], nil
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

// testNode is one node's agent over its own disk.
type testNode struct {
	service *Service
	mounter *fakeMounter
	quotas  *fakeQuotas
	csi     *nodeServer
}

func newTestNode(t *testing.T, objects *fakeObjects) *testNode {
	t.Helper()
	return newTestNodeWithOpts(t, objects, &Opts{Directory: t.TempDir(), NodeName: "node"})
}

func newTestNodeWithOpts(t *testing.T, objects *fakeObjects, opts *Opts) *testNode {
	t.Helper()
	service, err := New(opts)
	require.NoError(t, err)
	mounter := &fakeMounter{targetToBind: map[string]bind{}, targetToOverlay: map[string]overlay{}}
	quotas := &fakeQuotas{pathToProject: map[string]uint32{}, projectToLimit: map[uint32]int64{}, projectToUsage: map[uint32]quotaUsage{}}
	service.objects, service.mounter, service.quotas = objects, mounter, quotas
	require.NoError(t, service.createLayout())
	return &testNode{service: service, mounter: mounter, quotas: quotas, csi: &nodeServer{service: service}}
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
		// A linked worktree's index lives elsewhere: it ignores nothing.
		"worktree/.git":       "gitdir: /elsewhere",
		"worktree/.gitignore": "*.log\n",
		"worktree/z.log":      "",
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
		"worktree/z.log",
	}
	require.Equal(t, expected, filePaths(files))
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
		writeTestFile(t, filepath.Join(copyA, "a.txt"), "v2")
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
		writeTestFile(t, filepath.Join(copyA, "a.txt"), "v2")
		_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
		require.NoError(t, err)
		require.NotContains(t, objects.keys(), headKey(testFilesystem))
	})

	t.Run("negative head-max-bytes is rejected", func(t *testing.T) {
		_, err := New(&Opts{Directory: t.TempDir(), NodeName: "node", HeadMaxBytes: -1})
		require.Error(t, err)
	})
}

type tarEntrySpec struct {
	Header  *tar.Header
	Content string
}

// writePlainTarZst creates a standard zstd-compressed tar archive like CI uploads for cache seeds.
func writePlainTarZst(t *testing.T, entries []tarEntrySpec) []byte {
	t.Helper()
	buffer := &bytes.Buffer{}
	encoder, err := zstd.NewWriter(buffer)
	require.NoError(t, err)
	tarWriter := tar.NewWriter(encoder)
	for _, entry := range entries {
		header := *entry.Header
		if header.Typeflag == tar.TypeReg || header.Typeflag == tar.TypeRegA {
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

func TestCacheSyncAndOverlayMount(t *testing.T) {
	objects := newFakeObjects()
	const cacheKey = "caches/gomodcache.tar.zst"
	objects.keyToBytes[cacheKey] = writePlainTarZst(t, []tarEntrySpec{
		{Header: &tar.Header{Name: "./", Typeflag: tar.TypeDir, Mode: 0o755}},
		// Go module directories and files are read-only (0555 / 0444).
		{Header: &tar.Header{Name: "./example.com/mod@v1.0.0", Typeflag: tar.TypeDir, Mode: 0o555}},
		{Header: &tar.Header{Name: "./example.com/mod@v1.0.0/go.mod", Typeflag: tar.TypeReg, Mode: 0o444}, Content: "module example.com/mod\n"},
		{Header: &tar.Header{Name: "./example.com/mod@v1.0.0/hardlink.mod", Typeflag: tar.TypeLink, Linkname: "./example.com/mod@v1.0.0/go.mod"}},
		{Header: &tar.Header{Name: "./example.com/latest", Typeflag: tar.TypeSymlink, Linkname: "mod@v1.0.0"}},
	})

	node := newTestNodeWithOpts(t, objects, &Opts{
		Directory: t.TempDir(),
		NodeName:  "node",
		Caches:    []string{"gomodcache=" + cacheKey},
	})
	t.Cleanup(func() { _ = makeWritableAndRemoveAll(node.service.directory) })

	require.NoError(t, node.service.syncCaches(context.Background()))
	require.Equal(t, []string{cacheKey}, objects.takeGets())

	lowerDir := node.service.currentCacheLower("gomodcache")
	require.NotEmpty(t, lowerDir)
	expectedTree := map[string]testFile{
		"example.com":                         {Mode: fs.ModeDir | 0o755},
		"example.com/latest":                  {Mode: fs.ModeSymlink | 0o777, Content: "mod@v1.0.0"},
		"example.com/mod@v1.0.0":              {Mode: fs.ModeDir | 0o555},
		"example.com/mod@v1.0.0/go.mod":       {Mode: 0o444, Content: "module example.com/mod\n"},
		"example.com/mod@v1.0.0/hardlink.mod": {Mode: 0o444, Content: "module example.com/mod\n"},
	}
	require.Equal(t, expectedTree, readTree(t, lowerDir))

	// A second sync with the same ETag does not re-download.
	require.NoError(t, node.service.syncCaches(context.Background()))
	require.Empty(t, objects.takeGets())

	// Publish a cache overlay with a per-pod upperdir quota.
	target := filepath.Join(t.TempDir(), "mount")
	publishRequest := &csi.NodePublishVolumeRequest{
		TargetPath: target,
		VolumeContext: map[string]string{
			kindAttribute:       kindCache,
			cacheAttribute:      "gomodcache",
			quotaBytesAttribute: "4294967296",
		},
	}
	// Publishing twice mounts once.
	for range 2 {
		_, err := node.csi.NodePublishVolume(context.Background(), publishRequest)
		require.NoError(t, err)
	}
	overlayDir := node.service.overlayPath(target)
	expectedOverlay := overlay{
		Lower:    lowerDir,
		Upper:    filepath.Join(overlayDir, "upper"),
		Work:     filepath.Join(overlayDir, "work"),
		ReadOnly: false,
	}
	require.Equal(t, map[string]overlay{target: expectedOverlay}, node.mounter.targetToOverlay)
	require.DirExists(t, expectedOverlay.Upper)
	require.DirExists(t, expectedOverlay.Work)
	project := node.quotas.pathToProject[overlayDir]
	require.NotZero(t, project)
	require.Equal(t, int64(4294967296), node.quotas.projectToLimit[project])

	// Simulate a pod writing a read-only Go module directory into its upperdir.
	roDir := filepath.Join(expectedOverlay.Upper, "newmod@v0.1.0")
	writeTestFile(t, filepath.Join(roDir, "file.go"), "package newmod\n")
	require.NoError(t, os.Chmod(roDir, 0o555))

	// Unpublishing unmounts, removes target and upper/work dirs, and lifts the XFS project limit.
	unpublishRequest := &csi.NodeUnpublishVolumeRequest{TargetPath: target}
	for range 2 {
		_, err := node.csi.NodeUnpublishVolume(context.Background(), unpublishRequest)
		require.NoError(t, err)
	}
	require.Empty(t, node.mounter.targetToOverlay)
	require.NoDirExists(t, target)
	require.NoDirExists(t, overlayDir)
	require.NotContains(t, node.quotas.projectToLimit, project)
}

func TestCacheSyncUpdateAndGC(t *testing.T) {
	objects := newFakeObjects()
	const cacheKey = "caches/gomodcache.tar.zst"
	objects.keyToBytes[cacheKey] = writePlainTarZst(t, []tarEntrySpec{
		{Header: &tar.Header{Name: "mod@v1/a.go", Typeflag: tar.TypeReg, Mode: 0o444}, Content: "v1"},
	})
	node := newTestNodeWithOpts(t, objects, &Opts{
		Directory: t.TempDir(),
		NodeName:  "node",
		Caches:    []string{"gomodcache=" + cacheKey},
	})
	t.Cleanup(func() { _ = makeWritableAndRemoveAll(node.service.directory) })

	require.NoError(t, node.service.syncCaches(context.Background()))
	lowerV1 := node.service.currentCacheLower("gomodcache")
	require.DirExists(t, lowerV1)

	// Pod A mounts v1.
	targetA := filepath.Join(t.TempDir(), "pod-a")
	_, err := node.csi.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		TargetPath:    targetA,
		VolumeContext: map[string]string{kindAttribute: kindCache, cacheAttribute: "gomodcache"},
	})
	require.NoError(t, err)
	require.Equal(t, lowerV1, node.mounter.targetToOverlay[targetA].Lower)

	// Publish v2 to S3 and sync: v1 stays on disk because Pod A mounts it.
	objects.keyToBytes[cacheKey] = writePlainTarZst(t, []tarEntrySpec{
		{Header: &tar.Header{Name: "mod@v2/b.go", Typeflag: tar.TypeReg, Mode: 0o444}, Content: "v2"},
	})
	require.NoError(t, node.service.syncCaches(context.Background()))
	lowerV2 := node.service.currentCacheLower("gomodcache")
	require.NotEqual(t, lowerV1, lowerV2)
	require.DirExists(t, lowerV1)
	require.DirExists(t, lowerV2)

	// Pod B mounts v2 while Pod A keeps v1.
	targetB := filepath.Join(t.TempDir(), "pod-b")
	_, err = node.csi.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
		TargetPath:    targetB,
		VolumeContext: map[string]string{kindAttribute: kindCache, cacheAttribute: "gomodcache"},
	})
	require.NoError(t, err)
	require.Equal(t, lowerV2, node.mounter.targetToOverlay[targetB].Lower)

	// Once Pod A unmounts, the next sync GCs v1 and keeps v2.
	_, err = node.csi.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{TargetPath: targetA})
	require.NoError(t, err)
	require.NoError(t, node.service.syncCaches(context.Background()))
	require.NoDirExists(t, lowerV1)
	require.DirExists(t, lowerV2)
}

func TestCacheFallbacksAndErrors(t *testing.T) {
	t.Run("missing S3 object mounts empty overlay", func(t *testing.T) {
		objects := newFakeObjects()
		node := newTestNodeWithOpts(t, objects, &Opts{
			Directory: t.TempDir(),
			NodeName:  "node",
			Caches:    []string{"gomodcache=caches/gomodcache.tar.zst"},
		})
		require.NoError(t, node.service.syncCaches(context.Background()))

		target := filepath.Join(t.TempDir(), "mount")
		_, err := node.csi.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
			TargetPath:    target,
			VolumeContext: map[string]string{kindAttribute: kindCache, cacheAttribute: "gomodcache"},
		})
		require.NoError(t, err)
		require.Equal(t, node.service.emptyLowerPath(), node.mounter.targetToOverlay[target].Lower)
	})

	t.Run("sync error and corrupt archive preserve previous version", func(t *testing.T) {
		objects := newFakeObjects()
		const cacheKey = "caches/gomodcache.tar.zst"
		objects.keyToBytes[cacheKey] = writePlainTarZst(t, []tarEntrySpec{
			{Header: &tar.Header{Name: "a.go", Typeflag: tar.TypeReg, Mode: 0o644}, Content: "v1"},
		})
		node := newTestNodeWithOpts(t, objects, &Opts{
			Directory: t.TempDir(),
			NodeName:  "node",
			Caches:    []string{"gomodcache=" + cacheKey},
		})
		require.NoError(t, node.service.syncCaches(context.Background()))
		lowerV1 := node.service.currentCacheLower("gomodcache")

		objects.headError[cacheKey] = errors.New("s3 head unavailable")
		require.Error(t, node.service.syncCaches(context.Background()))
		require.Equal(t, lowerV1, node.service.currentCacheLower("gomodcache"))
		delete(objects.headError, cacheKey)

		objects.keyToBytes[cacheKey] = []byte("not zstd")
		require.Error(t, node.service.syncCaches(context.Background()))
		require.Equal(t, lowerV1, node.service.currentCacheLower("gomodcache"))
	})

	t.Run("ActiveOverlays error skips GC safely", func(t *testing.T) {
		objects := newFakeObjects()
		const cacheKey = "caches/gomodcache.tar.zst"
		objects.keyToBytes[cacheKey] = writePlainTarZst(t, []tarEntrySpec{
			{Header: &tar.Header{Name: "a.go", Typeflag: tar.TypeReg, Mode: 0o644}, Content: "v1"},
		})
		node := newTestNodeWithOpts(t, objects, &Opts{
			Directory: t.TempDir(),
			NodeName:  "node",
			Caches:    []string{"gomodcache=" + cacheKey},
		})
		require.NoError(t, node.service.syncCaches(context.Background()))
		lowerV1 := node.service.currentCacheLower("gomodcache")

		node.mounter.activeOverlaysError = errors.New("mountinfo unreadable")
		objects.keyToBytes[cacheKey] = writePlainTarZst(t, []tarEntrySpec{
			{Header: &tar.Header{Name: "b.go", Typeflag: tar.TypeReg, Mode: 0o644}, Content: "v2"},
		})
		require.NoError(t, node.service.syncCaches(context.Background()))
		// Old version is spared when mountinfo cannot be read.
		require.DirExists(t, lowerV1)
	})

	t.Run("mount failure cleans up overlay dir and project limit", func(t *testing.T) {
		node := newTestNode(t, newFakeObjects())
		node.mounter.overlayError = errors.New("overlay failed")
		target := filepath.Join(t.TempDir(), "mount")
		_, err := node.csi.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
			TargetPath: target,
			VolumeContext: map[string]string{
				kindAttribute:       kindCache,
				cacheAttribute:      "gomodcache",
				quotaBytesAttribute: "1048576",
			},
		})
		grpcrequire.Error(t, codes.Internal, err)
		require.NoDirExists(t, node.service.overlayPath(target))
		require.Empty(t, node.quotas.projectToLimit)
	})

	t.Run("project read failure during unpublish still removes overlay", func(t *testing.T) {
		node := newTestNode(t, newFakeObjects())
		target := filepath.Join(t.TempDir(), "mount")
		_, err := node.csi.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
			TargetPath:    target,
			VolumeContext: map[string]string{kindAttribute: kindCache, cacheAttribute: "gomodcache"},
		})
		require.NoError(t, err)

		node.quotas.projectError = errors.New("ioctl failed")
		_, err = node.csi.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{TargetPath: target})
		require.NoError(t, err)
		require.NoDirExists(t, node.service.overlayPath(target))
	})

	t.Run("invalid cache requests are rejected", func(t *testing.T) {
		node := newTestNode(t, newFakeObjects())
		target := filepath.Join(t.TempDir(), "mount")
		for _, volumeContext := range []map[string]string{
			{kindAttribute: kindCache, cacheAttribute: ""},
			{kindAttribute: kindCache, cacheAttribute: "../escape"},
			{kindAttribute: kindCache, cacheAttribute: "bad,name"},
			{kindAttribute: kindCache, cacheAttribute: "gomodcache", quotaBytesAttribute: "-1"},
		} {
			_, err := node.csi.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
				TargetPath:    target,
				VolumeContext: volumeContext,
			})
			grpcrequire.Error(t, codes.InvalidArgument, err)
		}
	})

	t.Run("path traversal in cache tarball is rejected", func(t *testing.T) {
		outside := t.TempDir()
		for name, entries := range map[string][]tarEntrySpec{
			"parent path": {{Header: &tar.Header{Name: "../escaped", Typeflag: tar.TypeReg, Mode: 0o644}, Content: "x"}},
			"through symlink": {
				{Header: &tar.Header{Name: "link", Typeflag: tar.TypeSymlink, Linkname: outside}},
				{Header: &tar.Header{Name: "link/escaped", Typeflag: tar.TypeReg, Mode: 0o644}, Content: "x"},
			},
			"hardlink escape": {{Header: &tar.Header{Name: "escape", Typeflag: tar.TypeLink, Linkname: "../outside"}}},
		} {
			t.Run(name, func(t *testing.T) {
				objects := newFakeObjects()
				const cacheKey = "caches/bad.tar.zst"
				objects.keyToBytes[cacheKey] = writePlainTarZst(t, entries)
				node := newTestNodeWithOpts(t, objects, &Opts{
					Directory: t.TempDir(),
					NodeName:  "node",
					Caches:    []string{"bad=" + cacheKey},
				})
				require.Error(t, node.service.syncCaches(context.Background()))
				require.Empty(t, node.service.currentCacheLower("bad"))
				require.NoFileExists(t, filepath.Join(outside, "escaped"))
			})
		}
	})
}

func TestGCOrphanedOverlays(t *testing.T) {
	node := newTestNode(t, newFakeObjects())

	activeTarget := filepath.Join(t.TempDir(), "active")
	orphanTarget := filepath.Join(t.TempDir(), "orphan")
	for _, target := range []string{activeTarget, orphanTarget} {
		_, err := node.csi.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{
			TargetPath: target,
			VolumeContext: map[string]string{
				kindAttribute:       kindCache,
				cacheAttribute:      "gomodcache",
				quotaBytesAttribute: "1048576",
			},
		})
		require.NoError(t, err)
	}

	// Simulate orphanTarget being unmounted while workspace-node was down.
	require.NoError(t, node.mounter.Unmount(orphanTarget))
	activeOverlay := node.service.overlayPath(activeTarget)
	orphanOverlay := node.service.overlayPath(orphanTarget)
	activeProject := node.quotas.pathToProject[activeOverlay]
	orphanProject := node.quotas.pathToProject[orphanOverlay]

	node.service.gcOrphanedOverlays(context.Background())

	require.DirExists(t, activeOverlay)
	require.NoDirExists(t, orphanOverlay)
	require.Contains(t, node.quotas.projectToLimit, activeProject)
	require.NotContains(t, node.quotas.projectToLimit, orphanProject)
}

func TestParseOverlayMountInfo(t *testing.T) {
	mountInfo := strings.Join([]string{
		"36 35 98:0 / /var/lib/workspaces rw,relatime - xfs /dev/xvdb rw,prjquota",
		`90 36 0:55 / /var/lib/kubelet/pods/p1/mount rw,nosuid,nodev - overlay overlay rw,lowerdir=/var/lib/workspaces/caches/gomodcache/versions/v1:/var/lib/workspaces/caches/extra\040dir,upperdir=/var/lib/workspaces/overlays/ov1/upper,workdir=/var/lib/workspaces/overlays/ov1/work`,
		"91 36 0:56 / /var/lib/kubelet/pods/p2/mount rw - overlay overlay rw,lowerdir=/var/lib/workspaces/caches/_empty,upperdir=/var/lib/workspaces/overlays/ov2/upper,workdir=/var/lib/workspaces/overlays/ov2/work",
	}, "\n")
	active, err := parseOverlayMountInfo(strings.NewReader(mountInfo))
	require.NoError(t, err)
	expected := overlayMounts{
		lowerDirSet: map[string]struct{}{
			"/var/lib/workspaces/caches/gomodcache/versions/v1": {},
			"/var/lib/workspaces/caches/extra dir":              {},
			"/var/lib/workspaces/caches/_empty":                 {},
		},
		upperDirSet: map[string]struct{}{
			"/var/lib/workspaces/overlays/ov1/upper": {},
			"/var/lib/workspaces/overlays/ov2/upper": {},
		},
	}
	require.Equal(t, expected, active)
}

func TestCacheOptsValidation(t *testing.T) {
	for _, opts := range []*Opts{
		{Directory: t.TempDir(), NodeName: "node", CacheSyncInterval: -time.Second},
		{Directory: t.TempDir(), NodeName: "node", Caches: []string{"missing-equals"}},
		{Directory: t.TempDir(), NodeName: "node", Caches: []string{"../bad=key"}},
		{Directory: t.TempDir(), NodeName: "node", Caches: []string{"gomodcache="}},
		{Directory: t.TempDir(), NodeName: "node", Caches: []string{"gomodcache=a", "gomodcache=b"}},
	} {
		_, err := New(opts)
		require.Error(t, err)
	}
}
