package node_service

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/go/uuid"
)

func TestSnapshotChain(t *testing.T) {
	all := []snapshotObject{
		{key: "1.full", sequence: 1, full: true, size: 100},
		{key: "2.inc", sequence: 2, full: false, size: 10},
		{key: "3.inc", sequence: 3, full: false, size: 15},
		{key: "4.full", sequence: 4, full: true, size: 120},
		{key: "5.inc", sequence: 5, full: false, size: 20},
	}

	chain, err := snapshotChain(nil, 0)
	require.NoError(t, err)
	require.Nil(t, chain)

	chain, err = snapshotChain(all, 5)
	require.NoError(t, err)
	require.Equal(t, all[3:5], chain)

	// Older sequence selects the earlier full and its incrementals up to that sequence.
	chain, err = snapshotChain(all, 3)
	require.NoError(t, err)
	require.Equal(t, all[0:3], chain)

	chain, err = snapshotChain(all, 1)
	require.NoError(t, err)
	require.Equal(t, all[0:1], chain)

	_, err = snapshotChain(all, 0)
	require.ErrorContains(t, err, "no snapshot at or before sequence 0")

	onlyIncrementals := []snapshotObject{{key: "1.inc", sequence: 1, full: false}}
	_, err = snapshotChain(onlyIncrementals, 1)
	require.ErrorContains(t, err, "no full snapshot")
}

// barrierObjects wraps objects to verify that multiple Get calls execute concurrently and that
// downloads land under tmp/ before returning.
type barrierObjects struct {
	objects
	expected int
	mutex    sync.Mutex
	inFlight int
	maxSeen  int
	ready    chan struct{}
	once     sync.Once
}

func newBarrierObjects(base objects, expected int) *barrierObjects {
	return &barrierObjects{
		objects:  base,
		expected: expected,
		ready:    make(chan struct{}),
	}
}

func (b *barrierObjects) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	b.mutex.Lock()
	b.inFlight++
	if b.inFlight > b.maxSeen {
		b.maxSeen = b.inFlight
	}
	if b.inFlight >= b.expected {
		b.once.Do(func() { close(b.ready) })
	}
	b.mutex.Unlock()
	defer func() {
		b.mutex.Lock()
		b.inFlight--
		b.mutex.Unlock()
	}()

	select {
	case <-b.ready:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(5 * time.Second):
		return nil, errors.New("timed out waiting for parallel downloads")
	}
	return b.objects.Get(ctx, key)
}

func TestRestoreChainParallelDownloadsAndMutations(t *testing.T) {
	objects := newFakeObjects()
	nodeA := newTestNode(t, objects)

	copyA := nodeA.publish(t, kindLocal, false)
	// A large incompressible file keeps subsequent snapshots incremental under fullSnapshotRatio.
	big := make([]byte, 1<<16)
	_, err := rand.Read(big)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(copyA, "big.bin"), big, 0o644))
	// Snapshot 1 (full): initial files, directories, symlink, read-only dir and file.
	writeTestFile(t, filepath.Join(copyA, "rewritten.txt"), "v1")
	writeTestFile(t, filepath.Join(copyA, "deleted-later.txt"), "gone")
	writeTestFile(t, filepath.Join(copyA, "recreated.txt"), "old")
	writeTestFile(t, filepath.Join(copyA, "dir", "nested", "a.txt"), "a")
	writeTestFile(t, filepath.Join(copyA, "dir2", "keep.txt"), "keep")
	writeTestFile(t, filepath.Join(copyA, "dir-to-file", "child.txt"), "child")
	writeTestFile(t, filepath.Join(copyA, "file-to-dir"), "was-file")
	writeTestFile(t, filepath.Join(copyA, "file-to-link"), "was-file")
	require.NoError(t, os.Symlink("rewritten.txt", filepath.Join(copyA, "link-to-file")))
	require.NoError(t, os.MkdirAll(filepath.Join(copyA, "readonly"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(copyA, "readonly", "ro.txt"), []byte("secret"), 0o444))
	require.NoError(t, os.Chmod(filepath.Join(copyA, "readonly"), 0o555))
	t.Cleanup(func() {
		_ = os.Chmod(filepath.Join(copyA, "readonly"), 0o755)
	})
	_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)

	// Snapshot 2 (inc): rewrite, delete file, delete whole directory, replace types.
	writeTestFile(t, filepath.Join(copyA, "rewritten.txt"), "v2")
	require.NoError(t, os.Remove(filepath.Join(copyA, "deleted-later.txt")))
	require.NoError(t, os.Remove(filepath.Join(copyA, "recreated.txt")))
	require.NoError(t, os.RemoveAll(filepath.Join(copyA, "dir")))
	require.NoError(t, os.RemoveAll(filepath.Join(copyA, "dir-to-file")))
	writeTestFile(t, filepath.Join(copyA, "dir-to-file"), "now-file")
	require.NoError(t, os.Remove(filepath.Join(copyA, "file-to-dir")))
	writeTestFile(t, filepath.Join(copyA, "file-to-dir", "inside.txt"), "inside")
	require.NoError(t, os.Remove(filepath.Join(copyA, "file-to-link")))
	require.NoError(t, os.Symlink("dir2/keep.txt", filepath.Join(copyA, "file-to-link")))
	require.NoError(t, os.Remove(filepath.Join(copyA, "link-to-file")))
	writeTestFile(t, filepath.Join(copyA, "link-to-file"), "now-regular")
	_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)

	// Snapshot 3 (inc): rewrite again, recreate previously deleted file.
	writeTestFile(t, filepath.Join(copyA, "rewritten.txt"), "v3")
	writeTestFile(t, filepath.Join(copyA, "recreated.txt"), "new")
	_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)

	// Restore on nodeB through a barrier that requires all 3 objects to be fetched concurrently.
	barrier := newBarrierObjects(objects, 3)
	nodeB := newTestNode(t, objects)
	nodeB.service.objects = barrier
	copyB := nodeB.publish(t, kindLocal, false)
	require.Equal(t, 3, barrier.maxSeen)

	// Make readonly dirs writable again so t.TempDir cleanup succeeds on non-root environments.
	t.Cleanup(func() {
		_ = os.Chmod(filepath.Join(copyA, "readonly"), 0o755)
		_ = os.Chmod(filepath.Join(copyB, "readonly"), 0o755)
	})

	require.Equal(t, readTree(t, copyA), readTree(t, copyB))
	readonlyDirInfo, err := os.Lstat(filepath.Join(copyB, "readonly"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o555), readonlyDirInfo.Mode().Perm())
	readonlyFileInfo, err := os.Lstat(filepath.Join(copyB, "readonly", "ro.txt"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o444), readonlyFileInfo.Mode().Perm())

	// Temporary restore downloads under tmp/ are cleaned up.
	tmpEntries, err := os.ReadDir(filepath.Join(nodeB.service.directory, temporaryDirectory))
	require.NoError(t, err)
	require.Empty(t, tmpEntries)
}

func TestRestoreChainOlderSnapshot(t *testing.T) {
	objects := newFakeObjects()
	nodeA := newTestNode(t, objects)

	copyA := nodeA.publish(t, kindLocal, false)
	writeTestFile(t, filepath.Join(copyA, "a.txt"), "v1")
	_, err := nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)

	writeTestFile(t, filepath.Join(copyA, "a.txt"), "v2")
	writeTestFile(t, filepath.Join(copyA, "b.txt"), "b2")
	_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)
	treeAt2 := readTree(t, copyA)

	require.NoError(t, os.Remove(filepath.Join(copyA, "b.txt")))
	writeTestFile(t, filepath.Join(copyA, "c.txt"), "c3")
	_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)

	nodeB := newTestNode(t, objects)
	listed, _, err := nodeB.service.listSnapshotObjects(context.Background(), testFilesystem)
	require.NoError(t, err)
	chain, err := snapshotChain(listed, 2)
	require.NoError(t, err)

	restoreDir := t.TempDir()
	root, err := os.OpenRoot(restoreDir)
	require.NoError(t, err)
	defer root.Close()
	_, err = nodeB.service.restoreChain(context.Background(), nil, root, chain)
	require.NoError(t, err)
	require.Equal(t, treeAt2, readTree(t, restoreDir))
}

func TestRestoreChainSecurityAndFailures(t *testing.T) {
	t.Run("escapes and non-local paths rejected", func(t *testing.T) {
		outside := t.TempDir()
		cases := map[string]struct {
			snapshot      []byte
			expectedError string
		}{
			"parent path": {
				snapshot:      writeTestSnapshot(t, &snapshotHeader{Full: true}, []*tar.Header{{Name: "../escaped", Typeflag: tar.TypeReg, Mode: 0o644}}),
				expectedError: "path is not local",
			},
			"through symlink": {
				snapshot: writeTestSnapshot(t, &snapshotHeader{Full: true}, []*tar.Header{
					{Name: "link", Typeflag: tar.TypeSymlink, Linkname: outside, Uid: os.Getuid(), Gid: os.Getgid()},
					{Name: "link/escaped", Typeflag: tar.TypeReg, Mode: 0o644, Uid: os.Getuid(), Gid: os.Getgid()},
				}),
				expectedError: "path escapes from parent",
			},
			"deleted parent path": {
				snapshot:      writeTestSnapshot(t, &snapshotHeader{Full: true, Deleted: []string{"../escaped"}}, nil),
				expectedError: "is not local",
			},
			"hard link outside root": {
				snapshot: writeTestSnapshot(t, &snapshotHeader{Full: true}, []*tar.Header{
					{Name: "hard", Typeflag: tar.TypeLink, Linkname: "../escaped"},
				}),
				expectedError: "is not local",
			},
		}
		for name, testCase := range cases {
			t.Run(name, func(t *testing.T) {
				objects := newFakeObjects()
				key := objectKey(testFilesystem, 1, true)
				objects.keyToBytes[key] = testCase.snapshot
				node := newTestNode(t, objects)
				root, err := os.OpenRoot(t.TempDir())
				require.NoError(t, err)
				defer root.Close()
				_, err = node.service.restoreChain(context.Background(), nil, root, []snapshotObject{{key: key, sequence: 1, full: true}})
				require.ErrorContains(t, err, testCase.expectedError)
			})
		}
		require.Empty(t, readTree(t, outside))
	})

	t.Run("download failure cleans up tmp and leaves no copy", func(t *testing.T) {
		objects := newFakeObjects()
		nodeA := newTestNode(t, objects)
		copyA := nodeA.publish(t, kindLocal, false)
		writeTestFile(t, filepath.Join(copyA, "a.txt"), "v1")
		_, err := nodeA.snapshot(t, uuid.MustNewV7().String())
		require.NoError(t, err)
		writeTestFile(t, filepath.Join(copyA, "a.txt"), "v2")
		_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
		require.NoError(t, err)

		objects.getError[objectKey(testFilesystem, 2, false)] = errors.New("s3 get failed")
		nodeB := newTestNode(t, objects)
		publishRequest := &csi.NodePublishVolumeRequest{
			TargetPath:    filepath.Join(t.TempDir(), "mount"),
			VolumeContext: map[string]string{filesystemAttribute: testFilesystem, kindAttribute: kindLocal, "readOnly": "false"},
		}
		_, err = nodeB.csi.NodePublishVolume(context.Background(), publishRequest)
		require.Error(t, err)

		_, statErr := os.Lstat(nodeB.service.localPath(testFilesystem))
		require.ErrorIs(t, statErr, os.ErrNotExist)
		tmpEntries, err := os.ReadDir(filepath.Join(nodeB.service.directory, temporaryDirectory))
		require.NoError(t, err)
		require.Empty(t, tmpEntries)
	})

	t.Run("truncated tar entry is rejected", func(t *testing.T) {
		var buffer bytes.Buffer
		encoder, err := zstd.NewWriter(&buffer)
		require.NoError(t, err)
		tarWriter := tar.NewWriter(encoder)
		headerBytes := []byte(`{"snapshot":"s","sequence":1,"full":true}`)
		require.NoError(t, tarWriter.WriteHeader(&tar.Header{Name: "snapshot.json", Mode: 0o644, Size: int64(len(headerBytes)), Typeflag: tar.TypeReg}))
		_, err = tarWriter.Write(headerBytes)
		require.NoError(t, err)
		require.NoError(t, tarWriter.WriteHeader(&tar.Header{Name: "cut.txt", Mode: 0o644, Size: 100, Typeflag: tar.TypeReg, Uid: os.Getuid(), Gid: os.Getgid()}))
		require.NoError(t, encoder.Close())

		objects := newFakeObjects()
		key := objectKey(testFilesystem, 1, true)
		objects.keyToBytes[key] = buffer.Bytes()
		node := newTestNode(t, objects)
		root, err := os.OpenRoot(t.TempDir())
		require.NoError(t, err)
		defer root.Close()
		_, err = node.service.restoreChain(context.Background(), nil, root, []snapshotObject{{key: key, sequence: 1, full: true}})
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})

	t.Run("hard link and directory replaced by file without explicit delete", func(t *testing.T) {
		snap1 := writeTestSnapshotWithContents(t, &snapshotHeader{Full: true}, []testTarEntry{
			{header: &tar.Header{Name: "dir", Typeflag: tar.TypeDir, Mode: 0o755, Uid: os.Getuid(), Gid: os.Getgid()}},
			{header: &tar.Header{Name: "dir/child.txt", Typeflag: tar.TypeReg, Mode: 0o644, Uid: os.Getuid(), Gid: os.Getgid()}, content: "old"},
			{header: &tar.Header{Name: "target.txt", Typeflag: tar.TypeReg, Mode: 0o644, Uid: os.Getuid(), Gid: os.Getgid()}, content: "shared"},
			{header: &tar.Header{Name: "hard.txt", Typeflag: tar.TypeLink, Linkname: "target.txt"}},
		})
		// Replace dir with a regular file without listing dir/child.txt in Deleted.
		snap2 := writeTestSnapshotWithContents(t, &snapshotHeader{Full: false}, []testTarEntry{
			{header: &tar.Header{Name: "dir", Typeflag: tar.TypeReg, Mode: 0o644, Uid: os.Getuid(), Gid: os.Getgid()}, content: "now-file"},
		})
		objects := newFakeObjects()
		key1 := objectKey(testFilesystem, 1, true)
		key2 := objectKey(testFilesystem, 2, false)
		objects.keyToBytes[key1] = snap1
		objects.keyToBytes[key2] = snap2

		node := newTestNode(t, objects)
		restoreDir := t.TempDir()
		root, err := os.OpenRoot(restoreDir)
		require.NoError(t, err)
		defer root.Close()
		_, err = node.service.restoreChain(context.Background(), nil, root, []snapshotObject{
			{key: key1, sequence: 1, full: true, size: int64(len(snap1))},
			{key: key2, sequence: 2, full: false, size: int64(len(snap2))},
		})
		require.NoError(t, err)
		require.Equal(t, map[string]testFile{
			"dir":        {Mode: 0o644, Content: "now-file"},
			"target.txt": {Mode: 0o644, Content: "shared"},
			"hard.txt":   {Mode: 0o644, Content: "shared"},
		}, readTree(t, restoreDir))
	})
}

type testTarEntry struct {
	header  *tar.Header
	content string
}

func writeTestSnapshotWithContents(t *testing.T, header *snapshotHeader, entries []testTarEntry) []byte {
	t.Helper()
	var buffer bytes.Buffer
	encoder, err := zstd.NewWriter(&buffer)
	require.NoError(t, err)
	tarWriter := tar.NewWriter(encoder)
	headerBytes := writeTestSnapshotHeaderBytes(t, header)
	require.NoError(t, tarWriter.WriteHeader(&tar.Header{Name: "snapshot.json", Mode: 0o644, Size: int64(len(headerBytes)), Typeflag: tar.TypeReg}))
	_, err = tarWriter.Write(headerBytes)
	require.NoError(t, err)
	for _, entry := range entries {
		tarHeader := *entry.header
		if tarHeader.Typeflag == tar.TypeReg || tarHeader.Typeflag == tar.TypeRegA {
			tarHeader.Size = int64(len(entry.content))
		}
		require.NoError(t, tarWriter.WriteHeader(&tarHeader))
		if len(entry.content) > 0 {
			_, err = tarWriter.Write([]byte(entry.content))
			require.NoError(t, err)
		}
	}
	require.NoError(t, tarWriter.Close())
	require.NoError(t, encoder.Close())
	return buffer.Bytes()
}

func writeTestSnapshotHeaderBytes(t *testing.T, header *snapshotHeader) []byte {
	t.Helper()
	// Reuse writeTestSnapshot with no entries to avoid duplicating JSON marshaling.
	snapshotBytes := writeTestSnapshot(t, header, nil)
	decoder, err := zstd.NewReader(bytes.NewReader(snapshotBytes))
	require.NoError(t, err)
	defer decoder.Close()
	tarReader := tar.NewReader(decoder)
	_, err = tarReader.Next()
	require.NoError(t, err)
	headerBytes, err := io.ReadAll(tarReader)
	require.NoError(t, err)
	return headerBytes
}
