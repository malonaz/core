package node_service

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	nodeservicepb "github.com/malonaz/core/genproto/workspace/node_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/uuid"
)

func TestFindPruneKeepIndex(t *testing.T) {
	day := func(n int) time.Time {
		return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(n) * 24 * time.Hour)
	}
	obj := func(seq int64, full bool, d int) snapshotObject {
		return snapshotObject{
			key:          objectKey(testFilesystem, seq, full),
			sequence:     seq,
			full:         full,
			lastModified: day(d),
		}
	}

	tests := []struct {
		name        string
		objects     []snapshotObject
		pruneBefore time.Time
		want        int
	}{
		{
			name:        "empty",
			objects:     nil,
			pruneBefore: day(20),
			want:        0,
		},
		{
			name:        "single chain older than cutoff is kept",
			objects:     []snapshotObject{obj(1, true, 1), obj(2, false, 2)},
			pruneBefore: day(20),
			want:        0,
		},
		{
			name:        "two chains both older than cutoff prunes older chain",
			objects:     []snapshotObject{obj(1, true, 1), obj(2, false, 2), obj(3, true, 5), obj(4, false, 6)},
			pruneBefore: day(20),
			want:        2,
		},
		{
			name:        "older chain completely before cutoff and newer chain after cutoff",
			objects:     []snapshotObject{obj(1, true, 1), obj(2, false, 2), obj(3, true, 40), obj(4, false, 41)},
			pruneBefore: day(20),
			want:        2,
		},
		{
			name:        "older chain with incremental inside window is kept intact",
			objects:     []snapshotObject{obj(1, true, 15), obj(2, false, 25), obj(3, true, 40)},
			pruneBefore: day(20),
			want:        0,
		},
		{
			name: "three chains prunes only oldest when middle spans cutoff",
			objects: []snapshotObject{
				obj(1, true, 1), obj(2, false, 2),
				obj(3, true, 15), obj(4, false, 25),
				obj(5, true, 40), obj(6, false, 41),
			},
			pruneBefore: day(20),
			want:        2,
		},
		{
			name:        "object at exact cutoff is kept with its chain",
			objects:     []snapshotObject{obj(1, true, 1), obj(2, false, 20), obj(3, true, 40)},
			pruneBefore: day(20),
			want:        0,
		},
		{
			name:        "newer full at exact cutoff prunes older chain",
			objects:     []snapshotObject{obj(1, true, 1), obj(2, false, 2), obj(3, true, 20)},
			pruneBefore: day(20),
			want:        2,
		},
		{
			name:        "all chains inside window prunes nothing",
			objects:     []snapshotObject{obj(1, true, 25), obj(2, false, 26), obj(3, true, 40)},
			pruneBefore: day(20),
			want:        0,
		},
		{
			name:        "orphaned incremental before cutoff is pruned",
			objects:     []snapshotObject{obj(1, false, 1), obj(2, true, 2)},
			pruneBefore: day(20),
			want:        1,
		},
		{
			name:        "orphaned incremental inside window prunes nothing",
			objects:     []snapshotObject{obj(1, false, 25), obj(2, true, 40)},
			pruneBefore: day(20),
			want:        0,
		},
		{
			name:        "no full snapshots at all prunes nothing",
			objects:     []snapshotObject{obj(1, false, 1), obj(2, false, 2)},
			pruneBefore: day(20),
			want:        0,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, findPruneKeepIndex(test.objects, test.pruneBefore))
		})
	}
}

func TestPruneSnapshots(t *testing.T) {
	ctx := context.Background()
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	currentTime := baseTime
	objects := newFakeObjects()
	objects.now = func() time.Time { return currentTime }

	nodeA := newTestNodeWithOpts(t, objects, &Opts{HeadMaxBytes: 1 << 20})
	target := nodeA.publish(t, "local", false)

	// Chain 1: seq 1 (full, day 1), seq 2 (incremental, day 2).
	currentTime = baseTime.Add(24 * time.Hour)
	writeTestFile(t, filepath.Join(target, "a.txt"), "v1")
	_, err := nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)

	currentTime = baseTime.Add(2 * 24 * time.Hour)
	writeTestFile(t, filepath.Join(target, "b.txt"), "v1")
	_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)

	// Chain 2: seq 3 is full (seq 2 exceeded fullBytes/fullSnapshotRatio), seq 4 is incremental.
	currentTime = baseTime.Add(40 * 24 * time.Hour)
	writeTestFile(t, filepath.Join(target, "a.txt"), "v2")
	keptFullSnapshot, err := nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)

	currentTime = baseTime.Add(41 * 24 * time.Hour)
	writeTestFile(t, filepath.Join(target, "c.txt"), "v1")
	_, err = nodeA.snapshot(t, uuid.MustNewV7().String())
	require.NoError(t, err)

	seq1Key := objectKey(testFilesystem, 1, true)
	seq2Key := objectKey(testFilesystem, 2, false)
	seq3Key := objectKey(testFilesystem, 3, true)
	seq4Key := objectKey(testFilesystem, 4, false)
	require.ElementsMatch(t, []string{seq1Key, seq2Key, seq3Key, seq4Key, headKey(testFilesystem)}, objects.keys())

	objects.mutex.Lock()
	wantDeletedBytes := int64(len(objects.keyToBytes[seq1Key]) + len(objects.keyToBytes[seq2Key]))
	objects.mutex.Unlock()

	objects.takeGets()
	pruneRequest := &nodeservicepb.PruneSnapshotsRequest{
		Filesystem:  testFilesystem,
		PruneBefore: timestamppb.New(baseTime.Add(20 * 24 * time.Hour)),
	}
	pruneResponse, err := nodeA.service.PruneSnapshots(ctx, pruneRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &nodeservicepb.PruneSnapshotsResponse{
		DeletedObjects: 2,
		DeletedBytes:   wantDeletedBytes,
		KeptSnapshot:   keptFullSnapshot.GetName(),
	}, pruneResponse)
	require.ElementsMatch(t, []string{seq3Key, seq4Key, headKey(testFilesystem)}, objects.keys())
	require.Equal(t, []string{seq3Key}, objects.takeGets())

	// Second prune is a no-op and reads no objects from S3.
	pruneResponse2, err := nodeA.service.PruneSnapshots(ctx, pruneRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &nodeservicepb.PruneSnapshotsResponse{}, pruneResponse2)
	require.Empty(t, objects.takeGets())

	// A fresh node still restores the latest state cleanly from the remaining chain (even without head).
	objects.mutex.Lock()
	delete(objects.keyToBytes, headKey(testFilesystem))
	objects.mutex.Unlock()
	nodeB := newTestNode(t, objects)
	restoredTarget := nodeB.publish(t, "local", false)
	require.Equal(t, readTree(t, target), readTree(t, restoredTarget))
}

func TestPruneSnapshotsErrors(t *testing.T) {
	ctx := context.Background()
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	objects := newFakeObjects()
	node := newTestNode(t, objects)

	// Invalid request arguments.
	_, err := node.service.PruneSnapshots(ctx, &nodeservicepb.PruneSnapshotsRequest{
		Filesystem:  "not-a-filesystem",
		PruneBefore: timestamppb.New(baseTime),
	})
	grpcrequire.Error(t, codes.InvalidArgument, err)

	_, err = node.service.PruneSnapshots(ctx, &nodeservicepb.PruneSnapshotsRequest{
		Filesystem: testFilesystem,
	})
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// Populate two chains both older than cutoff.
	seq1Key := objectKey(testFilesystem, 1, true)
	seq2Key := objectKey(testFilesystem, 2, true)
	objects.mutex.Lock()
	objects.keyToBytes[seq1Key] = writeTestSnapshot(t, &snapshotHeader{Snapshot: testFilesystem + "/snapshots/s1", Sequence: 1, Full: true}, nil)
	objects.keyToLastModified[seq1Key] = baseTime
	objects.keyToBytes[seq2Key] = writeTestSnapshot(t, &snapshotHeader{Snapshot: testFilesystem + "/snapshots/s2", Sequence: 2, Full: true}, nil)
	objects.keyToLastModified[seq2Key] = baseTime.Add(time.Hour)
	objects.mutex.Unlock()

	pruneRequest := &nodeservicepb.PruneSnapshotsRequest{
		Filesystem:  testFilesystem,
		PruneBefore: timestamppb.New(baseTime.Add(24 * time.Hour)),
	}

	// List error -> Unavailable, nothing deleted.
	objects.listError = errors.New("s3 list boom")
	_, err = node.service.PruneSnapshots(ctx, pruneRequest)
	grpcrequire.Error(t, codes.Unavailable, err)
	objects.listError = nil

	// Get error reading kept full header -> Unavailable, nothing deleted.
	objects.getError[seq2Key] = errors.New("s3 get boom")
	_, err = node.service.PruneSnapshots(ctx, pruneRequest)
	grpcrequire.Error(t, codes.Unavailable, err)
	require.ElementsMatch(t, []string{seq1Key, seq2Key}, objects.keys())
	delete(objects.getError, seq2Key)

	// Delete error -> Unavailable.
	objects.deleteError[seq1Key] = errors.New("s3 delete boom")
	_, err = node.service.PruneSnapshots(ctx, pruneRequest)
	grpcrequire.Error(t, codes.Unavailable, err)
	require.ElementsMatch(t, []string{seq1Key, seq2Key}, objects.keys())
	delete(objects.deleteError, seq1Key)

	// Once S3 recovers, pruning succeeds.
	response, err := node.service.PruneSnapshots(ctx, pruneRequest)
	require.NoError(t, err)
	require.Equal(t, int64(1), response.GetDeletedObjects())
	require.Equal(t, "s", response.GetKeptSnapshot())
	require.ElementsMatch(t, []string{seq2Key}, objects.keys())
}
