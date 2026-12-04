package node_service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	nodeservicepb "github.com/malonaz/core/genproto/workspace/node_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

// SnapshotFilesystem implements the interface: it uploads what changed in the node's copy since
// its last snapshot, or nothing when nothing did, and returns the snapshot with its paths.
func (s *Service) SnapshotFilesystem(ctx context.Context, request *nodeservicepb.SnapshotFilesystemRequest) (_ *pb.Snapshot, err error) {
	timer := newOperationTimer(operationSnapshot, "snapshot", request.GetSnapshot().GetName())
	defer func() { s.endOperation(ctx, timer, err) }()
	snapshotRn, err := pb.ParseSnapshotRn(request.GetSnapshot().GetName())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing snapshot name: %v", err).Err()
	}
	filesystem := snapshotRn.FilesystemRn().String()
	unlock := s.lockFilesystem(filesystem)
	defer unlock()
	timer.phase("lock")

	state, err := s.readState(filesystem)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err).Err()
	}
	if state == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "no copy of %s on node %s", filesystem, s.opts.NodeName).Err()
	}
	timer.phase("read_state")
	for _, recorded := range state.GetRequests() {
		if recorded.GetRequestId() == request.GetRequestId() {
			snapshotCounter.WithLabelValues("retry").Inc()
			timer.with("type", "retry")
			return recorded.GetSnapshot(), nil
		}
	}

	root, err := os.OpenRoot(s.localPath(filesystem))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "opening copy: %v", err).Err()
	}
	defer root.Close()
	files, err := walkCopy(root)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err).Err()
	}
	timer.phase("walk")
	copyFilesHistogram.WithLabelValues(operationSnapshot).Observe(float64(len(files)))
	changes := diffCopy(state.GetFiles(), files)
	timer.phase("diff")
	snapshot := proto.CloneOf(request.GetSnapshot())
	snapshot.Added, snapshot.Changed, snapshot.Deleted = filePaths(changes.added), filePaths(changes.changed), changes.deleted
	snapshotPathsCounter.WithLabelValues("added").Add(float64(len(changes.added)))
	snapshotPathsCounter.WithLabelValues("changed").Add(float64(len(changes.changed)))
	snapshotPathsCounter.WithLabelValues("deleted").Add(float64(len(changes.deleted)))
	timer.with("files", len(files), "added", len(changes.added), "changed", len(changes.changed), "deleted", len(changes.deleted))
	if state.GetProject() != 0 {
		// Reporting only: a failed read leaves used_bytes 0 rather than failing the snapshot.
		if usage, err := s.quotas.Usage(state.GetProject()); err != nil {
			s.log.WarnContext(ctx, "reading copy's usage", "filesystem", filesystem, "error", err)
		} else {
			snapshot.UsedBytes = usage.Bytes
			timer.with("used_bytes", usage.Bytes)
		}
	}

	// A full snapshot keeps restores to about one: the first, and once increments pile up.
	full := state.Sequence == 0 ||
		state.Incrementals >= fullSnapshotTurns ||
		state.IncrementalBytes*fullSnapshotRatio > state.FullBytes
	// An unchanged copy stores nothing: the turn still gets its empty snapshot.
	snapshotType := "empty"
	if !changes.empty() || state.Sequence == 0 {
		snapshotType = "incremental"
		snapshotFiles := files
		if full {
			snapshotType = "full"
		} else {
			snapshotFiles = slices.Concat(changes.added, changes.changed)
			sortFiles(snapshotFiles)
		}
		sequence := state.Sequence + 1
		header := &snapshotHeader{Snapshot: snapshot.GetName(), Sequence: sequence, Full: full, Deleted: changes.deleted}
		size, err := s.uploadSnapshot(ctx, timer, root, filesystem, snapshot.GetName(), sequence, full, header, snapshotFiles, files, state)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "uploading snapshot: %v", err).Err()
		}
		snapshot.SizeBytes = size
		state.Sequence = sequence
		if full {
			state.FullBytes, state.Incrementals, state.IncrementalBytes = size, 0, 0
		} else {
			state.Incrementals++
			state.IncrementalBytes += size
		}
	}
	state.Files = files
	copyRequest := &nodeservicepb.CopyRequest{RequestId: request.GetRequestId(), Snapshot: snapshot}
	state.Requests = append(state.Requests, copyRequest)
	if excess := len(state.Requests) - maxRecordedRequests; excess > 0 {
		state.Requests = state.Requests[excess:]
	}
	if err := s.writeState(filesystem, state); err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err).Err()
	}
	timer.phase("write_state")
	snapshotCounter.WithLabelValues(snapshotType).Inc()
	timer.with("type", snapshotType, "sequence", state.GetSequence())
	return snapshot, nil
}

// archiveSnapshot writes files of a copy into a temporary zstd tar file rewound to its start,
// returning the open file, its raw tar size and its compressed size.
func (s *Service) archiveSnapshot(root *os.Root, header *snapshotHeader, files []*nodeservicepb.CopyFile) (*os.File, int64, int64, error) {
	file, err := os.CreateTemp(filepath.Join(s.directory, temporaryDirectory), "snapshot-*")
	if err != nil {
		return nil, 0, 0, fmt.Errorf("creating temporary file: %w", err)
	}
	rawSize, err := writeSnapshot(root, file, header, files)
	if err != nil {
		file.Close()
		os.Remove(file.Name())
		return nil, 0, 0, err
	}
	size, err := file.Seek(0, io.SeekCurrent)
	if err != nil {
		file.Close()
		os.Remove(file.Name())
		return nil, 0, 0, fmt.Errorf("sizing snapshot: %w", err)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		file.Close()
		os.Remove(file.Name())
		return nil, 0, 0, fmt.Errorf("rewinding snapshot: %w", err)
	}
	return file, rawSize, size, nil
}

// uploadSnapshot uploads the chain snapshot and then updates or deletes head.tar.zst.
func (s *Service) uploadSnapshot(
	ctx context.Context,
	timer *operationTimer,
	root *os.Root,
	filesystem, snapshotName string,
	sequence int64,
	full bool,
	header *snapshotHeader,
	snapshotFiles, allFiles []*nodeservicepb.CopyFile,
	state *nodeservicepb.Copy,
) (int64, error) {
	file, rawSize, size, err := s.archiveSnapshot(root, header, snapshotFiles)
	if err != nil {
		return 0, err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	snapshotType := "incremental"
	if full {
		snapshotType = "full"
	}
	snapshotBytesCounter.WithLabelValues(snapshotType, "raw").Add(float64(rawSize))
	timer.phase("archive")
	if err := s.objects.Put(ctx, objectKey(filesystem, sequence, full), file); err != nil {
		return 0, err
	}
	timer.phase("upload")
	snapshotBytesCounter.WithLabelValues(snapshotType, "stored").Add(float64(size))
	timer.with("archived_files", len(snapshotFiles), "raw_bytes", rawSize, "stored_bytes", size)

	var fullFile *os.File
	if full {
		fullFile = file
	}
	s.updateHead(ctx, timer, root, filesystem, snapshotName, sequence, allFiles, fullFile, size, state)
	return size, nil
}

// updateHead keeps head.tar.zst at sequence for filesystems within --head-max-bytes, and deletes
// it once they grow past the limit. Failures are logged and ignored: the chain holds the snapshot,
// and restores ignore a missing or stale head.
func (s *Service) updateHead(
	ctx context.Context,
	timer *operationTimer,
	root *os.Root,
	filesystem, snapshotName string,
	sequence int64,
	files []*nodeservicepb.CopyFile,
	fullFile *os.File,
	fullSize int64,
	state *nodeservicepb.Copy,
) {
	if s.opts.HeadMaxBytes == 0 || copyBytes(files) > s.opts.HeadMaxBytes {
		if !state.GetHasHead() {
			return
		}
		err := s.objects.Delete(ctx, []string{headKey(filesystem)})
		timer.phase("delete_head")
		if err != nil {
			s.log.WarnContext(ctx, "deleting head snapshot", "filesystem", filesystem, "error", err)
			return
		}
		state.HasHead = false
		return
	}
	file, size := fullFile, fullSize
	if file != nil {
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			s.log.WarnContext(ctx, "rewinding full snapshot for head", "filesystem", filesystem, "sequence", sequence, "error", err)
			return
		}
	} else {
		headHeader := &snapshotHeader{Snapshot: snapshotName, Sequence: sequence, Full: true}
		var rawSize int64
		var err error
		file, rawSize, size, err = s.archiveSnapshot(root, headHeader, files)
		timer.phase("head_archive")
		if err != nil {
			s.log.WarnContext(ctx, "archiving head snapshot", "filesystem", filesystem, "sequence", sequence, "error", err)
			return
		}
		defer os.Remove(file.Name())
		defer file.Close()
		snapshotBytesCounter.WithLabelValues("head", "raw").Add(float64(rawSize))
	}
	err := s.objects.Put(ctx, headKey(filesystem), file)
	timer.phase("head_upload")
	if err != nil {
		s.log.WarnContext(ctx, "uploading head snapshot", "filesystem", filesystem, "sequence", sequence, "error", err)
		return
	}
	snapshotBytesCounter.WithLabelValues("head", "stored").Add(float64(size))
	timer.with("head_bytes", size)
	state.HasHead = true
}

// PurgeFilesystem implements the interface: it deletes the filesystem's snapshots and this node's
// copy. Copies on other nodes are found stale and replaced when next mounted.
func (s *Service) PurgeFilesystem(ctx context.Context, request *nodeservicepb.PurgeFilesystemRequest) (_ *emptypb.Empty, err error) {
	timer := newOperationTimer(operationPurge, "filesystem", request.GetFilesystem())
	defer func() { s.endOperation(ctx, timer, err) }()
	filesystemRn, err := pb.ParseFilesystemRn(request.GetFilesystem())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing filesystem: %v", err).Err()
	}
	filesystem := filesystemRn.String()
	unlock := s.lockFilesystem(filesystem)
	defer unlock()
	timer.phase("lock")

	listed, err := s.objects.List(ctx, objectPrefix(filesystem))
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "%v", err).Err()
	}
	timer.phase("list")
	keys := make([]string, 0, len(listed))
	for _, listedObject := range listed {
		keys = append(keys, listedObject.Key)
	}
	if err := s.objects.Delete(ctx, keys); err != nil {
		return nil, status.Errorf(codes.Unavailable, "%v", err).Err()
	}
	timer.phase("delete_objects")
	if err := s.removeCopy(ctx, filesystem); err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err).Err()
	}
	timer.phase("remove_copy")
	timer.with("objects", len(keys))
	return &emptypb.Empty{}, nil
}

// PruneSnapshots implements the interface: it deletes superseded snapshot chains whose objects
// were all last modified before prune_before, keeping the latest full snapshot and its
// incrementals plus any chain with an object at or after prune_before.
func (s *Service) PruneSnapshots(ctx context.Context, request *nodeservicepb.PruneSnapshotsRequest) (_ *nodeservicepb.PruneSnapshotsResponse, err error) {
	timer := newOperationTimer(operationPrune, "filesystem", request.GetFilesystem())
	defer func() { s.endOperation(ctx, timer, err) }()
	filesystemRn, err := pb.ParseFilesystemRn(request.GetFilesystem())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing filesystem: %v", err).Err()
	}
	if request.GetPruneBefore() == nil {
		return nil, status.Errorf(codes.InvalidArgument, "prune_before is required").Err()
	}
	filesystem := filesystemRn.String()
	pruneBefore := request.GetPruneBefore().AsTime()
	unlock := s.lockFilesystem(filesystem)
	defer unlock()
	timer.phase("lock")

	snapshotObjects, _, err := s.listSnapshotObjects(ctx, filesystem)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "%v", err).Err()
	}
	timer.phase("list")

	keepIndex := findPruneKeepIndex(snapshotObjects, pruneBefore)
	if keepIndex == 0 {
		timer.with("deleted_objects", 0)
		return &nodeservicepb.PruneSnapshotsResponse{}, nil
	}

	keepFull := snapshotObjects[keepIndex]
	header, err := s.readSnapshotHeaderFromObject(ctx, keepFull.key)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "reading kept snapshot header %s: %v", keepFull.key, err).Err()
	}
	timer.phase("read_header")

	keys := make([]string, 0, keepIndex)
	var deletedBytes int64
	for _, snapshotObject := range snapshotObjects[:keepIndex] {
		keys = append(keys, snapshotObject.key)
		deletedBytes += snapshotObject.size
	}
	if err := s.objects.Delete(ctx, keys); err != nil {
		return nil, status.Errorf(codes.Unavailable, "%v", err).Err()
	}
	timer.phase("delete_objects")
	prunedSnapshotsCounter.Add(float64(len(keys)))
	prunedBytesCounter.Add(float64(deletedBytes))
	timer.with("deleted_objects", len(keys), "deleted_bytes", deletedBytes, "kept_snapshot", header.Snapshot)
	return &nodeservicepb.PruneSnapshotsResponse{
		DeletedObjects: int64(len(keys)),
		DeletedBytes:   deletedBytes,
		KeptSnapshot:   header.Snapshot,
	}, nil
}

// readSnapshotHeaderFromObject downloads key's header from object storage.
func (s *Service) readSnapshotHeaderFromObject(ctx context.Context, key string) (*snapshotHeader, error) {
	reader, err := s.objects.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	return readSnapshotObjectHeader(reader)
}

// findPruneKeepIndex returns the index of the oldest full snapshot to keep when pruning superseded
// chains older than pruneBefore. Every object before the returned index is older than pruneBefore
// and superseded by the full snapshot at that index. Returns 0 when nothing should be pruned.
func findPruneKeepIndex(snapshotObjects []snapshotObject, pruneBefore time.Time) int {
	latestFull := -1
	for i := len(snapshotObjects) - 1; i >= 0; i-- {
		if snapshotObjects[i].full {
			latestFull = i
			break
		}
	}
	if latestFull <= 0 {
		return 0
	}

	windowStart := len(snapshotObjects)
	for i, snapshotObject := range snapshotObjects {
		if !snapshotObject.lastModified.Before(pruneBefore) {
			windowStart = i
			break
		}
	}
	if windowStart >= latestFull {
		return latestFull
	}

	for i := windowStart; i >= 0; i-- {
		if snapshotObjects[i].full {
			return i
		}
	}
	return 0
}

// prepareLocal brings the node's copy of a LOCAL filesystem to its latest snapshot, stamps its
// last_use_time, limits its project to quotaBytes and returns its path: a copy already there is
// used as is, any other is replaced by a restore. Caller must hold lockFilesystem(filesystem).
func (s *Service) prepareLocal(ctx context.Context, timer *operationTimer, filesystem string, quotaBytes int64) (_ string, err error) {
	defer func() {
		if err != nil {
			err = s.publishError(codes.Unavailable, fmt.Sprintf("preparing %s", filesystem), err)
		}
		s.endOperation(ctx, timer, err)
	}()
	path := s.localPath(filesystem)

	snapshotObjects, head, err := s.listSnapshotObjects(ctx, filesystem)
	if err != nil {
		return "", err
	}
	timer.phase("list")
	var latest int64
	if len(snapshotObjects) > 0 {
		latest = snapshotObjects[len(snapshotObjects)-1].sequence
	}
	state, err := s.readState(filesystem)
	if err != nil {
		return "", err
	}
	timer.phase("read_state")
	timer.with("sequence", latest)
	if state != nil && state.Sequence == latest {
		// A copy made before quotas joins a project of its own.
		if state.Project == 0 {
			if state.Project, err = s.allocateProject(); err != nil {
				return "", err
			}
			if err := s.setProjectTree(path, state.Project); err != nil {
				return "", err
			}
			timer.phase("set_project")
		}
		state.LastUseTime = timestamppb.New(s.now())
		if err := s.writeState(filesystem, state); err != nil {
			return "", err
		}
		if err := s.quotas.SetLimit(state.Project, quotaBytes); err != nil {
			return "", err
		}
		prepareCounter.WithLabelValues("kept").Inc()
		timer.with("outcome", "kept", "project", state.Project)
		return path, nil
	}

	// Refuse a restore when the disk is already past the hard watermark.
	if s.opts.DiskHardWatermark > 0 && s.disk != nil {
		if usage, statErr := s.disk.Stats(); statErr != nil {
			s.log.WarnContext(ctx, "reading disk usage before restore", "filesystem", filesystem, "error", statErr)
		} else if usage.usedPercent() >= float64(s.opts.DiskHardWatermark) {
			return "", status.Errorf(
				codes.ResourceExhausted,
				"node %s workspace disk is %.1f%% full (hard watermark %d%%): no room to restore %s",
				s.opts.NodeName, usage.usedPercent(), s.opts.DiskHardWatermark, filesystem,
			).Err()
		}
	}

	// Restore from head if it matches latest, otherwise from the last full snapshot and the increments after it.
	if err := s.removeCopy(ctx, filesystem); err != nil {
		return "", err
	}
	timer.phase("remove_copy")
	start := len(snapshotObjects)
	for i := len(snapshotObjects) - 1; i >= 0; i-- {
		if snapshotObjects[i].full {
			start = i
			break
		}
	}
	if start == len(snapshotObjects) && len(snapshotObjects) > 0 {
		return "", fmt.Errorf("no full snapshot of %s", filesystem)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", fmt.Errorf("creating copy's parent: %w", err)
	}
	// Restored aside and moved in whole: a failed restore leaves no copy to be taken for the latest.
	temporaryPath := filepath.Join(s.directory, temporaryDirectory, uuid.MustNewV7().String())
	defer os.RemoveAll(temporaryPath)
	state = &nodeservicepb.Copy{Sequence: latest, HasHead: head != nil, LastUseTime: timestamppb.New(s.now())}
	// The project is set before the restore, inherited by every file it writes.
	if state.Project, err = s.allocateProject(); err != nil {
		return "", err
	}
	// Keep the chain's sizes even when restoring from head, so the next snapshot knows when to compact.
	for _, snapshotObject := range snapshotObjects[start:] {
		if snapshotObject.full {
			state.FullBytes = snapshotObject.size
			continue
		}
		state.Incrementals++
		state.IncrementalBytes += snapshotObject.size
	}
	root, err := s.resetRestoreDir(temporaryPath, state.Project)
	if err != nil {
		return "", err
	}
	defer func() {
		if root != nil {
			root.Close()
		}
	}()

	var restoreBytes int64
	var restoredObjects int
	restoredFromHead := false
	if len(snapshotObjects) > 0 && head != nil {
		matched, err := s.extractHeadObject(ctx, filesystem, root, head.Key, latest)
		if err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			if errors.Is(err, syscall.ENOSPC) {
				return "", err
			}
			s.log.WarnContext(ctx, "restoring from head failed, falling back to chain", "filesystem", filesystem, "sequence", latest, "error", err)
			root.Close()
			root = nil
			if root, err = s.resetRestoreDir(temporaryPath, state.Project); err != nil {
				return "", err
			}
		} else if matched {
			restoredFromHead = true
			restoreBytes = head.Size
			restoredObjects = 1
		}
	}
	if !restoredFromHead {
		for _, snapshotObject := range snapshotObjects[start:] {
			if err := s.extractObject(ctx, root, snapshotObject.key); err != nil {
				return "", err
			}
			restoreBytes += snapshotObject.size
		}
		restoredObjects = len(snapshotObjects) - start
	}
	restoreBytesCounter.Add(float64(restoreBytes))
	timer.phase("download_extract")
	if len(snapshotObjects) > 0 {
		source := "chain"
		if restoredFromHead {
			source = "head"
		}
		timer.with("source", source)
	}
	timer.with("objects", restoredObjects, "restore_bytes", restoreBytes)
	if state.Files, err = walkCopy(root); err != nil {
		return "", err
	}
	timer.phase("walk")
	copyFilesHistogram.WithLabelValues(operationPrepare).Observe(float64(len(state.Files)))
	timer.with("files", len(state.Files))
	if err := os.Rename(temporaryPath, path); err != nil {
		return "", fmt.Errorf("moving copy in: %w", err)
	}
	if err := s.writeState(filesystem, state); err != nil {
		return "", err
	}
	timer.phase("write_state")
	// Limited only once restored: a snapshot over a lowered quota still restores whole.
	if err := s.quotas.SetLimit(state.Project, quotaBytes); err != nil {
		return "", err
	}
	prepareCounter.WithLabelValues("restored").Inc()
	timer.with("outcome", "restored", "project", state.Project)
	return path, nil
}

func (s *Service) resetRestoreDir(temporaryPath string, project uint32) (*os.Root, error) {
	if err := os.RemoveAll(temporaryPath); err != nil {
		return nil, fmt.Errorf("clearing copy: %w", err)
	}
	if err := os.Mkdir(temporaryPath, 0o755); err != nil {
		return nil, fmt.Errorf("creating copy: %w", err)
	}
	if err := s.quotas.SetProject(temporaryPath, project); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(temporaryPath)
	if err != nil {
		return nil, fmt.Errorf("opening copy: %w", err)
	}
	return root, nil
}

func (s *Service) extractHeadObject(ctx context.Context, filesystem string, root *os.Root, key string, sequence int64) (bool, error) {
	reader, err := s.objects.Get(ctx, key)
	if err != nil {
		return false, err
	}
	defer reader.Close()
	headSequence, matched, err := extractHead(root, reader, sequence)
	if err != nil {
		return false, fmt.Errorf("restoring %s: %w", key, err)
	}
	if !matched {
		s.log.WarnContext(ctx, "head snapshot stale, falling back to chain", "filesystem", filesystem, "head_sequence", headSequence, "latest", sequence)
	}
	return matched, nil
}

func (s *Service) extractObject(ctx context.Context, root *os.Root, key string) error {
	reader, err := s.objects.Get(ctx, key)
	if err != nil {
		return err
	}
	defer reader.Close()
	if err := extractSnapshot(root, reader); err != nil {
		return fmt.Errorf("restoring %s: %w", key, err)
	}
	return nil
}
