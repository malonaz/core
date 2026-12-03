package node_service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"syscall"

	"google.golang.org/grpc/codes"

	nodeservicepb "github.com/malonaz/core/genproto/workspace/node_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// MeasureSharedFilesystem implements the interface. A directory vanishing mid-walk is measured as
// far as it got.
func (s *Service) MeasureSharedFilesystem(ctx context.Context, request *nodeservicepb.MeasureSharedFilesystemRequest) (_ *nodeservicepb.MeasureSharedFilesystemResponse, err error) {
	timer := newOperationTimer(operationMeasure, "filesystem", request.GetFilesystem())
	defer func() { s.endOperation(ctx, timer, err) }()
	filesystemRn, err := pb.ParseFilesystemRn(request.GetFilesystem())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing filesystem: %v", err).Err()
	}
	if err := s.checkSharedMount(); err != nil {
		return nil, err
	}
	usedBytes, err := diskUsage(ctx, s.sharedPath(filesystemRn.String()))
	if err != nil {
		return nil, status.FromError(err, "measuring %s", filesystemRn.String()).Err()
	}
	timer.with("used_bytes", usedBytes)
	return &nodeservicepb.MeasureSharedFilesystemResponse{UsedBytes: usedBytes}, nil
}

// inode identifies a file across hard links.
type inode struct {
	device, number uint64
}

// diskUsage returns the bytes allocated to a directory's files as du counts them: blocks, each
// hard-linked file once, symlinks not followed. Entries vanishing mid-walk, the directory
// included, are skipped.
func diskUsage(ctx context.Context, directory string) (int64, error) {
	var usedBytes int64
	inodeSet := map[inode]struct{}{}
	walk := func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return fmt.Errorf("no stat for %s", path)
		}
		if !info.IsDir() && stat.Nlink > 1 {
			key := inode{device: uint64(stat.Dev), number: stat.Ino}
			if _, ok := inodeSet[key]; ok {
				return nil
			}
			inodeSet[key] = struct{}{}
		}
		usedBytes += stat.Blocks * 512
		return nil
	}
	if err := filepath.WalkDir(directory, walk); err != nil {
		return 0, err
	}
	return usedBytes, nil
}

// checkSharedMount refuses SHARED work while --require-shared-mount is set and the network
// filesystem is not mounted at shared/, so its files never land on the node's own disk.
func (s *Service) checkSharedMount() error {
	if !s.opts.RequireSharedMount {
		return nil
	}
	sharedRoot := filepath.Join(s.directory, sharedDirectory)
	mounted, err := s.mounter.Mounted(sharedRoot)
	if err != nil {
		return status.Errorf(codes.Internal, "%v", err).Err()
	}
	if !mounted {
		return status.Errorf(codes.Unavailable, "no shared filesystem mounted at %s", sharedRoot).Err()
	}
	return nil
}
