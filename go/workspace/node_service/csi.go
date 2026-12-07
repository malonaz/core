package node_service

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	// driverName is the CSI driver workspace pods' volumes name.
	driverName = "workspaces.onikisu"
	// The volume attributes a workspace pod's CSI volume carries.
	filesystemAttribute = "filesystem"
	cacheAttribute      = "cache"
	seedAttribute       = "seed"
	kindAttribute       = "kind"
	// quotaBytesAttribute limits a LOCAL copy; missing or 0 for none.
	quotaBytesAttribute = "quotaBytes"
	kindLocal           = "local"
	kindShared          = "shared"
	kindCache           = "cache"
)

// identityServer tells kubelet the plugin's name and that it is ready.
type identityServer struct {
	csi.UnimplementedIdentityServer
}

// GetPluginInfo implements csi.IdentityServer.
func (identityServer) GetPluginInfo(context.Context, *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	return &csi.GetPluginInfoResponse{Name: driverName, VendorVersion: "v1"}, nil
}

// GetPluginCapabilities implements csi.IdentityServer: a node plugin only, with no controller.
func (identityServer) GetPluginCapabilities(context.Context, *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	return &csi.GetPluginCapabilitiesResponse{}, nil
}

// Probe implements csi.IdentityServer.
func (identityServer) Probe(context.Context, *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	return &csi.ProbeResponse{Ready: wrapperspb.Bool(true)}, nil
}

// nodeServer mounts filesystems and cache overlays into workspace pods.
type nodeServer struct {
	csi.UnimplementedNodeServer
	service *Service
}

// NodeGetInfo implements csi.NodeServer.
func (n *nodeServer) NodeGetInfo(context.Context, *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	return &csi.NodeGetInfoResponse{NodeId: n.service.opts.NodeName}, nil
}

// NodeGetCapabilities implements csi.NodeServer: no staging, stats or expansion.
func (n *nodeServer) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{}, nil
}

// NodePublishVolume implements csi.NodeServer: it binds a LOCAL or SHARED filesystem at the pod's
// target, or mounts a per-pod overlayfs backed by a node-local cache seed.
func (n *nodeServer) NodePublishVolume(ctx context.Context, request *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	targetPath := request.GetTargetPath()
	if targetPath == "" {
		return nil, status.Errorf(codes.InvalidArgument, "missing target path").Err()
	}

	switch kind := request.GetVolumeContext()[kindAttribute]; kind {
	case kindCache:
		cacheName := request.GetVolumeContext()[cacheAttribute]
		if !validCacheName(cacheName) {
			return nil, status.Errorf(codes.InvalidArgument, "invalid cache attribute %q", cacheName).Err()
		}
		mounted, err := n.service.mounter.Mounted(targetPath)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "%v", err).Err()
		}
		if mounted {
			return &csi.NodePublishVolumeResponse{}, nil
		}
		if err := n.service.publishCache(ctx, cacheName, targetPath, request.GetReadonly()); err != nil {
			return nil, err
		}
		return &csi.NodePublishVolumeResponse{}, nil
	case kindLocal:
		filesystemRn, err := pb.ParseFilesystemRn(request.GetVolumeContext()[filesystemAttribute])
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "parsing filesystem attribute: %v", err).Err()
		}
		var quotaBytes int64
		if value := request.GetVolumeContext()[quotaBytesAttribute]; value != "" {
			if quotaBytes, err = strconv.ParseInt(value, 10, 64); err != nil || quotaBytes < 0 {
				return nil, status.Errorf(codes.InvalidArgument, "invalid quota bytes %q", value).Err()
			}
		}
		seed := request.GetVolumeContext()[seedAttribute]
		if seed != "" && !validCacheName(seed) {
			return nil, status.Errorf(codes.InvalidArgument, "invalid seed attribute %q", seed).Err()
		}
		if err := n.service.publishLocal(ctx, filesystemRn.String(), targetPath, quotaBytes, seed, request.GetReadonly()); err != nil {
			return nil, err
		}
		return &csi.NodePublishVolumeResponse{}, nil
	case kindShared:
		filesystemRn, err := pb.ParseFilesystemRn(request.GetVolumeContext()[filesystemAttribute])
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "parsing filesystem attribute: %v", err).Err()
		}
		filesystem := filesystemRn.String()
		mounted, err := n.service.mounter.Mounted(targetPath)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "%v", err).Err()
		}
		if mounted {
			return &csi.NodePublishVolumeResponse{}, nil
		}
		if err := n.service.checkSharedMount(); err != nil {
			return nil, err
		}
		sourcePath := n.service.sharedPath(filesystem)
		if err := os.MkdirAll(sourcePath, 0o755); err != nil {
			return nil, n.service.publishError(codes.Internal, fmt.Sprintf("creating %s", filesystem), err)
		}
		if err := os.MkdirAll(targetPath, 0o750); err != nil {
			return nil, n.service.publishError(codes.Internal, "creating target", err)
		}
		if err := n.service.mounter.Bind(sourcePath, targetPath, request.GetReadonly()); err != nil {
			return nil, n.service.publishError(codes.Internal, fmt.Sprintf("mounting %s", filesystem), err)
		}
		n.service.log.InfoContext(ctx, "mounted filesystem", "filesystem", filesystem, "target", targetPath, "read_only", request.GetReadonly())
		return &csi.NodePublishVolumeResponse{}, nil
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unknown kind %q", kind).Err()
	}
}

// publishLocal serializes preparing and binding a LOCAL copy under its filesystem lock so the
// evictor cannot remove the copy between prepareLocal and mounter.Bind.
func (s *Service) publishLocal(ctx context.Context, filesystem, targetPath string, quotaBytes int64, seed string, readOnly bool) error {
	mounted, err := s.mounter.Mounted(targetPath)
	if err != nil {
		return status.Errorf(codes.Internal, "%v", err).Err()
	}
	if mounted {
		return nil
	}
	timer := newOperationTimer(operationPrepare, "filesystem", filesystem)
	unlock := s.lockFilesystem(filesystem)
	defer unlock()
	timer.phase("lock")

	mounted, err = s.mounter.Mounted(targetPath)
	if err != nil {
		return status.Errorf(codes.Internal, "%v", err).Err()
	}
	if mounted {
		return nil
	}
	sourcePath, err := s.prepareLocal(ctx, timer, filesystem, quotaBytes, seed)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(targetPath, 0o750); err != nil {
		return s.publishError(codes.Internal, "creating target", err)
	}
	if err := s.mounter.Bind(sourcePath, targetPath, readOnly); err != nil {
		return s.publishError(codes.Internal, fmt.Sprintf("mounting %s", filesystem), err)
	}
	s.log.InfoContext(ctx, "mounted filesystem", "filesystem", filesystem, "target", targetPath, "read_only", readOnly)
	return nil
}

// publishError translates ENOSPC into ResourceExhausted with a clear message and preserves an
// existing ResourceExhausted error.
func (s *Service) publishError(code codes.Code, subject string, err error) error {
	if status.HasCode(err, codes.ResourceExhausted) {
		return err
	}
	if errors.Is(err, syscall.ENOSPC) {
		return status.Errorf(codes.ResourceExhausted, "no disk space on node %s while %s: %v", s.opts.NodeName, subject, err).Err()
	}
	return status.Errorf(code, "%s: %v", subject, err).Err()
}

// NodeUnpublishVolume implements csi.NodeServer: it unmounts the target, records last use on a
// LOCAL copy, and removes any per-pod cache overlay directory. A LOCAL copy stays on the node for
// the next mount.
func (n *nodeServer) NodeUnpublishVolume(ctx context.Context, request *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	targetPath := request.GetTargetPath()
	if targetPath == "" {
		return nil, status.Errorf(codes.InvalidArgument, "missing target path").Err()
	}
	filesystem := n.service.localFilesystemAtTarget(ctx, targetPath)
	mounted, err := n.service.mounter.Mounted(targetPath)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err).Err()
	}
	if mounted {
		if err := n.service.mounter.Unmount(targetPath); err != nil {
			return nil, status.Errorf(codes.Internal, "unmounting: %v", err).Err()
		}
	}
	if err := os.Remove(targetPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, status.Errorf(codes.Internal, "removing target: %v", err).Err()
	}
	if err := os.RemoveAll(n.service.overlayPath(targetPath)); err != nil {
		return nil, status.Errorf(codes.Internal, "removing overlay: %v", err).Err()
	}
	if filesystem != "" {
		n.service.recordLocalUnpublish(ctx, filesystem)
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

// localFilesystemAtTarget returns the LOCAL filesystem bind-mounted at targetPath, or "" if none
// or unreadable.
func (s *Service) localFilesystemAtTarget(ctx context.Context, targetPath string) string {
	localRoot := filepath.Join(s.directory, localDirectory)
	targetToSource, err := s.mounter.ActiveBinds(localRoot)
	if err != nil {
		s.log.WarnContext(ctx, "reading active mounts during unpublish", "target", targetPath, "error", err)
		return ""
	}
	source, ok := targetToSource[filepath.Clean(targetPath)]
	if !ok {
		return ""
	}
	relativePath, err := filepath.Rel(localRoot, source)
	if err != nil {
		return ""
	}
	filesystemRn, err := pb.ParseFilesystemRn(relativePath)
	if err != nil {
		return ""
	}
	return filesystemRn.String()
}

// recordLocalUnpublish stamps last_use_time on a copy after unmount. Failures are logged and
// ignored so unpublish never blocks pod termination on a full disk.
func (s *Service) recordLocalUnpublish(ctx context.Context, filesystem string) {
	unlock := s.lockFilesystem(filesystem)
	defer unlock()

	state, err := s.readState(filesystem)
	if err != nil {
		s.log.WarnContext(ctx, "reading state to record unpublish", "filesystem", filesystem, "error", err)
		return
	}
	if state == nil {
		return
	}
	state.LastUseTime = timestamppb.New(s.now())
	if err := s.writeState(filesystem, state); err != nil {
		s.log.WarnContext(ctx, "writing state to record unpublish", "filesystem", filesystem, "error", err)
	}
}

// mounter mounts directories and overlays at pods' targets.
type mounter interface {
	// Mounted reports whether something is mounted at target.
	Mounted(target string) (bool, error)
	// Bind mounts source at target, read-only if asked, without setuid or devices.
	Bind(source, target string, readOnly bool) error
	// Overlay mounts an overlayfs with lower, upper and work at target.
	Overlay(lower, upper, work, target string, readOnly bool) error
	// Unmount unmounts target.
	Unmount(target string) error
	// ActiveOverlayLowers returns the set of lowerdir paths currently mounted by overlayfs.
	ActiveOverlayLowers() (map[string]struct{}, error)
	// ActiveBinds returns target -> source for every active bind mount whose source is under root.
	ActiveBinds(root string) (map[string]string, error)
}

// bindMounter mounts with the kernel, as the node's root.
type bindMounter struct{}

// Mounted implements mounter by reading the mount table.
func (bindMounter) Mounted(target string) (bool, error) {
	target = filepath.Clean(target)
	file, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return false, fmt.Errorf("opening mountinfo: %w", err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		// Field 5 is the mount point, its spaces and the like octal-escaped.
		fields := strings.Fields(scanner.Text())
		if len(fields) < 5 {
			continue
		}
		if unescapeMountPoint(fields[4]) == target {
			return true, nil
		}
	}
	if err := scanner.Err(); err != nil {
		return false, fmt.Errorf("reading mountinfo: %w", err)
	}
	return false, nil
}

// Bind implements mounter. A bind takes its flags only on a remount.
func (bindMounter) Bind(source, target string, readOnly bool) error {
	if err := unix.Mount(source, target, "", unix.MS_BIND, ""); err != nil {
		return fmt.Errorf("binding: %w", err)
	}
	flags := uintptr(unix.MS_BIND | unix.MS_REMOUNT | unix.MS_NOSUID | unix.MS_NODEV)
	if readOnly {
		flags |= unix.MS_RDONLY
	}
	if err := unix.Mount("", target, "", flags, ""); err != nil {
		unix.Unmount(target, unix.MNT_DETACH)
		return fmt.Errorf("remounting: %w", err)
	}
	return nil
}

// Overlay implements mounter.
func (bindMounter) Overlay(lower, upper, work, target string, readOnly bool) error {
	options := fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s", lower, upper, work)
	flags := uintptr(unix.MS_NOSUID | unix.MS_NODEV)
	if readOnly {
		flags |= unix.MS_RDONLY
	}
	if err := unix.Mount("overlay", target, "overlay", flags, options); err != nil {
		return fmt.Errorf("mounting overlay: %w", err)
	}
	return nil
}

// Unmount implements mounter.
func (bindMounter) Unmount(target string) error {
	if err := unix.Unmount(target, 0); err != nil && !errors.Is(err, unix.EINVAL) {
		return err
	}
	return nil
}

// ActiveOverlayLowers implements mounter by reading overlay lowerdirs from the kernel mount table.
func (bindMounter) ActiveOverlayLowers() (map[string]struct{}, error) {
	file, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return nil, fmt.Errorf("opening mountinfo: %w", err)
	}
	defer file.Close()
	return parseOverlayLowerDirs(file)
}

// ActiveBinds implements mounter by matching bind mounts under root in the kernel mount table.
func (bindMounter) ActiveBinds(root string) (map[string]string, error) {
	file, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return nil, fmt.Errorf("opening mountinfo: %w", err)
	}
	defer file.Close()
	return parseActiveBinds(file, root)
}

type mountInfoEntry struct {
	device     string
	root       string
	mountPoint string
}

func parseActiveBinds(reader io.Reader, root string) (map[string]string, error) {
	cleanRoot := filepath.Clean(root)
	var entries []mountInfoEntry
	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 5 {
			continue
		}
		entries = append(entries, mountInfoEntry{
			device:     fields[2],
			root:       filepath.Clean(unescapeMountPoint(fields[3])),
			mountPoint: filepath.Clean(unescapeMountPoint(fields[4])),
		})
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("reading mountinfo: %w", err)
	}

	var containing *mountInfoEntry
	bestLen := -1
	for i := range entries {
		entry := &entries[i]
		if !pathWithin(cleanRoot, entry.mountPoint) {
			continue
		}
		if len(entry.mountPoint) >= bestLen {
			bestLen = len(entry.mountPoint)
			containing = entry
		}
	}
	if containing == nil {
		return nil, fmt.Errorf("no mount containing %s", cleanRoot)
	}

	relativeFromMount, err := filepath.Rel(containing.mountPoint, cleanRoot)
	if err != nil {
		return nil, fmt.Errorf("resolving %s within mount %s: %w", cleanRoot, containing.mountPoint, err)
	}
	fsRoot := containing.root
	if relativeFromMount != "." {
		fsRoot = filepath.Join(containing.root, relativeFromMount)
	}
	fsRootPrefix := strings.TrimSuffix(fsRoot, "/") + "/"

	targetToSource := map[string]string{}
	for _, entry := range entries {
		if entry.device != containing.device {
			continue
		}
		if !strings.HasPrefix(entry.root, fsRootPrefix) {
			continue
		}
		relativePath := strings.TrimPrefix(entry.root, fsRootPrefix)
		targetToSource[entry.mountPoint] = filepath.Join(cleanRoot, relativePath)
	}
	return targetToSource, nil
}

func pathWithin(path, parent string) bool {
	if parent == "/" {
		return strings.HasPrefix(path, "/")
	}
	return path == parent || strings.HasPrefix(path, parent+"/")
}

func parseOverlayLowerDirs(reader io.Reader) (map[string]struct{}, error) {
	lowerDirSet := map[string]struct{}{}
	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		separator := slices.Index(fields, "-")
		if separator < 0 || separator+3 >= len(fields) || fields[separator+1] != "overlay" {
			continue
		}
		for option := range strings.SplitSeq(fields[separator+3], ",") {
			if value, ok := strings.CutPrefix(option, "lowerdir="); ok {
				for lower := range strings.SplitSeq(unescapeMountPoint(value), ":") {
					if lower != "" {
						lowerDirSet[filepath.Clean(lower)] = struct{}{}
					}
				}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("reading mountinfo: %w", err)
	}
	return lowerDirSet, nil
}

// unescapeMountPoint undoes mountinfo's octal escapes (`\040` for a space).
func unescapeMountPoint(field string) string {
	if !strings.Contains(field, `\`) {
		return field
	}
	var builder strings.Builder
	for i := 0; i < len(field); i++ {
		if field[i] == '\\' && i+3 < len(field) {
			if value, err := strconv.ParseUint(field[i+1:i+4], 8, 8); err == nil {
				builder.WriteByte(byte(value))
				i += 3
				continue
			}
		}
		builder.WriteByte(field[i])
	}
	return builder.String()
}
