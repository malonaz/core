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

	"github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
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
	kindAttribute       = "kind"
	// quotaBytesAttribute limits a LOCAL copy or cache overlay upperdir; missing or 0 for none.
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

// nodeServer mounts filesystems and node-local cache overlays into workspace pods.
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
		quotaBytes, err := parseQuotaBytes(request.GetVolumeContext()[quotaBytesAttribute])
		if err != nil {
			return nil, err
		}
		mounted, err := n.service.mounter.Mounted(targetPath)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "%v", err).Err()
		}
		if mounted {
			return &csi.NodePublishVolumeResponse{}, nil
		}
		if err := n.service.publishCache(ctx, cacheName, targetPath, quotaBytes, request.GetReadonly()); err != nil {
			return nil, err
		}
		return &csi.NodePublishVolumeResponse{}, nil
	case kindLocal, kindShared:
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

		var sourcePath string
		if kind == kindLocal {
			quotaBytes, err := parseQuotaBytes(request.GetVolumeContext()[quotaBytesAttribute])
			if err != nil {
				return nil, err
			}
			if sourcePath, err = n.service.prepareLocal(ctx, filesystem, quotaBytes); err != nil {
				return nil, status.Errorf(codes.Unavailable, "preparing %s: %v", filesystem, err).Err()
			}
		} else {
			if err := n.service.checkSharedMount(); err != nil {
				return nil, err
			}
			sourcePath = n.service.sharedPath(filesystem)
			if err := os.MkdirAll(sourcePath, 0o755); err != nil {
				return nil, status.Errorf(codes.Internal, "creating %s: %v", filesystem, err).Err()
			}
		}
		if err := os.MkdirAll(targetPath, 0o750); err != nil {
			return nil, status.Errorf(codes.Internal, "creating target: %v", err).Err()
		}
		if err := n.service.mounter.Bind(sourcePath, targetPath, request.GetReadonly()); err != nil {
			return nil, status.Errorf(codes.Internal, "mounting %s: %v", filesystem, err).Err()
		}
		n.service.log.InfoContext(ctx, "mounted filesystem", "filesystem", filesystem, "target", targetPath, "read_only", request.GetReadonly())
		return &csi.NodePublishVolumeResponse{}, nil
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unknown kind %q", kind).Err()
	}
}

func parseQuotaBytes(value string) (int64, error) {
	if value == "" {
		return 0, nil
	}
	quotaBytes, err := strconv.ParseInt(value, 10, 64)
	if err != nil || quotaBytes < 0 {
		return 0, status.Errorf(codes.InvalidArgument, "invalid quota bytes %q", value).Err()
	}
	return quotaBytes, nil
}

// NodeUnpublishVolume implements csi.NodeServer: it unmounts the target and removes any per-pod
// cache overlay directory. A LOCAL copy stays on the node for the next mount.
func (n *nodeServer) NodeUnpublishVolume(ctx context.Context, request *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	targetPath := request.GetTargetPath()
	if targetPath == "" {
		return nil, status.Errorf(codes.InvalidArgument, "missing target path").Err()
	}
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
	if err := n.service.cleanupOverlay(ctx, targetPath); err != nil {
		return nil, status.Errorf(codes.Internal, "cleaning overlay: %v", err).Err()
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

// overlayMounts lists the lowerdir and upperdir paths currently mounted by overlayfs.
type overlayMounts struct {
	lowerDirSet map[string]struct{}
	upperDirSet map[string]struct{}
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
	// ActiveOverlays reports lowerdir and upperdir paths currently mounted by overlayfs.
	ActiveOverlays() (overlayMounts, error)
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

// ActiveOverlays implements mounter by reading overlay mounts from the kernel mount table.
func (bindMounter) ActiveOverlays() (overlayMounts, error) {
	file, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return overlayMounts{}, fmt.Errorf("opening mountinfo: %w", err)
	}
	defer file.Close()
	return parseOverlayMountInfo(file)
}

func parseOverlayMountInfo(reader io.Reader) (overlayMounts, error) {
	active := overlayMounts{
		lowerDirSet: map[string]struct{}{},
		upperDirSet: map[string]struct{}{},
	}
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
						active.lowerDirSet[filepath.Clean(lower)] = struct{}{}
					}
				}
			} else if value, ok := strings.CutPrefix(option, "upperdir="); ok {
				if upper := unescapeMountPoint(value); upper != "" {
					active.upperDirSet[filepath.Clean(upper)] = struct{}{}
				}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return overlayMounts{}, fmt.Errorf("reading mountinfo: %w", err)
	}
	return active, nil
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
