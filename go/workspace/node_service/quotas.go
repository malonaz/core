package node_service

import (
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	// inodeBytes is the quota bytes per inode a project may hold: 4x what a 4KiB block per
	// file needs, so only empty files, small directories and symlinks reach it.
	inodeBytes = 1024
	// basicBlockBytes is the unit of XFS quota block counts.
	basicBlockBytes = 512
	// maxProjectAttempts bounds the draws for an unused project id.
	maxProjectAttempts = 8
)

// The kernel's XFS quota and fsxattr ABI (linux/dqblk_xfs.h, linux/fs.h), absent from x/sys/unix.
const (
	fsIocFSGetXattr      = 0x801c581f // _IOR('X', 31, struct fsxattr)
	fsIocFSSetXattr      = 0x401c5820 // _IOW('X', 32, struct fsxattr)
	fsXflagProjinherit   = 0x200
	projectQuota         = 2      // PRJQUOTA
	quotaGetXFS          = 0x5803 // Q_XGETQUOTA
	quotaSetXFSLimits    = 0x5804 // Q_XSETQLIM
	diskQuotaVersion     = 1      // FS_DQUOT_VERSION
	diskQuotaFlagProject = 2      // FS_PROJ_QUOTA
	// FS_DQ_ISOFT | FS_DQ_IHARD | FS_DQ_BSOFT | FS_DQ_BHARD.
	diskQuotaLimitsMask = 1 | 2 | 4 | 8
)

// fsxattr is the kernel's struct fsxattr.
type fsxattr struct {
	xflags     uint32
	extsize    uint32
	nextents   uint32
	projid     uint32
	cowextsize uint32
	pad        [8]byte
}

// diskQuota is the kernel's struct fs_disk_quota; block counts are in basic blocks.
type diskQuota struct {
	version            int8
	flags              int8
	fieldMask          uint16
	id                 uint32
	blockHardLimit     uint64
	blockSoftLimit     uint64
	inodeHardLimit     uint64
	inodeSoftLimit     uint64
	blockCount         uint64
	inodeCount         uint64
	inodeTimer         int32
	blockTimer         int32
	inodeWarnings      uint16
	blockWarnings      uint16
	inodeTimerHigh     int8
	blockTimerHigh     int8
	realtimeTimerHigh  int8
	_                  int8
	realtimeHardLimit  uint64
	realtimeSoftLimit  uint64
	realtimeBlockCount uint64
	realtimeTimer      int32
	realtimeWarnings   uint16
	_                  int16
	_                  [8]byte
}

// quotaUsage is what a project holds.
type quotaUsage struct {
	Bytes  int64
	Inodes int64
}

// quotas accounts LOCAL copies to XFS projects and limits them.
type quotas interface {
	// SetProject accounts a directory or regular file to a project; a directory's new entries
	// inherit it.
	SetProject(path string, project uint32) error
	// SetLimit sets a project's hard limits from a quota; 0 lifts them.
	SetLimit(project uint32, quotaBytes int64) error
	// Usage returns what a project holds, zero for one never used.
	Usage(project uint32) (quotaUsage, error)
}

// xfsQuotas is project quotas on the node's XFS disk, mounted with prjquota.
type xfsQuotas struct {
	// disk is the disk's root, which quotactl_fd addresses the filesystem by.
	disk *os.File
}

// newXFSQuotas opens the disk and fails unless it accounts project quotas.
func newXFSQuotas(directory string) (*xfsQuotas, error) {
	disk, err := os.Open(directory)
	if err != nil {
		return nil, fmt.Errorf("opening %s: %w", directory, err)
	}
	xfsQuotas := &xfsQuotas{disk: disk}
	// Project 0 holds every file outside a project: it fails only with project quotas off.
	if _, err := xfsQuotas.Usage(0); err != nil {
		disk.Close()
		return nil, fmt.Errorf("reading project quotas of %s (mounted with prjquota?): %w", directory, err)
	}
	return xfsQuotas, nil
}

// SetProject implements quotas.
func (x *xfsQuotas) SetProject(path string, project uint32) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("opening %s: %w", path, err)
	}
	defer unix.Close(fd)
	attributes := &fsxattr{}
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), fsIocFSGetXattr, uintptr(unsafe.Pointer(attributes))); errno != 0 {
		return fmt.Errorf("getting attributes of %s: %w", path, errno)
	}
	attributes.projid = project
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		return fmt.Errorf("stating %s: %w", path, err)
	}
	if stat.Mode&unix.S_IFMT == unix.S_IFDIR {
		attributes.xflags |= fsXflagProjinherit
	}
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), fsIocFSSetXattr, uintptr(unsafe.Pointer(attributes))); errno != 0 {
		return fmt.Errorf("setting project of %s: %w", path, errno)
	}
	return nil
}

// SetLimit implements quotas.
func (x *xfsQuotas) SetLimit(project uint32, quotaBytes int64) error {
	diskQuota := &diskQuota{
		version:        diskQuotaVersion,
		flags:          diskQuotaFlagProject,
		fieldMask:      diskQuotaLimitsMask,
		id:             project,
		blockHardLimit: uint64((quotaBytes + basicBlockBytes - 1) / basicBlockBytes),
		inodeHardLimit: uint64(quotaBytes / inodeBytes),
	}
	if err := x.quotactl(quotaSetXFSLimits, project, diskQuota); err != nil {
		return fmt.Errorf("setting limits of project %d: %w", project, err)
	}
	return nil
}

// Usage implements quotas.
func (x *xfsQuotas) Usage(project uint32) (quotaUsage, error) {
	diskQuota := &diskQuota{}
	if err := x.quotactl(quotaGetXFS, project, diskQuota); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return quotaUsage{}, nil
		}
		return quotaUsage{}, fmt.Errorf("getting quota of project %d: %w", project, err)
	}
	return quotaUsage{Bytes: int64(diskQuota.blockCount) * basicBlockBytes, Inodes: int64(diskQuota.inodeCount)}, nil
}

func (x *xfsQuotas) quotactl(command int, project uint32, diskQuota *diskQuota) error {
	// QCMD(command, PRJQUOTA).
	quotaCommand := uintptr(command<<8 | projectQuota)
	_, _, errno := unix.Syscall6(unix.SYS_QUOTACTL_FD, x.disk.Fd(), quotaCommand, uintptr(project), uintptr(unsafe.Pointer(diskQuota)), 0, 0)
	if errno != 0 {
		return errno
	}
	return nil
}

// allocateProject returns a project id no file on the disk is accounted to.
func (r *runtime) allocateProject() (uint32, error) {
	for range maxProjectAttempts {
		project := rand.Uint32()
		if project == 0 {
			continue
		}
		usage, err := r.quotas.Usage(project)
		if err != nil {
			return 0, err
		}
		if usage.Inodes == 0 {
			return project, nil
		}
	}
	return 0, fmt.Errorf("no unused project in %d attempts", maxProjectAttempts)
}

// setProjectTree accounts a tree's directories and regular files to a project. Symlinks and
// special files stay where they are: the ioctl needs them opened.
func (r *runtime) setProjectTree(root string, project uint32) error {
	walk := func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && !entry.Type().IsRegular() {
			return nil
		}
		return r.quotas.SetProject(path, project)
	}
	if err := filepath.WalkDir(root, walk); err != nil {
		return fmt.Errorf("setting project of %s: %w", root, err)
	}
	return nil
}
