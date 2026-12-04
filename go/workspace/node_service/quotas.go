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

// The kernel's fsxattr and XFS quota ABI, which x/sys/unix lacks. Values cite their headers.
const (
	// FS_XFLAG_PROJINHERIT (linux/fs.h).
	fsXflagProjinherit = 0x200
	// PRJQUOTA (linux/quota.h).
	projectQuota = 2
	// Q_XGETQUOTA and Q_XSETQLIM are XQM_CMD(3) and XQM_CMD(4) (linux/dqblk_xfs.h).
	xqmGetQuota  = 3
	xqmSetLimits = 4
	// FS_DQUOT_VERSION, FS_PROJ_QUOTA and FS_DQ_{ISOFT,IHARD,BSOFT,BHARD} (linux/dqblk_xfs.h).
	diskQuotaVersion     = 1
	diskQuotaFlagProject = 2
	diskQuotaLimitsMask  = 1 | 2 | 4 | 8
)

// FS_IOC_FSGETXATTR and FS_IOC_FSSETXATTR are _IOR('X', 31, struct fsxattr) and
// _IOW('X', 32, struct fsxattr) (linux/fs.h).
var (
	fsIocFSGetXattr = ioctlRequest(ioctlRead, 'X', 31, unsafe.Sizeof(fsxattr{}))
	fsIocFSSetXattr = ioctlRequest(ioctlWrite, 'X', 32, unsafe.Sizeof(fsxattr{}))
)

// _IOC_WRITE and _IOC_READ (asm-generic/ioctl.h).
const (
	ioctlWrite = 1
	ioctlRead  = 2
)

// ioctlRequest is _IOC(direction, kind, number, size) (asm-generic/ioctl.h).
func ioctlRequest(direction, kind, number, size uintptr) uintptr {
	return direction<<30 | size<<16 | kind<<8 | number
}

// quotaCommand is QCMD(XQM_CMD(command), PRJQUOTA) (linux/quota.h, linux/dqblk_xfs.h).
func quotaCommand(command uintptr) uintptr {
	return ('X'<<8+command)<<8 | projectQuota
}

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

// quotaUsage is what a project holds, and whether it has limits.
type quotaUsage struct {
	Bytes   int64
	Inodes  int64
	Limited bool
}

// quotas accounts LOCAL copies and overlay upperdirs to XFS projects and limits them.
type quotas interface {
	// Project returns the project id a directory or regular file is accounted to, 0 for none.
	Project(path string) (uint32, error)
	// SetProject accounts a directory or regular file to a project; a directory's new entries
	// inherit it.
	SetProject(path string, project uint32) error
	// SetLimit sets a project's hard limits from a quota; 0 lifts them.
	SetLimit(project uint32, quotaBytes int64) error
	// Usage returns what a project holds and whether it has limits, zero for one never used.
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

// Project implements quotas.
func (x *xfsQuotas) Project(path string) (uint32, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return 0, fmt.Errorf("opening %s: %w", path, err)
	}
	defer unix.Close(fd)
	attributes := &fsxattr{}
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), fsIocFSGetXattr, uintptr(unsafe.Pointer(attributes))); errno != 0 {
		return 0, fmt.Errorf("getting attributes of %s: %w", path, errno)
	}
	return attributes.projid, nil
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
	if err := x.quotactl(xqmSetLimits, project, diskQuota); err != nil {
		return fmt.Errorf("setting limits of project %d: %w", project, err)
	}
	return nil
}

// Usage implements quotas.
func (x *xfsQuotas) Usage(project uint32) (quotaUsage, error) {
	diskQuota := &diskQuota{}
	if err := x.quotactl(xqmGetQuota, project, diskQuota); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return quotaUsage{}, nil
		}
		return quotaUsage{}, fmt.Errorf("getting quota of project %d: %w", project, err)
	}
	usage := quotaUsage{
		Bytes:   int64(diskQuota.blockCount) * basicBlockBytes,
		Inodes:  int64(diskQuota.inodeCount),
		Limited: diskQuota.blockHardLimit != 0 || diskQuota.blockSoftLimit != 0 || diskQuota.inodeHardLimit != 0 || diskQuota.inodeSoftLimit != 0,
	}
	return usage, nil
}

func (x *xfsQuotas) quotactl(command uintptr, project uint32, diskQuota *diskQuota) error {
	_, _, errno := unix.Syscall6(unix.SYS_QUOTACTL_FD, x.disk.Fd(), quotaCommand(command), uintptr(project), uintptr(unsafe.Pointer(diskQuota)), 0, 0)
	if errno != 0 {
		return errno
	}
	return nil
}

// allocateProject returns a project id no file on the disk is accounted to and no limit is left on.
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
		if usage.Inodes == 0 && !usage.Limited {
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
