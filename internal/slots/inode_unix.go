//go:build unix

package slots

import (
	"os"
	"path/filepath"
	"syscall"
)

// inode is the cgroup directory's inode; a scope stopped and made again at
// the same path gets another one.
func (fs FS) inode(rel string) (uint64, error) {
	info, err := os.Stat(filepath.Join(fs.CgroupRoot, rel))
	if err != nil {
		return 0, err
	}
	return uint64(info.Sys().(*syscall.Stat_t).Ino), nil
}
