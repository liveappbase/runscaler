package slots

import (
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// changed is the cgroup directory's change time.
func (fs FS) changed(rel string) (time.Time, error) {
	info, err := os.Stat(filepath.Join(fs.CgroupRoot, rel))
	if err != nil {
		return time.Time{}, err
	}
	c := info.Sys().(*syscall.Stat_t).Ctimespec
	return time.Unix(c.Sec, c.Nsec), nil
}
