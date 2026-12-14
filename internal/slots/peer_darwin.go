//go:build darwin

package slots

import (
	"net"

	"golang.org/x/sys/unix"
)

// peerOf reads LOCAL_PEERPID and LOCAL_PEERCRED (tests on a Mac).
func peerOf(c *net.UnixConn) (Peer, error) {
	raw, err := c.SyscallConn()
	if err != nil {
		return Peer{}, err
	}
	var peer Peer
	var credErr error
	if err := raw.Control(func(fd uintptr) {
		peer.PID, credErr = unix.GetsockoptInt(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERPID)
		if credErr != nil {
			return
		}
		var x *unix.Xucred
		if x, credErr = unix.GetsockoptXucred(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERCRED); credErr == nil {
			peer.UID = int(x.Uid)
		}
	}); err != nil {
		return Peer{}, err
	}
	return peer, credErr
}
