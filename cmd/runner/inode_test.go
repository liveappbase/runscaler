package main

import (
	"os"
	"syscall"
)

func inodeOf(info os.FileInfo) uint64 { return uint64(info.Sys().(*syscall.Stat_t).Ino) }
