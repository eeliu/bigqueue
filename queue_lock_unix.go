//go:build darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd

package bigqueue

import (
	"errors"
	"os"
	"syscall"
)

// openQueueLockFile opens a writable lock file without following a symlink.
// O_NONBLOCK keeps an unexpected special file from blocking validation.
func openQueueLockFile(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err == nil && (!info.Mode().IsRegular() || info.Sys().(*syscall.Stat_t).Nlink != 1) {
		err = errors.New("expected a regular file with one link")
	}
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

func tryLockQueueFile(file *os.File) error {
	for {
		err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		switch err {
		case syscall.EINTR:
			continue
		case syscall.EWOULDBLOCK:
			return ErrQueueInUse
		default:
			return err
		}
	}
}

func closeQueueDirectoryLock(file *os.File) error {
	return file.Close()
}
