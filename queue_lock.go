package bigqueue

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// openQueueDirectoryLock locks the directory inode, so aliases of dir compete
// for the same lock. The caller owns the descriptor and releases the lock by
// closing it after the queue's mappings have been closed.
func openQueueDirectoryLock(dir string) (*os.File, error) {
	file, err := os.OpenFile(filepath.Clean(dir), os.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, fmt.Errorf("opening queue directory: %w", err)
	}

	for {
		err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err != syscall.EINTR {
			break
		}
	}
	if err == nil {
		return file, nil
	}

	_ = file.Close()
	if err == syscall.EWOULDBLOCK {
		return nil, fmt.Errorf("%w: %q", ErrQueueInUse, dir)
	}
	return nil, fmt.Errorf("locking queue directory %q: %w", dir, err)
}
