package bigqueue

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

const queueLockFileName = ".bigqueue.lock"

// ErrQueueInUse is returned when another handle holds the queue lock.
var ErrQueueInUse = errors.New("bigqueue: queue directory already open")

// queueLockOwner describes the last process to acquire the OS lock.
type queueLockOwner struct {
	PID        int       `json:"pid"`
	Hostname   string    `json:"hostname,omitempty"`
	AcquiredAt time.Time `json:"acquired_at"`
}

// openQueueDirectoryLock takes exclusive ownership before recording the holder.
// The caller must close the lock after closing its queue mappings. Leaving the
// file in place ensures that subsequent opens compete on the same file.
func openQueueDirectoryLock(dir string) (*os.File, error) {
	path := filepath.Join(dir, queueLockFileName)
	file, err := openQueueLockFile(path)
	if err != nil {
		return nil, fmt.Errorf("opening queue lock %q: %w", path, err)
	}
	if err := tryLockQueueFile(file); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("locking queue file %q: %w", path, err)
	}
	if err := writeQueueLockOwner(file); err != nil {
		_ = closeQueueDirectoryLock(file)
		return nil, fmt.Errorf("recording queue lock owner in %q: %w", path, err)
	}
	return file, nil
}

// writeQueueLockOwner replaces the diagnostic record while holding the OS lock.
func writeQueueLockOwner(file *os.File) error {
	hostname, _ := os.Hostname()
	owner := queueLockOwner{PID: os.Getpid(), Hostname: hostname, AcquiredAt: time.Now().UTC()}
	data, err := json.Marshal(owner)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if _, err := file.WriteAt(data, 0); err != nil {
		return err
	}
	return file.Truncate(int64(len(data)))
}
