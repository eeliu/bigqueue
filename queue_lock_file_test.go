package bigqueue

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestQueueLockFileKeepsLastOwner(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, queueLockFileName)
	// A shorter record must replace the full contents of the previous file.
	if err := os.WriteFile(path, bytes.Repeat([]byte("previous owner "), 100), 0600); err != nil {
		t.Fatal(err)
	}
	original, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	lock, err := openQueueDirectoryLock(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lock.Close() })
	owner := readQueueLockOwner(t, path)
	if owner.PID != os.Getpid() || owner.AcquiredAt.IsZero() || owner.AcquiredAt.Location() != time.UTC {
		t.Fatalf("invalid owner record: %+v", owner)
	}
	if hostname, err := os.Hostname(); err == nil && owner.Hostname != hostname {
		t.Fatalf("owner hostname = %q, want %q", owner.Hostname, hostname)
	}

	contender, err := openQueueDirectoryLock(dir)
	if contender != nil {
		_ = closeQueueDirectoryLock(contender)
	}
	if contender != nil || !errors.Is(err, ErrQueueInUse) {
		t.Fatalf("opening a held lock = %v, %v, want ErrQueueInUse", contender, err)
	}
	if got := readQueueLockOwner(t, path); got != owner {
		t.Fatalf("contender changed the owner record: got %+v, want %+v", got, owner)
	}
	if err := closeQueueDirectoryLock(lock); err != nil {
		t.Fatal(err)
	}
	if got := readQueueLockOwner(t, path); got != owner {
		t.Fatalf("close changed the owner record: got %+v, want %+v", got, owner)
	}

	reopened, err := openQueueDirectoryLock(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := closeQueueDirectoryLock(reopened); err != nil {
			t.Error(err)
		}
	}()
	current, err := reopened.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(original, current) {
		t.Fatal("reopening replaced the lock file")
	}
}

func readQueueLockOwner(t *testing.T, path string) queueLockOwner {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var owner queueLockOwner
	if err := json.Unmarshal(data, &owner); err != nil {
		t.Fatalf("decoding lock owner: %v", err)
	}
	return owner
}
