package bigqueue

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestQueueDirectoryRejectsSecondOpen(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	first := openTestQueueWithLock(t, dir)
	assertQueueDirectoryInUse(t, dir)

	alias := filepath.Join(t.TempDir(), "queue")
	if err := os.Symlink(dir, alias); err != nil {
		t.Fatal(err)
	}
	assertQueueDirectoryInUse(t, alias)

	if err := first.EnqueueString("first"); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second := openTestQueueWithLock(t, alias)
	// A closed handle must not mutate a queue after ownership has transferred.
	if err := first.EnqueueString("stale write"); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("enqueue on closed handle: got %v, want %v", err, os.ErrClosed)
	}
	if err := second.EnqueueString("second"); err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := openTestQueueWithLock(t, dir)
	for _, want := range []string{"first", "second"} {
		if got, err := reopened.DequeueString(); err != nil || got != want {
			t.Fatalf("dequeue after reopening: got %q, %v, want %q", got, err, want)
		}
	}
	if !reopened.IsEmpty() {
		t.Fatal("unexpected extra message after reopening")
	}
}

func TestQueueDirectoryLockReleasedOnOpenFailure(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	queue := openTestQueueWithLock(t, dir)
	if err := queue.Close(); err != nil {
		t.Fatal(err)
	}

	// The arena size mismatch is checked after acquiring the directory lock.
	failed, err := NewMmapQueue(dir, SetArenaSize(2*os.Getpagesize()))
	if failed != nil {
		_ = failed.Close()
	}
	if failed != nil || !errors.Is(err, ErrInvalidArenaSize) {
		t.Fatalf("open with a different arena size: got %v, want %v", err, ErrInvalidArenaSize)
	}
	openTestQueueWithLock(t, dir)
}

func openTestQueueWithLock(t *testing.T, dir string) *MmapQueue {
	t.Helper()

	queue, err := NewMmapQueue(dir, SetArenaSize(os.Getpagesize()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := queue.Close(); err != nil {
			t.Error(err)
		}
	})
	return queue
}

func assertQueueDirectoryInUse(t *testing.T, dir string) {
	t.Helper()

	queue, err := NewMmapQueue(dir, SetArenaSize(os.Getpagesize()))
	if queue != nil {
		_ = queue.Close()
	}
	if queue != nil || !errors.Is(err, ErrQueueInUse) {
		t.Fatalf("second open of %q: got %v, want %v", dir, err, ErrQueueInUse)
	}
}
