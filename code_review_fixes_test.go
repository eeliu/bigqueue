package bigqueue

import (
	"bytes"
	"os"
	"testing"
)

// TestCloseIsIdempotent verifies that calling Close multiple times does not
// panic and returns a consistent result.
func TestCloseIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	bq, err := NewMmapQueue(dir, SetArenaSize(4096))
	if err != nil {
		t.Fatalf("NewMmapQueue: %v", err)
	}

	if err := bq.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}

	// Second (and third) close must be safe and return the same result.
	if err := bq.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := bq.Close(); err != nil {
		t.Fatalf("third Close: %v", err)
	}
}

// TestGetConsumersReturnsDefensiveCopy verifies that mutating the map returned
// by getConsumers does not corrupt the internal consumer index.
func TestGetConsumersReturnsDefensiveCopy(t *testing.T) {
	dir := t.TempDir()
	md, err := newMetadata(dir, 4096)
	if err != nil {
		t.Fatalf("newMetadata: %v", err)
	}
	defer md.close()

	base, err := md.getConsumer("c1", 0, 0)
	if err != nil {
		t.Fatalf("getConsumer: %v", err)
	}

	consumers := md.getConsumers()
	// Mutating the returned map must not affect the internal index.
	consumers["c1"] = 99999
	delete(consumers, "c1")

	if md.co["c1"] != base {
		t.Errorf("internal consumer index was mutated: co[c1]=%d, want %d", md.co["c1"], base)
	}
}

// TestDequeueRejectsCorruptLength verifies that a corrupt length prefix is
// rejected with ErrInvalidMessageLength instead of causing an unbounded
// allocation (OOM) or returning garbage data.
func TestDequeueRejectsCorruptLength(t *testing.T) {
	dir := t.TempDir()
	bq, err := NewMmapQueue(dir, SetArenaSize(4096))
	if err != nil {
		t.Fatalf("NewMmapQueue: %v", err)
	}
	defer bq.Close()

	if err := bq.Enqueue([]byte("hello")); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	// Corrupt the length prefix to a value far larger than the message and
	// larger than the safety ceiling.
	bq.lock.Lock()
	head := bq.dc.position
	aa, err := bq.getArena(head.node)
	if err == nil {
		aa.WriteUint64At(uint64(1<<40), int64(head.offset)) // ~1 TiB
	}
	bq.lock.Unlock()
	if err != nil {
		t.Fatalf("getArena: %v", err)
	}

	_, err = bq.Dequeue()
	if err != ErrInvalidMessageLength {
		t.Fatalf("Dequeue with corrupt length: got err=%v, want ErrInvalidMessageLength", err)
	}
}

// TestDequeueRejectsTruncatedRecord verifies that only committed bytes can be
// read, including when an arena boundary splits the record or adds padding.
func TestDequeueRejectsTruncatedRecord(t *testing.T) {
	arenaSize := os.Getpagesize()
	for _, tc := range []struct {
		name        string
		padPrefix   bool
		payloadSize int
		tailArena   int
		tailOffset  int
	}{
		{name: "partial prefix", payloadSize: 8, tailOffset: cInt64Size - 1},
		{name: "tail in padding", padPrefix: true, payloadSize: 8, tailOffset: arenaSize - 1},
		{name: "partial prefix after padding", padPrefix: true, payloadSize: 8, tailArena: 1, tailOffset: cInt64Size - 1},
		{name: "partial payload", payloadSize: 8, tailOffset: cInt64Size + 7},
		{name: "partial payload in next arena", payloadSize: arenaSize, tailArena: 1, tailOffset: cInt64Size - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bq, err := NewMmapQueue(t.TempDir(), SetArenaSize(arenaSize), SetPeriodicFlushDuration(0), SetPeriodicFlushOps(0))
			if err != nil {
				t.Fatalf("NewMmapQueue: %v", err)
			}
			defer bq.Close()

			if tc.padPrefix {
				// Leave four bytes in the first arena so the next prefix moves to arena 1.
				if err := bq.Enqueue(make([]byte, arenaSize-cInt64Size-4)); err != nil {
					t.Fatalf("Enqueue leading record: %v", err)
				}
				if _, err := bq.Dequeue(); err != nil {
					t.Fatalf("Dequeue leading record: %v", err)
				}
			}

			msg := bytes.Repeat([]byte("a"), tc.payloadSize)
			if err := bq.Enqueue(msg); err != nil {
				t.Fatalf("Enqueue: %v", err)
			}
			var br bytesReader
			node := bq.dc.position.node
			for node != nil && node.id < tc.tailArena {
				node = node.next
			}
			if node == nil || node.id != tc.tailArena {
				t.Fatalf("missing arena %d for the truncated tail", tc.tailArena)
			}

			bq.lock.Lock()
			tail := bq.tail
			bq.tail = arenaCursor{node: node, offset: tc.tailOffset}
			err = bq.dequeueReader(&br, bq.dc)
			bq.tail = tail
			bq.lock.Unlock()
			if err != ErrInvalidMessageLength || br.b != nil {
				t.Fatalf("dequeue truncated record: got err=%v, buffer length=%d", err, len(br.b))
			}

			got, err := bq.Dequeue()
			if err != nil || !bytes.Equal(got, msg) || !bq.IsEmpty() {
				t.Fatalf("Dequeue after restoring tail: got %d bytes, err=%v", len(got), err)
			}
		})
	}
}
