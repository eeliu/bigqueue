package bigqueue

import (
	"bytes"
	"testing"
)

// TestOptInMaxMessageSize verifies that the limit applies to new writes even
// when the queue already contains a larger message.
func TestOptInMaxMessageSize(t *testing.T) {
	const limit = 1024 * 1024
	dir := t.TempDir()
	bq, err := NewMmapQueue(dir)
	if err != nil {
		t.Fatalf("NewMmapQueue: %v", err)
	}
	defer bq.Close()
	msg := bytes.Repeat([]byte("a"), limit+1)
	if err := bq.Enqueue(msg); err != nil {
		t.Fatalf("Enqueue with default configuration: %v", err)
	}
	if err := bq.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	bq, err = NewMmapQueue(dir, SetMaxMessageSize(limit))
	if err != nil {
		t.Fatalf("reopen with SetMaxMessageSize: %v", err)
	}
	defer bq.Close()

	if err := bq.Enqueue(msg); err != ErrMessageTooLarge {
		t.Fatalf("Enqueue oversized message: got err=%v, want ErrMessageTooLarge", err)
	}
	if err := bq.Enqueue(msg[:limit]); err != nil {
		t.Fatalf("Enqueue message at limit: %v", err)
	}
	got, err := bq.Dequeue()
	if err != nil || !bytes.Equal(got, msg) {
		t.Fatalf("Dequeue existing large message: got %d bytes, err=%v", len(got), err)
	}
}

// TestTaggedRecordSizeLimit checks the encoded-size boundary on both 32-bit
// and 64-bit platforms without allocating a message near the hard limit.
func TestTaggedRecordSizeLimit(t *testing.T) {
	bq := &MmapQueue{conf: newConfig()}
	for _, tagLen := range []int{0, 255} {
		overhead := cTagLengthSize + tagLen
		maxPayload := cMaxMessageSize - overhead
		if !bq.messageSizeAllowed(maxPayload, overhead) {
			t.Errorf("record with %d tag bytes at the hard limit was rejected", tagLen)
		}
		if bq.messageSizeAllowed(maxPayload+1, overhead) {
			t.Errorf("record with %d tag bytes above the hard limit was accepted", tagLen)
		}
	}
}

// TestSetMaxMessageSize verifies the configurable limit is enforced.
func TestSetMaxMessageSize(t *testing.T) {
	dir := t.TempDir()
	bq, err := NewMmapQueue(dir, SetArenaSize(4096), SetMaxMessageSize(10))
	if err != nil {
		t.Fatalf("NewMmapQueue: %v", err)
	}
	defer bq.Close()

	if err := bq.Enqueue([]byte("1234567890")); err != nil { // exactly 10 bytes
		t.Fatalf("Enqueue 10-byte message: %v", err)
	}
	if err := bq.Enqueue([]byte("12345678901")); err != ErrMessageTooLarge { // 11 bytes
		t.Fatalf("Enqueue 11-byte message: got err=%v, want ErrMessageTooLarge", err)
	}
}

// TestSetMaxMessageSizeStringAndTag verifies the limit applies to all enqueue
// variants.
func TestSetMaxMessageSizeStringAndTag(t *testing.T) {
	dir := t.TempDir()
	bq, err := NewMmapQueue(dir, SetArenaSize(4096), SetMaxMessageSize(5))
	if err != nil {
		t.Fatalf("NewMmapQueue: %v", err)
	}
	defer bq.Close()

	if err := bq.EnqueueString("hello"); err != nil { // exactly 5 bytes
		t.Fatalf("EnqueueString 5-byte message: %v", err)
	}
	if err := bq.EnqueueString("hello!"); err != ErrMessageTooLarge { // 6 bytes
		t.Fatalf("EnqueueString 6-byte message: got err=%v, want ErrMessageTooLarge", err)
	}

	if err := bq.EnqueueWithTag([]byte("hello"), []byte("t")); err != nil { // 5 bytes payload
		t.Fatalf("EnqueueWithTag 5-byte message: %v", err)
	}
	if err := bq.EnqueueWithTag([]byte("hello!"), []byte("t")); err != ErrMessageTooLarge { // 6 bytes
		t.Fatalf("EnqueueWithTag 6-byte message: got err=%v, want ErrMessageTooLarge", err)
	}
}

// TestSetMaxMessageSizeInvalid verifies that invalid values are rejected.
func TestSetMaxMessageSizeInvalid(t *testing.T) {
	dir := t.TempDir()
	if _, err := NewMmapQueue(dir, SetMaxMessageSize(0)); err != ErrInvalidMaxMessageSize {
		t.Fatalf("SetMaxMessageSize(0): got err=%v, want ErrInvalidMaxMessageSize", err)
	}
	if _, err := NewMmapQueue(dir, SetMaxMessageSize(-1)); err != ErrInvalidMaxMessageSize {
		t.Fatalf("SetMaxMessageSize(-1): got err=%v, want ErrInvalidMaxMessageSize", err)
	}
}
