package bigqueue

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestArenaV1Compatibility can run each phase in a separate binary. Copy this
// test into the old dev checkout to run seed and verify there and resume in
// the current checkout, all against the same BIGQUEUE_V1_TEST_DIR.
func TestArenaV1Compatibility(t *testing.T) {
	t.Parallel()

	if phase := os.Getenv("BIGQUEUE_V1_TEST_PHASE"); phase != "" {
		dir := os.Getenv("BIGQUEUE_V1_TEST_DIR")
		if dir == "" {
			t.Fatal("BIGQUEUE_V1_TEST_DIR is required for a separate compatibility phase")
		}
		runArenaV1Phase(t, dir, phase)
		return
	}

	dir := t.TempDir()
	for _, phase := range []string{"seed", "resume", "verify"} {
		runArenaV1Phase(t, dir, phase)
	}
}

func runArenaV1Phase(t *testing.T, dir, phase string) {
	t.Helper()
	q, err := NewMmapQueue(dir, SetArenaSize(os.Getpagesize()), SetMaxInMemArenas(3),
		SetMaxArenasToKeep(1), SetPeriodicFlushOps(0), SetPeriodicFlushDuration(0))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := q.Close(); err != nil {
			t.Errorf("closing the queue after %s: %v", phase, err)
		}
	}()

	slow := openV1Consumer(t, q, "slow")
	fast := openV1Consumer(t, q, "fast")
	switch phase {
	case "seed":
		seedArenaV1(t, q, slow, fast, dir)
	case "resume":
		resumeArenaV1(t, q, slow, fast, dir)
	case "verify":
		verifyArenaV1(t, q, slow, fast)
	default:
		t.Fatalf("unknown compatibility phase %q", phase)
	}
	if err := q.Flush(); err != nil {
		t.Fatal(err)
	}
}

func seedArenaV1(t *testing.T, q *MmapQueue, slow, fast *Consumer, dir string) {
	t.Helper()
	for id := range 8 {
		enqueueV1Entry(t, q, v1InitialEntry(id))
	}
	expectV1InitialRange(t, q, 0, 4)
	expectV1InitialRange(t, slow, 0, 3)
	expectV1InitialRange(t, fast, 0, 6)
	q.GC()
	expectV1ArenaAbsent(t, dir, 0)
	expectV1ArenaAbsent(t, dir, 1)
	// Every record fills an arena, so the persisted tail is (8, 0).
	expectV1ArenaAbsent(t, dir, 8)
}

func resumeArenaV1(t *testing.T, q *MmapQueue, slow, fast *Consumer, dir string) {
	t.Helper()
	page := os.Getpagesize()
	expectV1Backlog(t, q, 4*page)
	expectV1Backlog(t, slow, 5*page)
	expectV1Backlog(t, fast, 2*page)
	expectV1InitialRange(t, q, 4, 5)
	expectV1InitialRange(t, slow, 3, 4)
	expectV1InitialRange(t, fast, 6, 7)
	// A second handle for the same name must see the advanced cursor.
	expectV1InitialRange(t, openV1Consumer(t, q, "fast"), 7, 8)
	forked, err := q.FromConsumer("forked", fast)
	if err != nil {
		t.Fatal(err)
	}

	for _, entry := range v1AppendedEntries() {
		enqueueV1Entry(t, q, entry)
	}
	expectV1Backlog(t, fast, v1AppendedBacklog())
	expectV1Backlog(t, forked, v1AppendedBacklog())
	q.GC()
	expectV1ArenaAbsent(t, dir, 2)
}

func verifyArenaV1(t *testing.T, q *MmapQueue, slow, fast *Consumer) {
	t.Helper()
	forked := openV1Consumer(t, q, "forked")
	page := os.Getpagesize()
	appended := v1AppendedBacklog()
	expectV1Backlog(t, q, 3*page+appended)
	expectV1Backlog(t, slow, 4*page+appended)
	expectV1Backlog(t, fast, appended)
	expectV1Backlog(t, forked, appended)
	expectV1InitialRange(t, q, 5, 8)
	expectV1InitialRange(t, slow, 4, 8)
	for _, consumer := range []v1Consumer{q, slow, fast, forked} {
		for _, entry := range v1AppendedEntries() {
			expectV1Entry(t, consumer, entry)
		}
		if !consumer.IsEmpty() {
			t.Fatal("unexpected data after the last appended message")
		}
		expectV1Backlog(t, consumer, 0)
	}

	reply := v1Entry{message: "written after reopening", tag: []byte("old-dev")}
	enqueueV1Entry(t, q, reply)
	expectV1Entry(t, fast, reply)
}

type v1Consumer interface {
	DequeueString() (string, error)
	DequeueWithTag() ([]byte, []byte, error)
	BacklogBytes() (int64, error)
	IsEmpty() bool
}

type v1Entry struct {
	message string
	tag     []byte // nil is a plain record; an empty non-nil tag still has a length byte.
}

func openV1Consumer(t *testing.T, q *MmapQueue, name string) *Consumer {
	t.Helper()
	consumer, err := q.NewConsumer(name)
	if err != nil {
		t.Fatal(err)
	}
	return consumer
}

func v1InitialMessage(id int) string {
	return strings.Repeat(string(rune('A'+id)), os.Getpagesize()-cInt64Size)
}

func v1InitialEntry(id int) v1Entry {
	message := v1InitialMessage(id)
	if id%2 == 0 {
		return v1Entry{message: message}
	}
	tag := []byte{byte(id), 0, 0xff}
	return v1Entry{message: message[:len(message)-len(tag)-1], tag: tag}
}

const v1AfterPadding = "after padding"

func v1AppendedEntries() []v1Entry {
	// The large record spans more arenas than the mmap limit and leaves
	// three bytes of padding before the next record's length prefix.
	tag := bytes.Repeat([]byte{0xff}, 255)
	size := 4*os.Getpagesize() - cInt64Size - 1 - len(tag) - 3
	return []v1Entry{
		{message: strings.Repeat("x", size), tag: tag},
		{message: v1AfterPadding},
		{tag: []byte{}},
	}
}

func v1AppendedBacklog() int {
	// Four arenas including the padding, the plain record (header and data),
	// and the empty tagged record (header and its one-byte tag length).
	return 4*os.Getpagesize() + 2*cInt64Size + len(v1AfterPadding) + 1
}

func expectV1InitialRange(t *testing.T, consumer v1Consumer, start, end int) {
	t.Helper()
	for id := start; id < end; id++ {
		expectV1Entry(t, consumer, v1InitialEntry(id))
	}
}

func enqueueV1Entry(t *testing.T, q *MmapQueue, entry v1Entry) {
	t.Helper()
	if entry.tag == nil {
		if err := q.EnqueueString(entry.message); err != nil {
			t.Fatal(err)
		}
	} else if err := q.EnqueueWithTag([]byte(entry.message), entry.tag); err != nil {
		t.Fatal(err)
	}
}

func expectV1Entry(t *testing.T, consumer v1Consumer, entry v1Entry) {
	t.Helper()
	if entry.tag == nil {
		expectV1Message(t, consumer, entry.message)
		return
	}
	message, tag, err := consumer.DequeueWithTag()
	if err != nil {
		t.Fatal(err)
	}
	if string(message) != entry.message || !bytes.Equal(tag, entry.tag) {
		t.Fatalf("tagged record mismatch (payload %d bytes, tag %d bytes)", len(message), len(tag))
	}
}

func expectV1Message(t *testing.T, consumer v1Consumer, want string) {
	t.Helper()
	got, err := consumer.DequeueString()
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("payload mismatch (got %d bytes, want %d)", len(got), len(want))
	}
}

func expectV1Backlog(t *testing.T, consumer v1Consumer, want int) {
	t.Helper()
	got, err := consumer.BacklogBytes()
	if err != nil || got != int64(want) {
		t.Fatalf("backlog = %d bytes, err = %v; want %d bytes", got, err, want)
	}
}

func expectV1ArenaAbsent(t *testing.T, dir string, id int) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, fmt.Sprintf("%d_arena.dat", id))); !os.IsNotExist(err) {
		t.Fatalf("arena %d should be absent, got %v", id, err)
	}
}
