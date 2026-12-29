package bigqueue

import (
	"errors"
	"os"
	"testing"
)

const testArenaTail = 4

type failingGCMetadata struct {
	headID, headOffset int
}

func (m *failingGCMetadata) putHead(id, offset int) { m.headID, m.headOffset = id, offset }
func (m *failingGCMetadata) flush() error           { return errors.New("flush failed") }

// newArenaManagerTestQueue makes a queue with five existing arena files and no
// consumers. The tests set their cursors explicitly to exercise GC and eviction.
func newArenaManagerTestQueue(t *testing.T) (*MmapQueue, arenaIndex) {
	t.Helper()
	dir := t.TempDir()
	conf := newConfig()
	conf.maxArenasToKeep = 1
	conf.arenaSize = os.Getpagesize()
	paths := arenaManager{dir: dir}
	for id := 0; id <= testArenaTail; id++ {
		if err := os.WriteFile(paths.getArenaPath(id), make([]byte, conf.arenaSize), 0600); err != nil {
			t.Fatal(err)
		}
	}

	md, err := newMetadata(dir, conf.arenaSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = md.close() })
	md.putTail(testArenaTail, 0)

	am, index, err := newArenaManager(dir, conf, testArenaTail, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = am.close() })
	q := &MmapQueue{
		conf:      conf,
		am:        am,
		md:        md,
		head:      arenaCursor{node: index.nodes[0]},
		tail:      arenaCursor{node: index.nodes[testArenaTail]},
		consumers: make(map[string]*consumerState),
	}
	return q, index
}

func expectArenaManagerFiles(t *testing.T, m *arenaManager, firstID int) {
	t.Helper()
	for id := 0; id <= testArenaTail; id++ {
		_, err := os.Stat(m.getArenaPath(id))
		if id < firstID {
			if !os.IsNotExist(err) {
				t.Errorf("expected arena %d to be deleted, got %v", id, err)
			}
		} else if err != nil {
			t.Errorf("expected arena %d to remain, got %v", id, err)
		}
	}
}

func TestArenaManagerGC_FlushError(t *testing.T) {
	q, index := newArenaManagerTestQueue(t)
	md := &failingGCMetadata{}

	q.am.reclaim(arenaCursor{node: index.nodes[3], offset: 100}, md)

	// The head is written before the flush, but no files can be removed.
	expectArenaManagerFiles(t, q.am, 0)
	if md.headID != 3 || md.headOffset != 100 {
		t.Errorf("expected pending head (3, 100), got (%d, %d)", md.headID, md.headOffset)
	}
}

func TestArenaManagerGC(t *testing.T) {
	q, index := newArenaManagerTestQueue(t)
	if _, err := q.consumer("c1", arenaCursor{node: index.nodes[3], offset: 100}); err != nil {
		t.Fatal(err)
	}
	q.GC()

	// Keep arena 2 immediately before the head, in addition to the unread arenas.
	expectArenaManagerFiles(t, q.am, 2)
	if id, offset := q.md.getHead(); id != 3 || offset != 100 {
		t.Errorf("expected head (3, 100), got (%d, %d)", id, offset)
	}
}

func TestArenaManagerGC_MultipleConsumers(t *testing.T) {
	q, index := newArenaManagerTestQueue(t)
	if _, err := q.consumer("c1", arenaCursor{node: index.nodes[3], offset: 100}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.consumer("c2", arenaCursor{node: index.nodes[2], offset: 50}); err != nil {
		t.Fatal(err)
	}
	q.GC()

	expectArenaManagerFiles(t, q.am, 1)
	if id, offset := q.md.getHead(); id != 2 || offset != 50 {
		t.Errorf("expected slowest consumer at (2, 50), got (%d, %d)", id, offset)
	}
}

func TestArenaManagerGC_NoConsumers(t *testing.T) {
	q, _ := newArenaManagerTestQueue(t)
	q.GC()
	expectArenaManagerFiles(t, q.am, 0)
}

func TestArenaManagerGC_RetriesFailedRemoval(t *testing.T) {
	q, index := newArenaManagerTestQueue(t)
	if _, err := q.consumer("c1", arenaCursor{node: index.nodes[3]}); err != nil {
		t.Fatal(err)
	}

	// A nonempty directory at the first path forces os.Remove to fail while
	// still allowing GC to reclaim the next eligible arena.
	blocked := q.am.getArenaPath(0)
	if err := os.Remove(blocked); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(blocked, 0700); err != nil {
		t.Fatal(err)
	}
	child := q.am.getArenaPath(0) + "/blocker"
	if err := os.WriteFile(child, nil, 0600); err != nil {
		t.Fatal(err)
	}

	q.GC()
	if _, err := os.Stat(q.am.getArenaPath(1)); !os.IsNotExist(err) {
		t.Fatalf("expected GC to continue to arena 1, got %v", err)
	}
	if err := os.Remove(child); err != nil {
		t.Fatal(err)
	}
	q.GC()
	expectArenaManagerFiles(t, q.am, 2)
}

func TestArenaManagerEviction(t *testing.T) {
	q, index := newArenaManagerTestQueue(t)
	// With head and tail pinned, mapping arena 2 should evict arena 1.
	for _, id := range []int{0, testArenaTail, 1, 2} {
		if err := q.am.mapArena(index.nodes[id], q.head.node, q.tail.node); err != nil {
			t.Fatal(err)
		}
	}
	if count := len(q.am.mapped); count != 3 {
		t.Errorf("expected 3 mapped arenas, got %d", count)
	}
	if index.nodes[1].mapping != nil {
		t.Error("expected arena 1 to be evicted")
	}
	for _, id := range []int{0, 2, testArenaTail} {
		if index.nodes[id].mapping == nil {
			t.Errorf("expected arena %d to remain mapped", id)
		}
	}
}
