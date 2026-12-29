package bigqueue

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/grandecola/mmap"
)

const cArenaFileSuffix = "_arena.dat"

// arenaNode represents a file in queue order, even when it is not mapped.
// The ID is stable across restarts and is also used in the v1 metadata.
type arenaNode struct {
	id          int
	next        *arenaNode
	initialized bool // The file can be opened without allocating space.

	mapping   *mmap.File
	mappedIdx int // Valid only while mapping is non-nil.
}

type arenaCursor struct {
	node   *arenaNode
	offset int
}

// gcMetadata is the portion of the v1 metadata needed to persist the logical
// head before unlinking arena files.
type gcMetadata interface {
	putHead(aid, offset int)
	flush() error
}

func (c arenaCursor) before(other arenaCursor) bool {
	return c.node.id < other.node.id || (c.node == other.node && c.offset < other.offset)
}

// arenaIndex is used only during recovery. Consumer cursors must be in the
// contiguous suffix ending at the persisted tail. An earlier GC can leave
// holes among the older, already consumed files.
type arenaIndex struct {
	nodes         map[int]*arenaNode
	firstReadable int
}

// arenaManager owns the disk-ordered node list and its independent mmap cache.
// The queue lock protects both during normal operation.
type arenaManager struct {
	dir    string
	conf   *bqConfig
	first  *arenaNode
	mapped []*arenaNode
}

// newArenaManager rebuilds the node list without mapping message data. Files
// past the committed tail can be left by an interrupted write and will be
// reused if a later write reaches their IDs.
func newArenaManager(dir string, conf *bqConfig, tailID, tailOffset int) (*arenaManager, arenaIndex, error) {
	if tailID < 0 || tailOffset < 0 || tailOffset >= conf.arenaSize {
		return nil, arenaIndex{}, fmt.Errorf("invalid tail position (%d,%d)", tailID, tailOffset)
	}

	dir = filepath.Clean(dir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, arenaIndex{}, fmt.Errorf("reading arena directory: %w", err)
	}

	nodes := make(map[int]*arenaNode)
	ids := make([]int, 0, len(entries))
	for _, entry := range entries {
		prefix, ok := strings.CutSuffix(entry.Name(), cArenaFileSuffix)
		if !ok || entry.IsDir() {
			continue
		}
		id, err := strconv.Atoi(prefix)
		if err != nil || id < 0 || id > tailID || strconv.Itoa(id) != prefix {
			continue
		}
		// A zero-offset tail has no committed bytes. A killed writer may
		// already have created its file but not yet extended it.
		nodes[id] = &arenaNode{id: id, initialized: id != tailID || tailOffset != 0}
		ids = append(ids, id)
	}

	if nodes[tailID] == nil {
		if tailOffset != 0 {
			err := fmt.Errorf("missing arena %d for tail at offset %d: %w", tailID, tailOffset, os.ErrNotExist)
			return nil, arenaIndex{}, err
		}
		nodes[tailID] = &arenaNode{id: tailID}
		ids = append(ids, tailID)
	}

	slices.Sort(ids)
	firstReadable := tailID
	for i := len(ids) - 2; i >= 0 && ids[i] == firstReadable-1; i-- {
		firstReadable = ids[i]
	}

	for i := 1; i < len(ids); i++ {
		nodes[ids[i-1]].next = nodes[ids[i]]
	}

	manager := &arenaManager{dir: dir, conf: conf, first: nodes[ids[0]]}
	conf.Infof("initializing arena manager; dir=%s, tail_aid=%d", dir, tailID)
	return manager, arenaIndex{nodes: nodes, firstReadable: firstReadable}, nil
}

// getArenaPath returns the on-disk path of an arena by its stable v1 ID.
func (m *arenaManager) getArenaPath(aid int) string {
	return filepath.Join(m.dir, strconv.Itoa(aid)+cArenaFileSuffix)
}

// mapArena maps a node on demand, evicting one unprotected mapping when the
// configured limit is reached. Eviction preserves the node and the file.
func (m *arenaManager) mapArena(node, head, tail *arenaNode) error {
	if limit := m.conf.maxInMemArenas; limit > 0 && len(m.mapped) >= limit {
		m.conf.Infof("memory limit reached, evicting arenas; in_mem_arenas=%d, max_in_mem_arenas=%d",
			len(m.mapped), limit)
		// At most two distinct nodes are protected and a nonzero limit is at least three.
		for _, candidate := range m.mapped {
			if candidate == head || candidate == tail {
				continue
			}
			m.conf.Debugf("evicting arena from memory; aid=%d", candidate.id)
			if err := m.unloadArena(candidate); err != nil {
				m.conf.Errorf("failed to unload arena during eviction; aid=%d, error=%v", candidate.id, err)
				return err
			}
			break
		}
	}

	file := m.getArenaPath(node.id)
	m.conf.Debugf("opening arena file; aid=%d, path=%s", node.id, file)
	var err error
	if node.initialized {
		node.mapping, err = openArena(file, m.conf.arenaSize)
	} else {
		node.mapping, err = newArena(file, m.conf.arenaSize)
	}
	if err != nil {
		m.conf.Errorf("failed to load arena; aid=%d, error=%v", node.id, err)
		return err
	}

	node.initialized = true
	node.mappedIdx = len(m.mapped)
	m.mapped = append(m.mapped, node)
	return nil
}

// unloadArena removes the mapping from the cache only after a successful unmap.
func (m *arenaManager) unloadArena(node *arenaNode) error {
	if node.mapping == nil {
		return nil
	}
	m.conf.Debugf("unmapping arena; aid=%d", node.id)
	if err := node.mapping.Unmap(); err != nil {
		return fmt.Errorf("unmapping arena %d: %w", node.id, err)
	}

	last := len(m.mapped) - 1
	replacement := m.mapped[last]
	m.mapped[node.mappedIdx] = replacement
	replacement.mappedIdx = node.mappedIdx
	m.mapped[last] = nil
	m.mapped = m.mapped[:last]
	node.mapping = nil
	return nil
}

// reclaim syncs the new logical head before removing arena files. On a sync
// error, the caller's head stays updated in memory and no files are removed.
func (m *arenaManager) reclaim(head arenaCursor, md gcMetadata) {
	md.putHead(head.node.id, head.offset)
	if err := md.flush(); err != nil {
		m.conf.Warnf("failed to flush metadata after updating global head; error=%v", err)
		return
	}

	limitID := head.node.id - m.conf.maxArenasToKeep
	if limitID > 0 {
		m.conf.Infof("garbage collection started; min_head_aid=%d, limit_aid=%d", head.node.id, limitID)
		m.removeBefore(limitID)
	}
}

// removeBefore reclaims the existing prefix below limitID. The link refers to
// the field that owns the next candidate, so a failed removal can remain in
// the chain for the next GC while later eligible files are still reclaimed.
func (m *arenaManager) removeBefore(limitID int) {
	link := &m.first
	for *link != nil && (*link).id < limitID {
		node := *link
		if err := m.unloadArena(node); err != nil {
			m.conf.Errorf("failed to unmap arena during GC; aid=%d, error=%v", node.id, err)
			link = &node.next
			continue
		}
		file := m.getArenaPath(node.id)
		err := os.Remove(file)
		if err != nil && !os.IsNotExist(err) {
			m.conf.Errorf("failed to delete arena file; aid=%d, path=%s, error=%v", node.id, file, err)
			link = &node.next
			continue
		}
		if err == nil {
			m.conf.Infof("arena file deleted; aid=%d, path=%s", node.id, file)
		}
		*link = node.next
		node.next = nil
	}
}

func (m *arenaManager) flush() error {
	for _, node := range m.mapped {
		if err := node.mapping.Flush(syscall.MS_SYNC); err != nil {
			return fmt.Errorf("flushing arena %d: %w", node.id, err)
		}
	}
	return nil
}

func (m *arenaManager) close() error {
	var retErr error
	for len(m.mapped) != 0 {
		last := len(m.mapped) - 1
		node := m.mapped[last]
		if err := m.unloadArena(node); err != nil {
			retErr = err
			m.mapped[last] = nil
			m.mapped = m.mapped[:last]
		}
	}
	return retErr
}
