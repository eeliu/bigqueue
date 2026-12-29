package bigqueue

import (
	"errors"
	"os"
)

var (
	// ErrEmptyQueue is returned when dequeue is performed on an empty queue.
	ErrEmptyQueue = errors.New("queue is empty")
	// ErrInvalidMessageLength is returned when a record exceeds the queue tail
	// or its encoded length exceeds the supported record size.
	ErrInvalidMessageLength = errors.New("bigqueue: invalid message length")
)

// IsEmpty returns true when queue is empty for the default consumer.
func (q *MmapQueue) IsEmpty() bool {
	return q.isEmpty(q.dc)
}

func (q *MmapQueue) isEmpty(state *consumerState) bool {
	q.lock.Lock()
	defer q.lock.Unlock()

	return state.position == q.tail
}

// BacklogBytes returns the byte distance from the default consumer to the tail.
// It includes the 8-byte length prefixes, stored tags, and arena padding.
// It returns ErrInvalidQueueState if the tail is behind the consumer.
func (q *MmapQueue) BacklogBytes() (int64, error) {
	return q.backlogBytes(q.dc)
}

func (q *MmapQueue) backlogBytes(state *consumerState) (int64, error) {
	q.lock.Lock()
	defer q.lock.Unlock()

	head, tail := state.position, q.tail
	n := int64(tail.node.id-head.node.id)*int64(q.conf.arenaSize) + int64(tail.offset-head.offset)
	if n < 0 {
		return 0, ErrInvalidQueueState
	}
	return n, nil
}

// Dequeue removes an element from the queue and returns it.
// This function uses the default consumer to consume from the queue.
func (q *MmapQueue) Dequeue() ([]byte, error) {
	return q.dequeue(q.dc)
}

func (q *MmapQueue) dequeue(state *consumerState) ([]byte, error) {
	q.lock.Lock()
	defer q.lock.Unlock()

	if err := q.dequeueReader(&q.br, state); err != nil {
		q.br.b = nil
		return nil, err
	}
	r := q.br.b
	q.br.b = nil
	return r, nil
}

// DequeueWithTag removes an element from the queue and returns the message and its
// tag ([]byte). The message was expected to be enqueued via EnqueueWithTag.
// This function uses the default consumer to consume from the queue.
func (q *MmapQueue) DequeueWithTag() ([]byte, []byte, error) {
	return q.dequeueWithTag(q.dc)
}

func (q *MmapQueue) dequeueWithTag(state *consumerState) ([]byte, []byte, error) {
	q.lock.Lock()
	defer q.lock.Unlock()

	if err := q.dequeueReader(&q.br, state); err != nil {
		q.br.b = nil
		return nil, nil, err
	}
	r := q.br.b
	q.br.b = nil

	if len(r) < cTagLengthSize {
		return nil, nil, ErrInvalidTaggedMessage
	}
	tagEnd := cTagLengthSize + int(r[0])
	if len(r) < tagEnd {
		return nil, nil, ErrInvalidTaggedMessage
	}
	tag := r[cTagLengthSize:tagEnd]
	data := r[tagEnd:]
	return data, tag, nil
}

// DequeueString removes a string element from the queue and returns it.
// This function uses the default consumer to consume from the queue.
func (q *MmapQueue) DequeueString() (string, error) {
	return q.dequeueString(q.dc)
}

func (q *MmapQueue) dequeueString(state *consumerState) (string, error) {
	q.lock.Lock()
	defer q.lock.Unlock()

	if err := q.dequeueReader(&q.sr, state); err != nil {
		q.sr.sb.Reset()
		return "", err
	}
	r := q.sr.sb.String()
	q.sr.sb.Reset()
	return r, nil
}

// dequeueReader reads a whole record before advancing the shared consumer
// cursor and its v1 metadata. The caller holds the queue lock.
func (q *MmapQueue) dequeueReader(r reader, state *consumerState) error {
	if q.closed {
		return os.ErrClosed
	}
	if q.tail.before(state.position) {
		return ErrInvalidQueueState
	}
	if state.position == q.tail {
		return ErrEmptyQueue
	}

	position, length, err := q.readLength(state.position)
	if err != nil {
		return err
	}
	if length > cMaxMessageSize || !q.canRead(position, length) {
		return ErrInvalidMessageLength
	}

	r.grow(int(length))
	position, err = q.readBytes(r, position, int(length))
	if err != nil {
		return err
	}

	q.md.putConsumerHead(state.base, position.node.id, position.offset)
	state.position = position
	q.incrMutOps()
	return nil
}

// canRead checks the committed boundary before allocating a payload buffer.
// Complete arena sizes make this check possible without walking the node list.
func (q *MmapQueue) canRead(position arenaCursor, length uint64) bool {
	if position.node == nil || position.node.id > q.tail.node.id {
		return false
	}
	end := uint64(position.offset) + length
	arenaSize := uint64(q.conf.arenaSize)
	endArena := end / arenaSize
	tailDistance := uint64(q.tail.node.id - position.node.id)
	return endArena < tailDistance || (endArena == tailDistance && end%arenaSize <= uint64(q.tail.offset))
}

// readLength skips any padding left at the end of an arena. The v1 format
// always keeps the entire length prefix in a single arena.
func (q *MmapQueue) readLength(position arenaCursor) (arenaCursor, uint64, error) {
	if q.conf.arenaSize-position.offset < cInt64Size {
		position = arenaCursor{node: position.node.next}
	}
	if !q.canRead(position, cInt64Size) {
		return arenaCursor{}, 0, ErrInvalidMessageLength
	}

	aa, err := q.getArena(position.node)
	if err != nil {
		return arenaCursor{}, 0, err
	}
	length := aa.ReadUint64At(int64(position.offset))
	position.offset += cInt64Size
	if position.offset == q.conf.arenaSize {
		position = arenaCursor{node: position.node.next}
	}
	return position, length, nil
}

// readBytes follows the node chain over a payload already checked against the
// committed tail. It does not need to map an empty logical tail.
func (q *MmapQueue) readBytes(r reader, position arenaCursor, length int) (arenaCursor, error) {
	for copied := 0; copied < length; {
		aa, err := q.getArena(position.node)
		if err != nil {
			return arenaCursor{}, err
		}

		bytesRead := r.readFrom(aa, position.offset, copied)
		copied += bytesRead
		position.offset += bytesRead
		if position.offset == q.conf.arenaSize {
			position = arenaCursor{node: position.node.next}
		}
	}
	return position, nil
}
