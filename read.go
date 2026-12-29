package bigqueue

import (
	"errors"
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

func (q *MmapQueue) isEmpty(base int64) bool {
	q.lock.Lock()
	defer q.lock.Unlock()

	return q.isEmptyNoLock(base)
}

func (q *MmapQueue) isEmptyNoLock(base int64) bool {
	headAid, headOffset := q.md.getConsumerHead(base)
	tailAid, tailOffset := q.md.getTail()
	return headAid == tailAid && headOffset == tailOffset
}

// BacklogBytes returns the number of bytes in the queue that have not yet been
// consumed by the default consumer. The value includes the 8-byte length prefix
// stored before each message payload. Returns ErrInvalidQueueState if the queue
// metadata is inconsistent (tail behind head).
func (q *MmapQueue) BacklogBytes() (int64, error) {
	return q.backlogBytes(q.dc)
}

func (q *MmapQueue) backlogBytes(base int64) (int64, error) {
	q.lock.Lock()
	defer q.lock.Unlock()

	return q.backlogBytesNoLock(base)
}

func (q *MmapQueue) backlogBytesNoLock(base int64) (int64, error) {
	headAid, headOffset := q.md.getConsumerHead(base)
	tailAid, tailOffset := q.md.getTail()

	n := int64(tailAid-headAid)*int64(q.conf.arenaSize) + int64(tailOffset-headOffset)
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

func (q *MmapQueue) dequeue(base int64) ([]byte, error) {
	q.lock.Lock()
	defer q.lock.Unlock()

	if err := q.dequeueReader(&q.br, base); err != nil {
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

func (q *MmapQueue) dequeueWithTag(base int64) ([]byte, []byte, error) {
	q.lock.Lock()
	defer q.lock.Unlock()

	if err := q.dequeueReader(&q.br, base); err != nil {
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

func (q *MmapQueue) dequeueString(base int64) (string, error) {
	q.lock.Lock()
	defer q.lock.Unlock()

	if err := q.dequeueReader(&q.sr, base); err != nil {
		q.sr.sb.Reset()
		return "", err
	}
	r := q.sr.sb.String()
	q.sr.sb.Reset()
	return r, nil
}

// dequeueReader reads one record and advances the consumer only after the read
// succeeds. The caller must hold q.lock so the tail stays stable while reading.
func (q *MmapQueue) dequeueReader(r reader, base int64) error {
	aid, offset := q.md.getConsumerHead(base)
	tailAid, tailOffset := q.md.getTail()
	arenaSize := q.conf.arenaSize
	if aid < 0 || offset < 0 || offset >= arenaSize || tailOffset < 0 || tailOffset >= arenaSize ||
		tailAid < aid || (tailAid == aid && tailOffset < offset) {
		return ErrInvalidQueueState
	}
	if aid == tailAid && offset == tailOffset {
		return ErrEmptyQueue
	}

	aid, offset, length, err := q.readLength(aid, offset, tailAid, tailOffset)
	if err != nil {
		return err
	}

	// Compare the payload end with the tail before growing the reader. Work in
	// arena-relative coordinates so a large arena distance cannot overflow.
	payloadEnd := uint64(offset) + uint64(length)
	endArenaDelta := payloadEnd / uint64(arenaSize)
	tailArenaDelta := uint64(tailAid - aid)
	if endArenaDelta > tailArenaDelta ||
		(endArenaDelta == tailArenaDelta && payloadEnd%uint64(arenaSize) > uint64(tailOffset)) {
		return ErrInvalidMessageLength
	}

	// read message
	r.grow(length)
	aid, offset, err = q.readBytes(r, aid, offset, length)
	if err != nil {
		return err
	}

	// update head
	q.md.putConsumerHead(base, aid, offset)
	q.incrMutOps()

	return nil
}

// readLength reads a record's length prefix and returns the payload position
// and size. The caller must pass valid cursors in head-to-tail order.
func (q *MmapQueue) readLength(aid, offset, tailAid, tailOffset int) (int, int, int, error) {
	// Writers pad the end of an arena when the full prefix will not fit.
	if q.conf.arenaSize-offset < cInt64Size {
		if aid == tailAid {
			return 0, 0, 0, ErrInvalidMessageLength
		}
		aid, offset = aid+1, 0
	}
	if aid == tailAid && tailOffset-offset < cInt64Size {
		return 0, 0, 0, ErrInvalidMessageLength
	}

	// read length
	aa, err := q.am.loadOrGetArena(aid)
	if err != nil {
		return 0, 0, 0, err
	}
	rawLength := aa.ReadUint64At(int64(offset))
	// Check the ceiling before converting the length to a platform-sized int.
	if rawLength > cMaxMessageSize {
		return 0, 0, 0, ErrInvalidMessageLength
	}
	length := int(rawLength)

	// update offset, if offset is equal to arena size,
	// reset arena to next aid and offset to 0
	offset += cInt64Size
	if offset == q.conf.arenaSize {
		aid, offset = aid+1, 0
	}

	return aid, offset, length, nil
}

// readBytes reads length bytes from arena aid starting at offset.
func (q *MmapQueue) readBytes(r reader, aid, offset, length int) (int, int, error) {
	for counter := 0; counter < length; {
		aa, err := q.am.loadOrGetArena(aid)
		if err != nil {
			return 0, 0, err
		}

		bytesRead := r.readFrom(aa, offset, counter)
		counter += bytesRead
		offset += bytesRead

		// if offset is equal to arena size, reset arena to next aid and offset to 0.
		if offset == q.conf.arenaSize {
			aid, offset = aid+1, 0
		}
	}

	return aid, offset, nil
}
