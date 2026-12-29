package bigqueue

// Consumer is a bigqueue consumer that allows reading data from bigqueue.
type Consumer struct {
	mq *MmapQueue
	*consumerState
}

// consumerState is shared by all handles for a single persisted consumer.
// Its cursor is protected by the owning queue's lock.
type consumerState struct {
	base     int64 // record offset in the v1 metadata file
	position arenaCursor
}

// IsEmpty returns true when queue is empty for the consumer.
func (c *Consumer) IsEmpty() bool {
	return c.mq.isEmpty(c.consumerState)
}

// BacklogBytes returns the byte distance from this consumer to the tail,
// including length prefixes, stored tags, and arena padding. It returns
// ErrInvalidQueueState if the tail is behind the consumer.
func (c *Consumer) BacklogBytes() (int64, error) {
	return c.mq.backlogBytes(c.consumerState)
}

// Dequeue removes an element from the queue and returns it.
func (c *Consumer) Dequeue() ([]byte, error) {
	return c.mq.dequeue(c.consumerState)
}

// DequeueWithTag removes an element from the queue and returns the message and its
// tag ([]byte). The message was expected to be enqueued via EnqueueWithTag.
func (c *Consumer) DequeueWithTag() ([]byte, []byte, error) {
	return c.mq.dequeueWithTag(c.consumerState)
}

// DequeueString removes a string element from the queue and returns it.
func (c *Consumer) DequeueString() (string, error) {
	return c.mq.dequeueString(c.consumerState)
}
