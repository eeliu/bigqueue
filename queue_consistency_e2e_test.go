package bigqueue_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/grandecola/bigqueue"
)

func TestQueueE2EConsistency(t *testing.T) {
	t.Parallel()

	for _, scenario := range []struct {
		name    string
		writers int
	}{
		{name: "single_writer_multiple_readers", writers: 1},
		{name: "multiple_writers_multiple_readers", writers: 3},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()
			checkQueueE2EConsistency(t, scenario.writers)
		})
	}
}

type e2eReader struct {
	name    string
	dequeue func() (string, error)
}

type e2eMessagePosition struct {
	writer   int
	sequence int
}

type e2eResult struct {
	name     string
	messages []string // Unset for a writer result.
	err      error
}

func checkQueueE2EConsistency(t *testing.T, writerCount int) {
	t.Helper()

	const messagesPerWriter = 128
	const arenasToKeep = 4
	const initialArena = "0_arena.dat"
	dir := t.TempDir()
	// One system page is the smallest arena size supported by SetArenaSize.
	arenaSize := os.Getpagesize()
	options := []bigqueue.Option{
		bigqueue.SetArenaSize(arenaSize),
		bigqueue.SetMaxInMemArenas(3),
		bigqueue.SetMaxArenasToKeep(arenasToKeep),
		bigqueue.SetPeriodicFlushOps(0),
		bigqueue.SetPeriodicFlushDuration(0),
	}
	queue := openE2EQueue(t, dir, options)
	readers := openE2EReaders(t, queue)
	initialArenas := listE2EArenas(t, dir)
	if !slices.Equal(initialArenas, []string{initialArena}) {
		t.Fatalf("expected only %s before the first write, found %v", initialArena, initialArenas)
	}

	// Use distinct records that regularly cross an arena boundary.
	batches := make([][]string, writerCount)
	total := writerCount * messagesPerWriter
	expected := make(map[string]e2eMessagePosition, total)
	for writer := range batches {
		batches[writer] = make([]string, messagesPerWriter)
		for sequence := range batches[writer] {
			message := fmt.Sprintf("%d/%d:%s", writer, sequence, strings.Repeat("x", arenaSize/2+sequence%31))
			batches[writer][sequence] = message
			expected[message] = e2eMessagePosition{writer: writer, sequence: sequence}
		}
	}
	results := exerciseE2EQueue(t, queue, batches, readers, total, func() {
		arenas := listE2EArenas(t, dir)
		if len(arenas) < 3 || arenas[0] != initialArena {
			t.Fatalf("expected the initial arena and at least 2 new arenas during writes, found %v", arenas)
		}
		t.Logf("arena allocation during writes (%d bytes per arena): initial %v, newly created %v",
			arenaSize, initialArenas, arenas[1:])
	})

	var globalOrder []string
	for _, result := range results {
		nextSequence := make([]int, writerCount)
		for index, message := range result.messages {
			position, ok := expected[message]
			if !ok {
				t.Fatalf("%s: received an unexpected payload at index %d", result.name, index)
			}
			want := nextSequence[position.writer]
			if position.sequence != want {
				t.Fatalf("%s: writer %d at index %d got sequence %d, want %d",
					result.name, position.writer, index, position.sequence, want)
			}
			nextSequence[position.writer]++
		}
		for writer, count := range nextSequence {
			if count != messagesPerWriter {
				t.Fatalf("%s: read %d of %d records from writer %d", result.name, count, messagesPerWriter, writer)
			}
		}
		// Producers interleave nondeterministically. Every reader must still
		// observe the same order that the queue chose.
		if globalOrder == nil {
			globalOrder = result.messages
		} else if !slices.Equal(globalOrder, result.messages) {
			t.Fatalf("%s: observed a different global message order", result.name)
		}
	}

	queue.GC()
	arenas := listE2EArenas(t, dir)
	if len(arenas) < arenasToKeep {
		t.Fatalf("expected multiple arena files on disk after GC, found %v", arenas)
	}
	if _, err := os.Stat(filepath.Join(dir, initialArena)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected GC to reclaim arena 0 after all readers finished, got %v", err)
	}
	t.Logf("%d writers, %d readers, %d records per reader, %d arena files retained after GC",
		writerCount, len(readers), total, len(arenas))

	if err := queue.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := queue.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openE2EQueue(t, dir, options)
	for _, reader := range openE2EReaders(t, reopened) {
		if _, err := reader.dequeue(); !errors.Is(err, bigqueue.ErrEmptyQueue) {
			t.Fatalf("%s: expected an empty queue after reopening, got %v", reader.name, err)
		}
	}
}

func listE2EArenas(t *testing.T, dir string) []string {
	t.Helper()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	arenas := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.Type().IsRegular() && strings.HasSuffix(entry.Name(), "_arena.dat") {
			arenas = append(arenas, entry.Name())
		}
	}
	return arenas
}

func openE2EQueue(t *testing.T, dir string, options []bigqueue.Option) *bigqueue.MmapQueue {
	t.Helper()

	queue, err := bigqueue.NewMmapQueue(dir, options...)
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

func openE2EReaders(t *testing.T, queue *bigqueue.MmapQueue) []e2eReader {
	t.Helper()

	names := []string{"reader-a", "reader-b"}
	readers := make([]e2eReader, 0, len(names)+1)
	readers = append(readers, e2eReader{name: "default", dequeue: queue.DequeueString})
	for _, name := range names {
		consumer, err := queue.NewConsumer(name)
		if err != nil {
			t.Fatal(err)
		}
		readers = append(readers, e2eReader{name: name, dequeue: consumer.DequeueString})
	}
	return readers
}

func exerciseE2EQueue(
	t *testing.T, queue *bigqueue.MmapQueue, batches [][]string, readers []e2eReader, total int,
	inspectArenas func(),
) []e2eResult {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	workerCount := len(batches) + len(readers)
	checkpointReady := make(chan struct{}, workerCount)
	resume := make(chan struct{})
	writesDone := make(chan struct{})
	outcomes := make(chan e2eResult, workerCount)

	var workers, writers sync.WaitGroup
	workers.Add(workerCount + 1)
	writers.Add(len(batches))
	defer func() {
		cancel()
		workers.Wait()
	}()

	for writer, messages := range batches {
		go func() {
			defer workers.Done()
			defer writers.Done()
			err := publishE2EMessages(ctx, queue, messages, checkpointReady, resume)
			outcomes <- e2eResult{name: fmt.Sprintf("writer-%d", writer), err: err}
		}()
	}
	go func() {
		defer workers.Done()
		writers.Wait()
		close(writesDone)
	}()
	for _, reader := range readers {
		go func() {
			defer workers.Done()
			messages, err := collectE2EMessages(ctx, reader, total, checkpointReady, resume, writesDone)
			outcomes <- e2eResult{name: reader.name, messages: messages, err: err}
		}()
	}

	// The initial write batches span several arenas. Readers pause after one
	// record so their cursors pin the first arena while the test lists the files.
	for range workerCount {
		select {
		case <-checkpointReady:
		case result := <-outcomes:
			t.Fatalf("%s stopped before the arena allocation checkpoint: %v", result.name, result.err)
		case <-ctx.Done():
			t.Fatalf("waiting for the arena allocation checkpoint: %v", ctx.Err())
		}
	}
	inspectArenas()
	close(resume)

	results := make([]e2eResult, 0, len(readers))
	for range workerCount {
		select {
		case result := <-outcomes:
			if result.err != nil {
				t.Fatalf("%s: %v", result.name, result.err)
			}
			if result.messages != nil {
				results = append(results, result)
			}
		case <-ctx.Done():
			t.Fatalf("waiting for all workers to finish: %v", ctx.Err())
		}
	}
	return results
}

func publishE2EMessages(
	ctx context.Context, queue *bigqueue.MmapQueue, messages []string,
	checkpointReady chan<- struct{}, resume <-chan struct{},
) error {
	const checkpointRecords = 8
	for index, message := range messages {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := queue.EnqueueString(message); err != nil {
			return fmt.Errorf("enqueue record %d: %w", index, err)
		}
		if index+1 == checkpointRecords {
			if err := waitAtE2ECheckpoint(ctx, checkpointReady, resume); err != nil {
				return err
			}
		}
	}
	return nil
}

func collectE2EMessages(
	ctx context.Context, reader e2eReader, total int,
	checkpointReady chan<- struct{}, resume, writesDone <-chan struct{},
) ([]string, error) {
	messages := make([]string, 0, total)
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	tailIsFinal := false
	for len(messages) < total {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		message, err := reader.dequeue()
		switch {
		case err == nil:
			messages = append(messages, message)
			if len(messages) == 1 {
				if err := waitAtE2ECheckpoint(ctx, checkpointReady, resume); err != nil {
					return nil, err
				}
			}
		case errors.Is(err, bigqueue.ErrEmptyQueue):
			if tailIsFinal {
				return nil, fmt.Errorf("queue emptied after %d of %d records", len(messages), total)
			}
			// Retry after writesDone in case the last write raced with the empty check.
			select {
			case <-writesDone:
				tailIsFinal = true
			case <-poll.C:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		default:
			return nil, fmt.Errorf("dequeue record %d: %w", len(messages), err)
		}
	}
	select {
	case <-writesDone:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	_, err := reader.dequeue()
	if err == nil {
		return nil, errors.New("received an extra record after all writes completed")
	}
	if !errors.Is(err, bigqueue.ErrEmptyQueue) {
		return nil, fmt.Errorf("checking the final cursor: %w", err)
	}
	return messages, nil
}

func waitAtE2ECheckpoint(ctx context.Context, ready chan<- struct{}, resume <-chan struct{}) error {
	ready <- struct{}{}
	select {
	case <-resume:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
