package storage

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
)

const (
	// batchWait is how long a save waits for others of its run, so that they go in one request.
	// Without it a run's files, which are saved within a millisecond or two of each other, would mostly
	// wait for the first one's request instead.
	batchWait = time.Millisecond
	// The service takes at most 100 rows and 4 MiB in a batch; the rest of the 4 MiB is headers.
	maxBatchRows  = 100
	maxBatchBytes = 3 << 20

	// maxTableSaves is how many save requests a process has under way at once, and maxRangeSaves how many
	// of them in one key range (keyRange). The others wait, and share requests with what comes after
	// them. A stall is often of a few ranges: with one limit for all, their requests would soon hold every
	// slot, and hold up all the others.
	maxTableSaves = 128
	maxRangeSaves = 16
	// maxQueuedBytes is how much the queue holds, sent or not. A save past it goes to blob storage.
	maxQueuedBytes = 32 << 20
)

var errTableBusy = errors.New("the table is stalled")

// rowOp is one save of a row.
type rowOp struct {
	ctx    context.Context // the save is dropped if this ends before it is sent
	key    rowKey
	entity []byte
	queued time.Time
	done   chan struct{} // closed once err is set, and every earlier save of the path has ended
	err    error

	// Guarded by rowQueue.mu.
	unwatch func() bool // stops drop from being called when ctx ends
	taken   bool        // off the queue, to be sent
	dropped bool        // ended before that
}

func newSave(ctx context.Context, key rowKey, data []byte, saved time.Time) *rowOp {
	return &rowOp{ctx: ctx, key: key, entity: encodeRow(key, data, saved), queued: time.Now(), done: make(chan struct{})}
}

// rowQueue sends each run's saves in batches, one request at a time and in the order they came. Two
// saves of one path therefore take effect in that order.
type rowQueue struct {
	table rowTable
	pace  *pace
	slots chan struct{}         // held by each save request
	in    map[string]*saveRange // by key range; not changed after newRowQueue

	mu    sync.Mutex
	runs  map[string][]*rowOp // by partition; an entry, even an empty one, has a goroutine in send
	last  map[rowKey]*rowOp   // the last save made of each path, until it ends
	bytes int                 // of the entities of saves that have not ended
}

// saveRange is the save requests of one key range.
type saveRange struct {
	slots chan struct{}
	moved atomic.Int64 // when one last ended, or was sent with no other under way, in Unix nanoseconds
}

func newRowQueue(table rowTable, p *pace) *rowQueue {
	q := &rowQueue{
		table: table, pace: p, slots: make(chan struct{}, maxTableSaves), in: map[string]*saveRange{},
		runs: map[string][]*rowOp{}, last: map[rowKey]*rowOp{},
	}
	for i := range shards {
		q.in[fmt.Sprintf("%x", i)] = &saveRange{slots: make(chan struct{}, maxRangeSaves)}
	}
	return q
}

// stalled reports a key range that has all its save requests under way and has answered none for a
// while. A save would only wait there.
func (q *rowQueue) stalled(r *saveRange) bool {
	return len(r.slots) == maxRangeSaves && time.Since(time.Unix(0, r.moved.Load())) > q.pace.patience()
}

func (q *rowQueue) add(op *rowOp) {
	stalled := q.stalled(q.in[keyRange(op.key.partition)])
	q.mu.Lock()
	if stalled || q.bytes+len(op.entity) > maxQueuedBytes {
		q.mu.Unlock()
		op.entity, op.err = nil, errTableBusy
		close(op.done)
		return
	}
	ops, sending := q.runs[op.key.partition]
	q.runs[op.key.partition] = append(ops, op)
	earlier := closed
	if last := q.last[op.key]; last != nil {
		earlier = last.done
	}
	q.last[op.key] = op
	q.bytes += len(op.entity)
	op.unwatch = context.AfterFunc(op.ctx, func() {
		<-earlier
		q.drop(op)
	})
	q.mu.Unlock()
	if !sending {
		go q.send(op.key.partition)
	}
}

// drop ends a save that nobody needs any more, unless it is being sent: the next save of its path must
// not wait for its turn, which can take as long as a stall. Its place in the queue stays, for the pace.
func (q *rowQueue) drop(op *rowOp) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !op.taken && !op.dropped {
		op.dropped = true
		q.end(op, op.ctx.Err())
	}
}

// finish ends a save whose turn has come.
func (q *rowQueue) finish(op *rowOp, err error) {
	q.pace.add(time.Now(), time.Since(op.queued))
	q.mu.Lock()
	defer q.mu.Unlock()
	op.unwatch()
	q.end(op, err)
}

// end needs q.mu.
func (q *rowQueue) end(op *rowOp, err error) {
	if q.last[op.key] == op {
		delete(q.last, op.key)
	}
	q.bytes -= len(op.entity)
	op.entity, op.err = nil, err
	close(op.done)
}

// underWay returns a channel that closes when every save made of a path so far has ended, or nil if
// they have.
func (q *rowQueue) underWay(key rowKey) <-chan struct{} {
	q.mu.Lock()
	defer q.mu.Unlock()
	if op := q.last[key]; op != nil {
		return op.done
	}
	return nil
}

func (q *rowQueue) send(partition string) {
	in := q.in[keyRange(partition)]
	for q.more(partition) {
		// The slot comes before the batch, so that what is saved while this waits goes with it.
		in.slots <- struct{}{}
		if len(in.slots) == 1 {
			in.moved.Store(time.Now().UnixNano())
		}
		q.slots <- struct{}{}
		if ops := q.next(partition); len(ops) > 0 {
			q.sendSaves(ops)
			in.moved.Store(time.Now().UnixNano())
		}
		<-q.slots
		<-in.slots
	}
}

// more waits out batchWait for the run's first save, or reports false when the run has nothing left.
func (q *rowQueue) more(partition string) bool {
	q.mu.Lock()
	ops := q.runs[partition]
	if len(ops) == 0 {
		delete(q.runs, partition)
		q.mu.Unlock()
		return false
	}
	q.mu.Unlock()
	time.Sleep(batchWait - time.Since(ops[0].queued))
	return true
}

// next takes the saves of the run's next request off the queue, as many as fit in one batch. One that
// was dropped counts for the pace: its caller stopped waiting because its turn came late.
func (q *rowQueue) next(partition string) (batch []*rowOp) {
	q.mu.Lock()
	defer q.mu.Unlock()
	ops, n, bytes, rows := q.runs[partition], 0, 0, map[string]bool{}
	for ; n < len(ops) && len(batch) < maxBatchRows; n++ {
		op := ops[n]
		// A batch may name a row once. The save of a row that is in it already stays queued even if it was
		// given up: it may not end before the earlier one.
		if !op.dropped && rows[op.key.row] {
			break
		}
		if !op.dropped && op.ctx.Err() != nil {
			op.dropped = true
			q.end(op, op.ctx.Err())
		}
		if op.dropped {
			q.pace.add(time.Now(), time.Since(op.queued))
			continue
		}
		if len(batch) > 0 && bytes+len(op.entity) > maxBatchBytes {
			break
		}
		rows[op.key.row] = true
		bytes += len(op.entity)
		op.taken = true
		batch = append(batch, op)
	}
	q.runs[partition] = append([]*rowOp(nil), ops[n:]...)
	return batch
}

func (q *rowQueue) sendSaves(ops []*rowOp) {
	// Not an op's own context: the request serves several callers.
	ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
	defer cancel()
	entities := make([][]byte, len(ops))
	for i, op := range ops {
		entities[i] = op.entity
	}
	err := q.table.save(ctx, entities)
	if len(ops) > 1 && refused(err) {
		// The service takes a batch whole or not at all, so one bad row must not fail the others.
		for i, op := range ops {
			q.finish(op, q.table.save(ctx, entities[i:i+1]))
		}
		return
	}
	for _, op := range ops {
		q.finish(op, err)
	}
}

// refused reports an answer that another try of the same request would get again.
func refused(err error) bool {
	var re *azcore.ResponseError
	return errors.As(err, &re) && re.StatusCode >= 400 && re.StatusCode < 500 &&
		re.StatusCode != http.StatusRequestTimeout && re.StatusCode != http.StatusTooManyRequests
}
