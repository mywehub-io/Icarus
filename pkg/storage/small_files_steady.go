package storage

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
)

const (
	// maxAsks is the most requests steadyTable makes for one call, and openAsks how many of them it
	// keeps waiting for.
	maxAsks  = 5
	openAsks = 2
	// maxRangeReads is how many reads and removals a process has under way in one key range. The others
	// wait, so that a range that hangs leaves connections for the rest.
	maxRangeReads = 24
	// lingerFor is how long a request nobody waits for any more may still take. To cancel it closes its
	// connection, and a new one costs more than the answer: in a process that is short of CPU, that
	// alone would keep every later request slow.
	lingerFor = time.Second
)

// steadyTable is a rowTable whose reads, and removals of one version of a row, do not wait for a
// request that hangs.
//
// While the service moves a key range, requests it already has can hang for seconds and the next ones
// are answered at once. So a request without an answer is made again after pace.patience, then after
// twice that, and so on. The first answer counts, and all but the last two requests are given up.
//
// That is safe only for what can be done twice, and late. A save cannot: one that hangs can still land,
// on top of a later one.
type steadyTable struct {
	rowTable
	pace *pace
	in   map[string]*readRange // by key range; not changed after newSteadyTable
}

// readRange is the reads and removals of one key range.
type readRange struct {
	slots chan struct{}

	mu         sync.Mutex
	unanswered int       // requests made since one was last answered
	first      time.Time // when the first of them was made
	last       time.Time // and the last
}

// asked counts a request. If the last one before it was made longer ago than recent, that count says
// nothing about the range now, and a new one starts.
func (r *readRange) asked(recent time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if now.Sub(r.last) >= recent {
		r.unanswered = 0
	}
	if r.unanswered == 0 {
		r.first = now
	}
	r.last = now
	r.unanswered++
}

func (r *readRange) answered() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unanswered = 0
}

// silent reports that a key range has just left several requests without an answer for as long as a
// caller would wait for one (limit). Who only wants to know whether there is a row need not wait that
// long again.
func (t *steadyTable) silent(key rowKey) bool {
	r, now := t.in[keyRange(key.partition)], time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.unanswered >= 3 && now.Sub(r.first) > t.limit() && now.Sub(r.last) < t.limit()
}

// limit is how long a caller waits to hear what the table holds when it already has an answer from blob
// storage: long enough for a second and a third request.
func (t *steadyTable) limit() time.Duration { return 4 * t.pace.patience() }

func newSteadyTable(table rowTable, p *pace) *steadyTable {
	t := &steadyTable{rowTable: table, pace: p, in: map[string]*readRange{}}
	for i := range shards {
		t.in[fmt.Sprintf("%x", i)] = &readRange{slots: make(chan struct{}, maxRangeReads)}
	}
	return t
}

func (t *steadyTable) get(ctx context.Context, key rowKey) (*fileRow, error) {
	return askAgain(ctx, t, key, func(ctx context.Context) (*fileRow, error) { return t.rowTable.get(ctx, key) })
}

func (t *steadyTable) remove(ctx context.Context, key rowKey, etag azcore.ETag) error {
	if etag == azcore.ETagAny {
		return t.rowTable.remove(ctx, key, etag) // late, it could remove a later save
	}
	_, err := askAgain(ctx, t, key, func(ctx context.Context) (struct{}, error) { return struct{}{}, t.rowTable.remove(ctx, key, etag) })
	return err
}

// askAgain calls ask as steadyTable describes. An error ends the wait only when no request is left
// that may still be answered.
func askAgain[T any](ctx context.Context, t *steadyTable, key rowKey, ask func(context.Context) (T, error)) (T, error) {
	type answer struct {
		value T
		err   error
		given bool // up
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		none    T
		failure error
		in      = t.in[keyRange(key.partition)]
		answers = make(chan answer, maxAsks)
		giveUp  []context.CancelFunc
	)
	start := func() {
		one, end := context.WithCancel(ctx)
		giveUp = append(giveUp, end)
		if n := len(giveUp) - openAsks; n > 0 {
			giveUp[n-1]()
		}
		go func() {
			defer end()
			began := time.Now()
			in.asked(t.limit())
			select {
			case in.slots <- struct{}{}:
				defer func() { <-in.slots }()
			case <-one.Done():
				answers <- answer{err: one.Err(), given: true}
				return
			}
			if one.Err() != nil {
				answers <- answer{err: one.Err(), given: true}
				return
			}
			late, done := linger(one)
			defer done()
			v, err := ask(late)
			if late.Err() == nil {
				in.answered()
				t.pace.add(time.Now(), time.Since(began))
			}
			answers <- answer{value: v, err: err, given: late.Err() != nil}
		}()
	}
	start()
	again := t.pace.patience()
	timer := time.NewTimer(again)
	defer timer.Stop()
	for waiting := 1; ; {
		select {
		case a := <-answers:
			if a.err == nil || errors.Is(a.err, errRowChanged) {
				return a.value, a.err
			}
			if !a.given {
				failure = a.err
			}
			if waiting--; waiting == 0 {
				if failure == nil {
					failure = a.err
				}
				return none, failure
			}
		case <-ctx.Done():
			return none, ctx.Err()
		case <-timer.C:
			if len(giveUp) < maxAsks {
				start()
				waiting++
				again *= 2
				timer.Reset(again)
			}
		}
	}
}

// linger returns a context for a request that may go on for lingerFor after ctx ends. done frees it.
func linger(ctx context.Context) (late context.Context, done context.CancelFunc) {
	late, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		timer := time.AfterFunc(lingerFor, cancel)
		context.AfterFunc(late, func() { timer.Stop() })
	})
	return late, func() { stop(); cancel() }
}

const (
	paceOf     = 64               // how many of the last requests pace goes by
	paceFor    = 10 * time.Second // and how long each counts
	paceLeast  = 16               // with fewer than this, it takes them to be quick
	paceFactor = 3
	paceMost   = 2 * time.Second
)

// pace says how long to wait before a second request is worth making.
//
// That is fallbackAfter as long as most requests are quick: then one that is not has met a stall, and
// another may do better. When most are slow, the process is short of CPU or the whole service is slow.
// A second request for each would double the work and keep it that way, so the wait then grows with the
// time a typical one takes, which includes its wait for a slot. Requests that hang, and those behind
// them, do not count until they end, so a stall of the whole table still sends its files to blob storage.
type pace struct {
	least time.Duration // fallbackAfter; tests shorten it
	wait  atomic.Int64  // the current wait, when longer

	mu     sync.Mutex
	recent [paceOf]struct {
		ended time.Time
		took  time.Duration
	}
	next int
}

// add counts a request that ended now.
func (p *pace) add(now time.Time, took time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recent[p.next%paceOf].ended, p.recent[p.next%paceOf].took = now, took
	p.next++
	if p.wait.Load() == 0 && took < p.least && p.next%paceLeast != 0 {
		return // nothing to change, most of the time
	}
	times := make([]time.Duration, 0, paceOf)
	for _, r := range p.recent {
		if !r.ended.IsZero() && now.Sub(r.ended) < paceFor {
			times = append(times, r.took)
		}
	}
	wait := time.Duration(0)
	if len(times) >= paceLeast {
		slices.Sort(times)
		if w := paceFactor * times[len(times)/2]; w > p.least {
			wait = min(w, max(paceMost, p.least))
		}
	}
	p.wait.Store(int64(wait))
}

func (p *pace) patience() time.Duration { return max(p.least, time.Duration(p.wait.Load())) }
