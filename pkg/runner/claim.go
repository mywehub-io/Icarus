package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
)

// errClaimLost is returned by claim.write when the unit's EXECUTION_HEARTBEATS entry now belongs
// to another execution, or to another process: the write is refused and nothing is stored.
var errClaimLost = errors.New("the unit's claim belongs to another execution")

// claimLostError is errClaimLost with the execution id found holding the entry, for the log line.
type claimLostError struct {
	holder string
}

func (e *claimLostError) Error() string { return errClaimLost.Error() }
func (e *claimLostError) Is(target error) bool {
	return target == errClaimLost
}

// claimHolder returns the execution id a refused write found holding the entry, or "".
func claimHolder(err error) string {
	var lost *claimLostError
	if errors.As(err, &lost) {
		return lost.holder
	}
	return ""
}

// claimWritePasses bounds how often write reads the entry again after losing a revision race.
const claimWritePasses = 3

// claim is one delivery's hold on its EXECUTION_HEARTBEATS entry. rev is the revision this
// process last wrote; 0 when it wrote none (no bucket, or a hand-off copy not yet claimed).
//
// The bucket is read through bucket on every write rather than kept, so a write after the client
// replaced its connection uses the reopened bucket (Runner.heartbeats), as the plain writes did.
type claim struct {
	bucket      func(context.Context) jetstream.KeyValue
	key         string
	executionID string
	rev         atomic.Uint64
}

// newClaim returns the claim on key for executionID, whose last write by this process landed at
// rev (0 for none), writing to the bucket bucket returns.
func newClaim(bucket func(context.Context) jetstream.KeyValue, key, executionID string, rev uint64) *claim {
	c := &claim{bucket: bucket, key: key, executionID: executionID}
	c.rev.Store(rev)
	return c
}

// fixedBucket is a bucket function that always returns kv.
func fixedBucket(kv jetstream.KeyValue) func(context.Context) jetstream.KeyValue {
	return func(context.Context) jetstream.KeyValue { return kv }
}

// write stores hb if, and only if, the entry is still this process's claim for this execution.
// Fast path: Update on the revision this process wrote last (one round trip, as Put was).
// On a revision mismatch it reads the entry and decides, as markQueued does (handoff.go):
//   - absent:                           Create (the entry expired or was purged)
//   - reflected (guardedHeartbeats):    Update on its revision (it was never anyone's claim)
//   - Owner == processToken && ExecutionID == c.executionID: Update on the revision read
//     (this process wrote it through another path, for example markQueued)
//   - anything else:                    refuse: return errClaimLost, write nothing
//
// A KV error is returned as it is; the caller logs it. With no bucket it writes nothing and
// returns nil, as the plain writes did.
func (c *claim) write(ctx context.Context, hb executionHeartbeat) error {
	var kv jetstream.KeyValue
	if c.bucket != nil {
		kv = c.bucket(ctx)
	}
	if kv == nil {
		return nil
	}
	payload, err := json.Marshal(hb)
	if err != nil {
		return err
	}
	if rev := c.rev.Load(); rev != 0 {
		newRev, err := kv.Update(ctx, c.key, payload, rev)
		if err == nil {
			c.rev.Store(newRev)
			return nil
		}
		if !errors.Is(err, jetstream.ErrKeyExists) {
			return err
		}
		// The revision moved: read the entry and decide on what is there now.
	}
	for pass := 0; pass < claimWritePasses; pass++ {
		entry, err := kv.Get(ctx, c.key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			newRev, err := kv.Create(ctx, c.key, payload)
			if err == nil {
				c.rev.Store(newRev)
				return nil
			}
			if errors.Is(err, jetstream.ErrKeyExists) {
				continue // created by another writer since the read: decide on it
			}
			return err
		}
		if err != nil {
			return err
		}
		if !reflectedEntry(entry) {
			var cur executionHeartbeat
			if json.Unmarshal(entry.Value(), &cur) != nil ||
				cur.Owner != processToken || cur.ExecutionID != c.executionID {
				return &claimLostError{holder: cur.ExecutionID}
			}
		}
		newRev, err := kv.Update(ctx, c.key, payload, entry.Revision())
		if err == nil {
			c.rev.Store(newRev)
			return nil
		}
		if !errors.Is(err, jetstream.ErrKeyExists) {
			return err
		}
	}
	return fmt.Errorf("claim entry %s kept changing under the write", c.key)
}

// ClaimObserver is an optional extension of UnitObserver. A UnitObserver that also implements it
// is told each time a claim write is refused because the unit's EXECUTION_HEARTBEATS entry
// belongs to another execution (state is "done", "retrying" or "refresh"). runner is the stream
// name, as for UnitObserver. Calls are made on the worker or heartbeat goroutine and must not
// block.
type ClaimObserver interface {
	ClaimWriteRefused(runner, state string)
}

// Claim write states as counted by ClaimObserver.
const (
	claimStateDone     = heartbeatDone
	claimStateRetrying = heartbeatRetrying
	claimStateRefresh  = "refresh"
)

// claimWriteRefused logs a refused claim write once, at Warn, and counts it.
func (r *Runner) claimWriteRefused(workflowID, runID, nodeID, executionID, state string, err error) {
	r.logger.Warn("Claim write refused: the unit's claim belongs to another execution",
		zap.String("workflow_id", workflowID),
		zap.String("run_id", runID),
		zap.String("node_id", nodeID),
		zap.String("execution_id", executionID),
		zap.String("state", state),
		zap.String("holder_execution_id", claimHolder(err)))
	if obs, ok := r.unitObserver.(ClaimObserver); ok {
		obs.ClaimWriteRefused(r.stream, state)
	}
}
