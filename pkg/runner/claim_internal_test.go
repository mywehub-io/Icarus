package runner

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// claimTestKey is the unscoped key of the unit wf1/run1/node1, which unitMsg builds.
var claimTestKey = executionHeartbeatKey("wf1", "run1", "node1")

func ownRunning(executionID string) executionHeartbeat {
	return executionHeartbeat{WorkflowID: "wf1", RunID: "run1", NodeID: "node1", ExecutionID: executionID, State: heartbeatRunning, Owner: processToken}
}

// claimOn returns a claim of exec1 on kv whose last write landed at rev.
func claimOn(kv *fakeHeartbeatKV, rev uint64) *claim {
	return newClaim(fixedBucket(kv), claimTestKey, "exec1", rev)
}

func doneFor(executionID string) executionHeartbeat {
	hb := ownRunning(executionID)
	hb.State = heartbeatDone
	return hb
}

// Fast path: the write is one Update on the revision this process wrote last, with no read.
func TestClaimWrite_FastPathUpdatesOnRememberedRevision(t *testing.T) {
	kv := &fakeHeartbeatKV{}
	kv.seed(t, claimTestKey, ownRunning("exec1"), time.Now())
	cl := claimOn(kv, kv.revision(claimTestKey))

	if err := cl.write(context.Background(), doneFor("exec1")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := kv.getCount(); got != 0 {
		t.Fatalf("Get calls = %d, want 0: the fast path is one Update", got)
	}
	if hb, _ := kv.entry(t, claimTestKey); hb.State != heartbeatDone {
		t.Fatalf("entry = %+v, want done", hb)
	}
	if cl.rev.Load() != kv.revision(claimTestKey) {
		t.Fatalf("claim remembers revision %d, entry is at %d", cl.rev.Load(), kv.revision(claimTestKey))
	}
	// The next write takes the fast path again, on the revision just written.
	if err := cl.write(context.Background(), doneFor("exec1")); err != nil || kv.getCount() != 0 {
		t.Fatalf("second write: err %v, Get calls %d; want the fast path again", err, kv.getCount())
	}
}

// This process moved the revision through another path (a hand-off's queued write): the write
// reads the entry, finds it this process's own for this execution, and lands.
func TestClaimWrite_RevisionMovedByThisProcess_Succeeds(t *testing.T) {
	kv := &fakeHeartbeatKV{}
	kv.seed(t, claimTestKey, ownRunning("exec1"), time.Now())
	cl := claimOn(kv, kv.revision(claimTestKey))
	r := newHeartbeatRunnerWithKV(kv)
	_, msg := unitMsg(t, 1, nil)
	if rev := r.markQueued(msg, "wf1", "run1", "node1", "exec1"); rev == 0 {
		t.Fatal("markQueued wrote nothing")
	}

	if err := cl.write(context.Background(), ownRunning("exec1")); err != nil {
		t.Fatalf("write after markQueued: %v", err)
	}
	if kv.getCount() == 0 {
		t.Fatal("expected a read after the revision mismatch")
	}
	if hb, _ := kv.entry(t, claimTestKey); hb.State != heartbeatRunning {
		t.Fatalf("entry = %+v, want running", hb)
	}
	if cl.rev.Load() != kv.revision(claimTestKey) {
		t.Fatal("the claim must remember the revision it wrote on the slow path")
	}
}

// Another execution holds the entry now (it took over a stale claim, or Zeus dispatched the node
// again): the write is refused and the entry is left exactly as it was.
func TestClaimWrite_OtherExecutionsClaim_Refused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		holder executionHeartbeat
	}{
		{"running", executionHeartbeat{ExecutionID: "exec2", State: heartbeatRunning, Owner: "another-process"}},
		{"done", executionHeartbeat{ExecutionID: "exec2", State: heartbeatDone, Owner: "another-process"}},
		{"running, this process", executionHeartbeat{ExecutionID: "exec2", State: heartbeatRunning, Owner: processToken}},
		// The same execution taken over by another process (a redelivery on another pod after
		// this claim went stale): the entry is that delivery's claim, not this one's.
		{"same execution, another process", executionHeartbeat{ExecutionID: "exec1", State: heartbeatRunning, Owner: "another-process"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := &fakeHeartbeatKV{}
			kv.seed(t, claimTestKey, ownRunning("exec1"), time.Now())
			cl := claimOn(kv, kv.revision(claimTestKey))
			kv.seed(t, claimTestKey, tc.holder, time.Now())
			before := kv.revision(claimTestKey)

			for _, hb := range []executionHeartbeat{doneFor("exec1"), ownRunning("exec1")} {
				err := cl.write(context.Background(), hb)
				if !errors.Is(err, errClaimLost) {
					t.Fatalf("write %s: err = %v, want errClaimLost", hb.State, err)
				}
				if got := claimHolder(err); got != tc.holder.ExecutionID {
					t.Fatalf("holder = %q, want %q", got, tc.holder.ExecutionID)
				}
			}
			if kv.revision(claimTestKey) != before {
				t.Fatal("a refused write changed the entry")
			}
			if hb, _ := kv.entry(t, claimTestKey); hb != tc.holder {
				t.Fatalf("entry = %+v, want %+v unchanged", hb, tc.holder)
			}
		})
	}
}

// The entry expired or was purged: the write creates it again.
func TestClaimWrite_EntryAbsent_Created(t *testing.T) {
	kv := &fakeHeartbeatKV{}
	cl := claimOn(kv, 7) // a revision that no longer exists

	if err := cl.write(context.Background(), ownRunning("exec1")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if hb, ok := kv.entry(t, claimTestKey); !ok || hb.State != heartbeatRunning || hb.ExecutionID != "exec1" {
		t.Fatalf("entry = %+v (present %v), want this execution's running claim", hb, ok)
	}

	// With no revision remembered at all the write goes straight to the read.
	kv2 := &fakeHeartbeatKV{}
	if err := claimOn(kv2, 0).write(context.Background(), ownRunning("exec1")); err != nil {
		t.Fatalf("write with no revision: %v", err)
	}
	if _, ok := kv2.entry(t, claimTestKey); !ok {
		t.Fatal("entry not created")
	}
}

// A reflected entry was never anyone's claim: it is replaced on its revision.
func TestClaimWrite_ReflectedEntry_Replaced(t *testing.T) {
	base := &fakeHeartbeatKV{}
	base.seed(t, claimTestKey, executionHeartbeat{ExecutionID: "exec2", State: heartbeatRunning, Owner: "attacker"}, time.Now())
	kv := &reflectingKV{fakeHeartbeatKV: base, forged: map[string]bool{claimTestKey: true}}
	cl := newClaim(fixedBucket(kv), claimTestKey, "exec1", 0)

	if err := cl.write(context.Background(), doneFor("exec1")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if hb, _ := base.entry(t, claimTestKey); hb.State != heartbeatDone || hb.Owner != processToken {
		t.Fatalf("entry = %+v, want this process's done entry over the reflection", hb)
	}
}

// A KV that cannot be reached: the error is returned (and logged by the caller); nothing panics.
func TestClaimWrite_KVUnreachable_ReturnsError(t *testing.T) {
	kv := &fakeHeartbeatKV{updateErr: context.DeadlineExceeded, getErr: context.DeadlineExceeded}
	kv.seed(t, claimTestKey, ownRunning("exec1"), time.Now())

	if err := claimOn(kv, kv.revision(claimTestKey)).write(context.Background(), doneFor("exec1")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("fast path err = %v, want the KV error", err)
	}
	if err := claimOn(kv, 0).write(context.Background(), doneFor("exec1")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("slow path err = %v, want the KV error", err)
	}
	if err := newClaim(fixedBucket(nil), claimTestKey, "exec1", 0).write(context.Background(), doneFor("exec1")); err != nil {
		t.Fatalf("no bucket: err = %v, want nil (nothing to write to)", err)
	}

	// Through setHeartbeatState: logged as a failed write, not as a refusal.
	core, logs := observer.New(zapcore.WarnLevel)
	r := newHeartbeatRunnerWithKV(kv)
	r.logger = zap.New(core)
	_, msg := unitMsg(t, 1, nil)
	r.setHeartbeatState(claimOn(kv, 0), msg, "wf1", "run1", "node1", "exec1", heartbeatDone, time.Time{})
	if logs.FilterMessage("Failed to write execution heartbeat state").Len() != 1 {
		t.Fatalf("logs = %v, want one failed-write warning", logs.All())
	}
	if logs.FilterMessage(claimRefusedLog).Len() != 0 {
		t.Fatal("a KV error is not a refusal")
	}
}

const claimRefusedLog = "Claim write refused: the unit's claim belongs to another execution"

// refusalCounter is a UnitObserver that also counts refused claim writes (ClaimObserver).
type refusalCounter struct {
	mu      sync.Mutex
	refused map[string]int // runner/state -> count
}

func (c *refusalCounter) UnitStarted(string, time.Duration, int64)         {}
func (c *refusalCounter) UnitFinished(string, time.Duration, error, int64) {}
func (c *refusalCounter) ClaimWriteRefused(runner, state string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.refused == nil {
		c.refused = map[string]int{}
	}
	c.refused[runner+"/"+state]++
}

func (c *refusalCounter) count(runner, state string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.refused[runner+"/"+state]
}

// A late "done" or "retrying" over a newer execution's claim is refused: logged once at Warn with
// the holder, counted with its state, and the newer claim stands.
func TestSetHeartbeatState_RefusedWriteIsLoggedAndCounted(t *testing.T) {
	for _, state := range []string{heartbeatDone, heartbeatRetrying} {
		t.Run(state, func(t *testing.T) {
			kv := &fakeHeartbeatKV{}
			kv.seed(t, claimTestKey, ownRunning("exec1"), time.Now())
			cl := claimOn(kv, kv.revision(claimTestKey))
			newer := executionHeartbeat{ExecutionID: "exec2", State: heartbeatRunning, Owner: "another-process"}
			kv.seed(t, claimTestKey, newer, time.Now())

			core, logs := observer.New(zapcore.WarnLevel)
			obs := &refusalCounter{}
			r := newHeartbeatRunnerWithKV(kv)
			r.logger = zap.New(core)
			r.unitObserver = obs
			_, msg := unitMsg(t, 1, nil)
			r.setHeartbeatState(cl, msg, "wf1", "run1", "node1", "exec1", state, time.Time{})

			if hb, _ := kv.entry(t, claimTestKey); hb != newer {
				t.Fatalf("entry = %+v, want the newer claim unchanged", hb)
			}
			refused := logs.FilterMessage(claimRefusedLog).All()
			if len(refused) != 1 {
				t.Fatalf("refusal log lines = %d, want 1 (all: %v)", len(refused), logs.All())
			}
			fields := refused[0].ContextMap()
			for k, want := range map[string]string{
				"workflow_id": "wf1", "run_id": "run1", "node_id": "node1",
				"execution_id": "exec1", "state": state, "holder_execution_id": "exec2",
			} {
				if fields[k] != want {
					t.Errorf("log field %s = %v, want %q", k, fields[k], want)
				}
			}
			if got := obs.count("TEST", state); got != 1 {
				t.Fatalf("refused count for TEST/%s = %d, want 1", state, got)
			}
		})
	}
}

// A UnitObserver that does not implement ClaimObserver is not required to: a refusal is still
// logged and nothing panics.
func TestSetHeartbeatState_RefusalWithPlainUnitObserver(t *testing.T) {
	kv := &fakeHeartbeatKV{}
	kv.seed(t, claimTestKey, executionHeartbeat{ExecutionID: "exec2", State: heartbeatRunning, Owner: "another-process"}, time.Now())
	r := newHeartbeatRunnerWithKV(kv)
	r.unitObserver = plainUnitObserver{}
	_, msg := unitMsg(t, 1, nil)
	r.setHeartbeatState(claimOn(kv, 0), msg, "wf1", "run1", "node1", "exec1", heartbeatDone, time.Time{})
}

type plainUnitObserver struct{}

func (plainUnitObserver) UnitStarted(string, time.Duration, int64)         {}
func (plainUnitObserver) UnitFinished(string, time.Duration, error, int64) {}
