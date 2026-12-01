package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.uber.org/zap"

	"github.com/wehubfusion/Icarus/pkg/client"
	"github.com/wehubfusion/Icarus/pkg/message"
)

// liveClaimBucket starts an in-process NATS server with JetStream (embeddedJetStream, as the
// reflection tests do) and creates a KV bucket on it, so these tests run against a real server in
// every build, CI included, and never touch a shared estate (Q7, answered 01/12/2026).
func liveClaimBucket(t *testing.T) jetstream.KeyValue {
	t.Helper()
	url := embeddedJetStream(t)
	nc, err := nats.Connect(url, nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "CLAIM_LIVE", History: 1, TTL: 5 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	return kv
}

func liveEntry(t *testing.T, kv jetstream.KeyValue, key string) executionHeartbeat {
	t.Helper()
	e, err := kv.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	var hb executionHeartbeat
	if err := json.Unmarshal(e.Value(), &hb); err != nil {
		t.Fatal(err)
	}
	return hb
}

// The 13/11/2026 reproduction of item 7, against a real server. Execution A (this process) claims
// the unit; A's claim goes stale; execution B, on another pod, takes it over; A then writes late.
// With a plain Put (the runner before this fix) A's write replaces B's claim: after a late "done",
// a redelivery of B finds an earlier execution's done entry, takes it and runs B again. Through
// the claim handle A's write is refused and B's claim stands, so B's redelivery backs off.
func TestLive_LateClaimWriteDoesNotReplaceANewerClaim(t *testing.T) {
	kv := liveClaimBucket(t)
	ctx := context.Background()

	for _, late := range []string{heartbeatDone, heartbeatRunning} {
		for _, guarded := range []bool{false, true} {
			name := fmt.Sprintf("late %s, plain put", late)
			if guarded {
				name = fmt.Sprintf("late %s, claim write", late)
			}
			t.Run(name, func(t *testing.T) {
				key := fmt.Sprintf("wf1.run1.%s-%t", late, guarded)
				hbA := executionHeartbeat{WorkflowID: "wf1", RunID: "run1", NodeID: "node1", ExecutionID: "execA", State: heartbeatRunning, Owner: processToken}
				outcome, revA, err := claimExecutionUnit(ctx, kv, key, hbA, time.Now())
				if err != nil || outcome != claimWon || revA == 0 {
					t.Fatalf("A's claim: %v, revision %d, %v; want won", outcome, revA, err)
				}
				// B takes A's claim over once it is stale (its clock is past claimStaleAfter).
				hbB := executionHeartbeat{WorkflowID: "wf1", RunID: "run1", NodeID: "node1", ExecutionID: "execB", State: heartbeatRunning, Owner: "process-B"}
				if outcome, _, err := claimExecutionUnit(ctx, kv, key, hbB, time.Now().Add(claimStaleAfter+time.Second)); err != nil || outcome != claimWon {
					t.Fatalf("B's takeover: %v, %v; want won", outcome, err)
				}

				lateHB := hbA
				lateHB.State = late
				if guarded {
					err := newClaim(fixedBucket(kv), key, "execA", revA).write(ctx, lateHB)
					if !errors.Is(err, errClaimLost) || claimHolder(err) != "execB" {
						t.Fatalf("A's late write: %v (holder %q); want errClaimLost held by execB", err, claimHolder(err))
					}
				} else {
					payload, _ := json.Marshal(lateHB)
					if _, err := kv.Put(ctx, key, payload); err != nil {
						t.Fatal(err)
					}
				}

				got := liveEntry(t, kv, key)
				if guarded && got != hbB {
					t.Fatalf("entry = %+v; B's claim must stand", got)
				}
				if !guarded && got.ExecutionID != "execA" {
					t.Fatalf("entry = %+v; a plain Put replaces B's claim (the bug this fixes)", got)
				}

				// B's message is redelivered to a third pod while B still runs.
				redelivery := hbB
				redelivery.Owner, redelivery.Attempt = "process-C", 2
				outcome, _, err = claimExecutionUnit(ctx, kv, key, redelivery, time.Now())
				if err != nil {
					t.Fatal(err)
				}
				switch {
				case guarded && outcome != claimBusy:
					t.Fatalf("B's redelivery: %v; want claimBusy, B is still running", outcome)
				case !guarded && late == heartbeatDone && outcome != claimWon:
					t.Fatalf("B's redelivery after a plain late done: %v; the bug is that it wins and runs B again", outcome)
				}
			})
		}
	}
}

// Item 8 against a real server: a report held longer than the stale limit keeps the claim fresh,
// so a second delivery of the same execution, on another pod, finds the claim busy and never
// runs. Before the fix the refresh stopped when Process returned and the second delivery took the
// claim over during the report.
func TestLive_ClaimStaysFreshWhileReporting(t *testing.T) {
	kv := liveClaimBucket(t)
	withShortHeartbeat(t, 20*time.Millisecond) // a refresh every 60 ms
	originalStale := claimStaleAfter
	claimStaleAfter = 300 * time.Millisecond
	t.Cleanup(func() { claimStaleAfter = originalStale })

	const hold = 1500 * time.Millisecond // five times the stale limit
	svc, err := message.NewMessageService(&reportJS{hold: hold}, 5, 1, "RESULTS", "result")
	if err != nil {
		t.Fatal(err)
	}
	svc.SetLogger(zap.NewNop())
	r := newHeartbeatRunnerWithKV(kv)
	r.client = &client.Client{Messages: svc}
	r.processTimeout = time.Minute
	r.tracer = otel.Tracer("icarus/runner/test")
	r.processor = funcProcessor(func(context.Context, *message.Message) (message.Message, error) {
		return unitResult(), nil
	})
	jsMsg, msg := ackableUnit(t)
	key := executionHeartbeatKey("wf1", "run1", "node1")

	done := make(chan error, 1)
	reportStarted := time.Now()
	go func() { done <- r.processMessage(context.Background(), msg) }()

	// Well past the stale limit, while the report is still blocked.
	time.Sleep(3 * claimStaleAfter)
	if time.Since(reportStarted) >= hold {
		t.Fatal("the report finished before the second delivery was tried; lengthen hold")
	}
	second := executionHeartbeat{WorkflowID: "wf1", RunID: "run1", NodeID: "node1", ExecutionID: "exec1", State: heartbeatRunning, Owner: "process-other", Attempt: 2}
	outcome, _, err := claimExecutionUnit(context.Background(), kv, key, second, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if outcome != claimBusy {
		t.Fatalf("second delivery during the report: %v; want claimBusy (nak'd for %s, never run)", outcome, claimBusyNakDelay)
	}

	if err := <-done; err != nil {
		t.Fatalf("processMessage: %v", err)
	}
	if jsMsg.acks.Load() != 1 {
		t.Fatalf("acks = %d, want 1", jsMsg.acks.Load())
	}
	if hb := liveEntry(t, kv, key); hb.State != heartbeatDone || hb.ExecutionID != "exec1" || hb.Owner != processToken {
		t.Fatalf("entry = %+v, want this process's exec1 done", hb)
	}
}

// Item 9 against a real server (phase 1 step 1.3): Zeus now reuses the execution id when it resends
// a unit after a failed publish, so the copy JetStream stored while only its PubAck was lost, and
// delivered after the duplicate window, carries the same id as the resend that already ran. The
// runner must treat it as a duplicate: terminated, never processed. Process runs once.
func TestLive_SameExecutionIDAfterDoneIsDropped(t *testing.T) {
	kv := liveClaimBucket(t)
	var calls atomic.Int64
	// newRunner is one process's runner over the shared bucket; each has its own local memory of
	// executions, so the second models the copy reaching another pod.
	newRunner := func() *Runner {
		svc, err := message.NewMessageService(&reportJS{}, 5, 1, "RESULTS", "result")
		if err != nil {
			t.Fatal(err)
		}
		svc.SetLogger(zap.NewNop())
		r := newHeartbeatRunnerWithKV(kv)
		r.client = &client.Client{Messages: svc}
		r.processTimeout = time.Minute
		r.tracer = otel.Tracer("icarus/runner/test")
		r.processor = funcProcessor(func(context.Context, *message.Message) (message.Message, error) {
			calls.Add(1)
			return unitResult(), nil
		})
		return r
	}

	first, firstMsg := ackableUnit(t)
	if err := newRunner().processMessage(context.Background(), firstMsg); err != nil {
		t.Fatalf("first delivery: %v", err)
	}
	if first.acks.Load() != 1 || calls.Load() != 1 {
		t.Fatalf("first delivery: acks %d, Process calls %d; want 1 and 1", first.acks.Load(), calls.Load())
	}
	key := executionHeartbeatKey("wf1", "run1", "node1")
	if hb := liveEntry(t, kv, key); hb.State != heartbeatDone || hb.ExecutionID != "exec1" {
		t.Fatalf("entry after the first delivery = %+v, want exec1 done", hb)
	}

	// The stored copy, delivered after the window to another process, with the same execution id.
	copyMsg, copyUnit := ackableUnit(t)
	if err := newRunner().processMessage(context.Background(), copyUnit); err != nil {
		t.Fatalf("late copy: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("Process calls = %d after the late copy, want 1: the unit ran twice", calls.Load())
	}
	if copyMsg.terms.Load() != 1 || copyMsg.acks.Load() != 0 {
		t.Fatalf("late copy: terminated %d, acked %d; want terminated once (claimDuplicate)", copyMsg.terms.Load(), copyMsg.acks.Load())
	}
}
