package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/wehubfusion/Icarus/pkg/client"
	sdkerrors "github.com/wehubfusion/Icarus/pkg/errors"
	"github.com/wehubfusion/Icarus/pkg/message"
)

// heartbeatMsg is a jetstream.Msg that only implements what startAckHeartbeat touches.
// Unimplemented methods panic via the embedded nil interface, which is the point: if the
// heartbeat ever calls something else, the test fails loudly rather than silently passing.
type heartbeatMsg struct {
	jetstream.Msg

	data         []byte
	inProgress   atomic.Int64
	naks         atomic.Int64
	terms        atomic.Int64
	numDelivered uint64 // 0 means 1
	headers      nats.Header

	mu        sync.Mutex
	nakDelays []time.Duration
	err       error
}

func (m *heartbeatMsg) Data() []byte         { return m.data }
func (m *heartbeatMsg) Subject() string      { return "TEST.subject" }
func (m *heartbeatMsg) Headers() nats.Header { return m.headers }

func (m *heartbeatMsg) Metadata() (*jetstream.MsgMetadata, error) {
	delivered := m.numDelivered
	if delivered == 0 {
		delivered = 1
	}
	return &jetstream.MsgMetadata{
		NumDelivered: delivered,
		Sequence:     jetstream.SequencePair{Stream: 1, Consumer: 1},
	}, nil
}

func (m *heartbeatMsg) NakWithDelay(d time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nakDelays = append(m.nakDelays, d)
	return nil
}

func (m *heartbeatMsg) Term() error {
	m.terms.Add(1)
	return nil
}

func (m *heartbeatMsg) delayedNaks() []time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]time.Duration(nil), m.nakDelays...)
}

func (m *heartbeatMsg) InProgress() error {
	m.inProgress.Add(1)
	return m.err
}

func (m *heartbeatMsg) Nak() error {
	m.naks.Add(1)
	return nil
}

// buildMessageFor wraps a jetstream.Msg in an SDK Message so the ack handle is attached,
// which is what startAckHeartbeat keys off.
func buildMessageFor(t *testing.T, jsMsg *heartbeatMsg) *message.Message {
	t.Helper()
	data, err := message.NewMessage().ToBytes()
	if err != nil {
		t.Fatalf("serialising message: %v", err)
	}
	jsMsg.data = data
	msg, err := message.FromJetStreamMsg(jsMsg)
	if err != nil {
		t.Fatalf("wrapping jetstream message: %v", err)
	}
	return msg
}

func withShortHeartbeat(t *testing.T, d time.Duration) {
	t.Helper()
	original := ackHeartbeatInterval
	ackHeartbeatInterval = d
	t.Cleanup(func() { ackHeartbeatInterval = original })
}

func newHeartbeatRunner() *Runner {
	return &Runner{logger: zap.NewNop(), stream: "TEST", consumer: "test-consumer"}
}

// fakeHeartbeatKV is an in-memory jetstream.KeyValue implementing Get, Create, Update and Put
// with revisions and entry times — everything this package's heartbeat/claim code calls.
// Unimplemented methods panic via the embedded nil interface, same rationale as heartbeatMsg.
type fakeHeartbeatKV struct {
	jetstream.KeyValue

	mu      sync.Mutex
	entries map[string]*fakeKVEntry
	rev     uint64
	puts    int
	gets    int
	// history is every value stored, in order, decoded (zero for a value that is not a heartbeat).
	history   []executionHeartbeat
	getErr    error // returned by every Get call when set
	createErr error // returned by every Create call when set
	updateErr error // returned by every Update call when set
	putErr    error // returned by every Put call when set
	// afterGet, when set, runs once right after the next Get, outside the lock.
	afterGet func()
}

type fakeKVEntry struct {
	jetstream.KeyValueEntry
	key     string
	value   []byte
	rev     uint64
	created time.Time
}

func (e *fakeKVEntry) Key() string        { return e.key }
func (e *fakeKVEntry) Value() []byte      { return e.value }
func (e *fakeKVEntry) Revision() uint64   { return e.rev }
func (e *fakeKVEntry) Created() time.Time { return e.created }

func (kv *fakeHeartbeatKV) store(key string, value []byte, created time.Time) uint64 {
	if kv.entries == nil {
		kv.entries = map[string]*fakeKVEntry{}
	}
	kv.rev++
	kv.entries[key] = &fakeKVEntry{key: key, value: value, rev: kv.rev, created: created}
	var hb executionHeartbeat
	_ = json.Unmarshal(value, &hb)
	kv.history = append(kv.history, hb)
	return kv.rev
}

// writes returns a copy of every value stored so far.
func (kv *fakeHeartbeatKV) writes() []executionHeartbeat {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return append([]executionHeartbeat(nil), kv.history...)
}

// getCount is how many Get calls were made.
func (kv *fakeHeartbeatKV) getCount() int {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.gets
}

// revision returns the stored revision of key, or 0.
func (kv *fakeHeartbeatKV) revision(key string) uint64 {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if e, ok := kv.entries[key]; ok {
		return e.rev
	}
	return 0
}

// seed stores hb under key as if written at created.
func (kv *fakeHeartbeatKV) seed(t *testing.T, key string, hb executionHeartbeat, created time.Time) {
	t.Helper()
	b, err := json.Marshal(hb)
	if err != nil {
		t.Fatal(err)
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.store(key, b, created)
}

// entry returns the heartbeat stored under key, or false.
func (kv *fakeHeartbeatKV) entry(t *testing.T, key string) (executionHeartbeat, bool) {
	t.Helper()
	kv.mu.Lock()
	defer kv.mu.Unlock()
	e, ok := kv.entries[key]
	if !ok {
		return executionHeartbeat{}, false
	}
	var hb executionHeartbeat
	if err := json.Unmarshal(e.value, &hb); err != nil {
		t.Fatal(err)
	}
	return hb, true
}

func (kv *fakeHeartbeatKV) Get(ctx context.Context, key string) (jetstream.KeyValueEntry, error) {
	kv.mu.Lock()
	kv.gets++
	if kv.getErr != nil {
		kv.mu.Unlock()
		return nil, kv.getErr
	}
	e, ok := kv.entries[key]
	afterGet := kv.afterGet
	kv.afterGet = nil
	kv.mu.Unlock()
	if afterGet != nil {
		afterGet() // another writer, between this read and the caller's write
	}
	if !ok {
		return nil, jetstream.ErrKeyNotFound
	}
	return e, nil
}

func (kv *fakeHeartbeatKV) Create(ctx context.Context, key string, value []byte, opts ...jetstream.KVCreateOpt) (uint64, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.createErr != nil {
		return 0, kv.createErr
	}
	if _, ok := kv.entries[key]; ok {
		return 0, jetstream.ErrKeyExists
	}
	return kv.store(key, value, time.Now()), nil
}

func (kv *fakeHeartbeatKV) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.updateErr != nil {
		return 0, kv.updateErr
	}
	if e, ok := kv.entries[key]; !ok || e.rev != revision {
		return 0, jetstream.ErrKeyExists
	}
	return kv.store(key, value, time.Now()), nil
}

func (kv *fakeHeartbeatKV) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.puts++
	if kv.putErr != nil {
		return 0, kv.putErr
	}
	return kv.store(key, value, time.Now()), nil
}

func (kv *fakeHeartbeatKV) putCount() int {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.puts
}

func newHeartbeatRunnerWithKV(kv jetstream.KeyValue) *Runner {
	r := newHeartbeatRunner()
	r.heartbeatKV = kv
	return r
}

// TestStartAckHeartbeat_ExtendsUntilStopped is the guard for the redelivery-while-running bug.
// Durables are created without an explicit AckWait, so the 30s server default applies while
// handlers run for minutes. The heartbeat must keep firing for as long as Process does.
func TestStartAckHeartbeat_ExtendsUntilStopped(t *testing.T) {
	withShortHeartbeat(t, 5*time.Millisecond)

	jsMsg := &heartbeatMsg{}
	msg := buildMessageFor(t, jsMsg)

	_, stop := newHeartbeatRunner().startAckHeartbeat(context.Background(), msg, nil, "wf1", "run1", "node1")
	time.Sleep(60 * time.Millisecond)
	stop()

	got := jsMsg.inProgress.Load()
	if got < 2 {
		t.Fatalf("expected the ack deadline to be extended repeatedly while processing, got %d extensions", got)
	}

	// After stop() returns the goroutine has exited, so the count must not move again.
	time.Sleep(30 * time.Millisecond)
	if after := jsMsg.inProgress.Load(); after != got {
		t.Fatalf("heartbeat kept running after stop(): %d then %d", got, after)
	}
}

// TestStartAckHeartbeat_StopsOnContextCancellation covers the shutdown path: when the process
// context is cancelled the goroutine must exit rather than extend a deadline for work that is
// being abandoned.
func TestStartAckHeartbeat_StopsOnContextCancellation(t *testing.T) {
	withShortHeartbeat(t, 5*time.Millisecond)

	jsMsg := &heartbeatMsg{}
	msg := buildMessageFor(t, jsMsg)

	ctx, cancel := context.WithCancel(context.Background())
	_, stop := newHeartbeatRunner().startAckHeartbeat(ctx, msg, nil, "wf1", "run1", "node1")
	cancel()

	// stop() blocks until the goroutine exits, so this returning at all proves cancellation
	// was observed.
	done := make(chan struct{})
	go func() { stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("heartbeat goroutine did not exit after context cancellation")
	}
}

// TestStartAckHeartbeat_SurvivesExtensionFailure asserts a failed extension is logged and
// retried rather than terminating the heartbeat. Giving up on the first error would silently
// reintroduce the redelivery bug for the rest of a long-running handler.
func TestStartAckHeartbeat_SurvivesExtensionFailure(t *testing.T) {
	withShortHeartbeat(t, 5*time.Millisecond)

	jsMsg := &heartbeatMsg{err: context.DeadlineExceeded}
	msg := buildMessageFor(t, jsMsg)

	_, stop := newHeartbeatRunner().startAckHeartbeat(context.Background(), msg, nil, "wf1", "run1", "node1")
	time.Sleep(60 * time.Millisecond)
	stop()

	if got := jsMsg.inProgress.Load(); got < 2 {
		t.Fatalf("expected the heartbeat to keep retrying after a failed extension, got %d attempts", got)
	}
}

// TestStartAckHeartbeat_NoJetStreamMessageIsNoOp covers Core NATS and synthesised messages,
// which have no ack handle. stop() must still be safe to call.
func TestStartAckHeartbeat_NoJetStreamMessageIsNoOp(t *testing.T) {
	withShortHeartbeat(t, 5*time.Millisecond)

	_, stop := newHeartbeatRunner().startAckHeartbeat(context.Background(), message.NewMessage(), nil, "wf1", "run1", "node1")
	time.Sleep(20 * time.Millisecond)
	stop()
	stop() // idempotent
}

// TestStartAckHeartbeat_StopIsIdempotent guards the double-close panic.
func TestStartAckHeartbeat_StopIsIdempotent(t *testing.T) {
	withShortHeartbeat(t, 5*time.Millisecond)

	jsMsg := &heartbeatMsg{}
	msg := buildMessageFor(t, jsMsg)

	_, stop := newHeartbeatRunner().startAckHeartbeat(context.Background(), msg, nil, "wf1", "run1", "node1")

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); stop() }()
	}
	wg.Wait()
}

// TestStartAckHeartbeat_WritesExecutionHeartbeat asserts the KV write fires on the 3rd
// ack-extension tick, not every tick, per executionHeartbeatEveryNTicks.
func TestStartAckHeartbeat_WritesExecutionHeartbeat(t *testing.T) {
	withShortHeartbeat(t, 5*time.Millisecond)

	jsMsg := &heartbeatMsg{}
	msg := buildMessageFor(t, jsMsg)
	kv := &fakeHeartbeatKV{}

	_, stop := newHeartbeatRunnerWithKV(kv).startAckHeartbeat(context.Background(), msg, nil, "wf1", "run1", "node1")
	time.Sleep(60 * time.Millisecond) // ~12 ticks at 5ms, so ~4 KV writes expected
	stop()

	extensions := jsMsg.inProgress.Load()
	puts := kv.putCount()
	if puts == 0 {
		t.Fatalf("expected at least one KV heartbeat write, got none (extensions=%d)", extensions)
	}
	// Every write is on a tick that also called msg.InProgress(); the ratio must be roughly
	// executionHeartbeatEveryNTicks (extensions per put), not 1 (every tick).
	if extensions > 0 && int(extensions)/puts < executionHeartbeatEveryNTicks-1 {
		t.Fatalf("KV write fired too often: %d extensions produced %d puts, expected roughly 1 per %d",
			extensions, puts, executionHeartbeatEveryNTicks)
	}
}

// TestStartAckHeartbeat_SurvivesKVWriteFailure mirrors
// TestStartAckHeartbeat_SurvivesExtensionFailure: a failing KV write must be logged and retried,
// not stop the heartbeat goroutine (which would also stop the ack-extension half of the tick).
func TestStartAckHeartbeat_SurvivesKVWriteFailure(t *testing.T) {
	withShortHeartbeat(t, 5*time.Millisecond)

	jsMsg := &heartbeatMsg{}
	msg := buildMessageFor(t, jsMsg)
	kv := &fakeHeartbeatKV{putErr: context.DeadlineExceeded}

	_, stop := newHeartbeatRunnerWithKV(kv).startAckHeartbeat(context.Background(), msg, nil, "wf1", "run1", "node1")
	time.Sleep(60 * time.Millisecond)
	stop()

	if got := jsMsg.inProgress.Load(); got < 2 {
		t.Fatalf("expected ack-extension to keep running despite KV write failures, got %d extensions", got)
	}
	if kv.putCount() == 0 {
		t.Fatal("expected the heartbeat to keep attempting KV writes despite failures")
	}
}

const claimKey = "wf1.run1.node1"

func claimWith(t *testing.T, kv *fakeHeartbeatKV, jsMsg *heartbeatMsg, executionID string) bool {
	t.Helper()
	msg := buildMessageFor(t, jsMsg)
	_, ok := newHeartbeatRunnerWithKV(kv).claimOrNak(context.Background(), msg, "wf1", "run1", "node1", executionID)
	return ok
}

// A unit another pod is running, and heartbeating, is not run twice: the delivery is nak'd with
// claimBusyNakDelay. A plain Nak would come straight back and use up every delivery attempt in
// milliseconds, which is what happened before v0.28.0.
func TestClaimOrNak_RunningElsewhere_NaksWithDelay(t *testing.T) {
	kv := &fakeHeartbeatKV{}
	kv.seed(t, claimKey, executionHeartbeat{ExecutionID: "exec1", State: heartbeatRunning}, time.Now())
	jsMsg := &heartbeatMsg{}

	if claimWith(t, kv, jsMsg, "exec1") {
		t.Fatal("a unit running elsewhere must not be processed again")
	}
	if got := jsMsg.naks.Load(); got != 0 {
		t.Fatalf("plain Nak() calls = %d, want 0", got)
	}
	if got := jsMsg.delayedNaks(); len(got) != 1 || got[0] != claimBusyNakDelay {
		t.Fatalf("NakWithDelay calls = %v, want [%v]", got, claimBusyNakDelay)
	}
}

// A claim this process wrote itself, for this execution, whose Create reply was lost (the server
// stored it; the runner saw a timeout and redelivered later) is taken over, not read as someone
// else's. It used to back every redelivery off until the deliveries ran out (chaos CN-06).
func TestClaimOrNak_OwnOrphanedClaim_TakesOver(t *testing.T) {
	kv := &fakeHeartbeatKV{}
	kv.seed(t, claimKey, executionHeartbeat{ExecutionID: "exec1", State: heartbeatRunning, Owner: processToken}, time.Now())

	if !claimWith(t, kv, &heartbeatMsg{numDelivered: 2}, "exec1") {
		t.Fatal("this process's own orphaned claim must be taken over")
	}
}

// Another process's live claim on the same execution is still respected.
func TestClaimOrNak_OtherProcessClaim_NaksWithDelay(t *testing.T) {
	kv := &fakeHeartbeatKV{}
	kv.seed(t, claimKey, executionHeartbeat{ExecutionID: "exec1", State: heartbeatRunning, Owner: "another-process"}, time.Now())
	jsMsg := &heartbeatMsg{numDelivered: 2}

	if claimWith(t, kv, jsMsg, "exec1") {
		t.Fatal("another process's live claim must not be taken over")
	}
	if got := jsMsg.delayedNaks(); len(got) != 1 || got[0] != claimBusyNakDelay {
		t.Fatalf("NakWithDelay calls = %v, want [%v]", got, claimBusyNakDelay)
	}
}

// Every claim records the process that wrote it.
func TestClaimOrNak_RecordsOwner(t *testing.T) {
	kv := &fakeHeartbeatKV{}
	if !claimWith(t, kv, &heartbeatMsg{}, "exec1") {
		t.Fatal("expected to win a fresh claim")
	}
	hb, _ := kv.entry(t, claimKey)
	if hb.Owner != processToken || hb.Owner == "" {
		t.Fatalf("claim owner = %q, want this process (%q)", hb.Owner, processToken)
	}
}

// Entries written before v0.28.0 have no state; they are running.
func TestClaimOrNak_EntryWithoutState_CountsAsRunning(t *testing.T) {
	kv := &fakeHeartbeatKV{}
	kv.seed(t, claimKey, executionHeartbeat{ExecutionID: "exec1"}, time.Now())

	if claimWith(t, kv, &heartbeatMsg{}, "exec1") {
		t.Fatal("a fresh entry with no state must be treated as running")
	}
}

// The redelivery after a transient failure takes the claim over from the retrying entry.
func TestClaimOrNak_Retrying_TakesOver(t *testing.T) {
	kv := &fakeHeartbeatKV{}
	kv.seed(t, claimKey, executionHeartbeat{ExecutionID: "exec1", State: heartbeatRetrying}, time.Now())

	if !claimWith(t, kv, &heartbeatMsg{numDelivered: 2}, "exec1") {
		t.Fatal("the retry delivery must take the claim over")
	}
	hb, _ := kv.entry(t, claimKey)
	if hb.State != heartbeatRunning || hb.Attempt != 2 {
		t.Fatalf("entry after takeover = %+v, want running, attempt 2", hb)
	}
}

// A running entry with no write for claimStaleAfter belongs to a dead pod; its redelivery takes
// over instead of waiting out the TTL.
func TestClaimOrNak_StaleRunning_TakesOver(t *testing.T) {
	kv := &fakeHeartbeatKV{}
	kv.seed(t, claimKey, executionHeartbeat{ExecutionID: "exec1", State: heartbeatRunning}, time.Now().Add(-claimStaleAfter-time.Second))

	if !claimWith(t, kv, &heartbeatMsg{numDelivered: 2}, "exec1") {
		t.Fatal("a stale running entry must be taken over")
	}
}

// A delivery of an execution whose result is already published is a duplicate and is dropped.
func TestClaimOrNak_DoneSameExecution_Terminates(t *testing.T) {
	kv := &fakeHeartbeatKV{}
	kv.seed(t, claimKey, executionHeartbeat{ExecutionID: "exec1", State: heartbeatDone}, time.Now())
	jsMsg := &heartbeatMsg{}

	if claimWith(t, kv, jsMsg, "exec1") {
		t.Fatal("a duplicate of a completed execution must not run")
	}
	if got := jsMsg.terms.Load(); got != 1 {
		t.Fatalf("Term() calls = %d, want 1", got)
	}
}

// Zeus dispatching the node again (a new execution ID) after the last one finished runs it.
func TestClaimOrNak_DoneOtherExecution_TakesOver(t *testing.T) {
	kv := &fakeHeartbeatKV{}
	kv.seed(t, claimKey, executionHeartbeat{ExecutionID: "exec1", State: heartbeatDone}, time.Now())

	if !claimWith(t, kv, &heartbeatMsg{}, "exec2") {
		t.Fatal("a new execution of a completed node must run")
	}
}

// Two deliveries racing to take over the same entry: the one whose Update loses the revision
// check backs off.
func TestClaimOrNak_LosesTakeoverRace_NaksWithDelay(t *testing.T) {
	kv := &fakeHeartbeatKV{updateErr: jetstream.ErrKeyExists}
	kv.seed(t, claimKey, executionHeartbeat{ExecutionID: "exec1", State: heartbeatRetrying}, time.Now())
	jsMsg := &heartbeatMsg{}

	if claimWith(t, kv, jsMsg, "exec1") {
		t.Fatal("the delivery that lost the takeover race must not run")
	}
	if got := jsMsg.delayedNaks(); len(got) != 1 {
		t.Fatalf("NakWithDelay calls = %v, want one", got)
	}
}

// TestClaimOrNak_KVUnreachable_ProcessesAnyway asserts that a KV error other than a lost claim
// (bucket unreachable, etc.) fails OPEN: processing proceeds rather than being blocked by an
// unrelated KV outage.
func TestClaimOrNak_KVUnreachable_WaitsInsteadOfRunning(t *testing.T) {
	kv := &fakeHeartbeatKV{getErr: context.DeadlineExceeded}
	jsMsg := &heartbeatMsg{}

	if claimWith(t, kv, jsMsg, "exec1") {
		t.Fatal("a unit that cannot be claimed must not run: it could be running elsewhere (D5, fail closed)")
	}
	if got := jsMsg.delayedNaks(); len(got) != 1 || got[0] != claimUnavailableNakDelay {
		t.Fatalf("nak delays = %v, want one of %v", got, claimUnavailableNakDelay)
	}
}

// TestClaimOrNak_WinsClaim_Processes is the baseline: a fresh key claims cleanly and processing
// proceeds.
func TestClaimOrNak_WinsClaim_Processes(t *testing.T) {
	kv := &fakeHeartbeatKV{}

	if !claimWith(t, kv, &heartbeatMsg{}, "exec1") {
		t.Fatal("expected claimOrNak to report true (proceed) when the claim is won")
	}
	if hb, ok := kv.entry(t, claimKey); !ok || hb.State != heartbeatRunning {
		t.Fatalf("entry after claim = %+v (present %v), want running", hb, ok)
	}
}

// A transient failure is retried while attempts remain and reported on the last one; a
// permanent failure, or one that cannot be redelivered, is reported at once.
func TestWillRetry(t *testing.T) {
	r := newHeartbeatRunner()
	r.maxDeliver.Store(5)
	transient := fmt.Errorf("call dependency: %w", syscall.ECONNRESET)

	for attempt := 1; attempt <= 5; attempt++ {
		msg := buildMessageFor(t, &heartbeatMsg{numDelivered: uint64(attempt)})
		want := attempt < 5
		if got := r.willRetry(msg, transient, attempt); got != want {
			t.Errorf("attempt %d: willRetry = %v, want %v", attempt, got, want)
		}
	}

	msg := buildMessageFor(t, &heartbeatMsg{})
	if r.willRetry(msg, sdkerrors.NewBadRequestError("bad input", "BAD_INPUT", nil), 1) {
		t.Error("a permanent error must not be retried")
	}
	if r.willRetry(msg, errors.New("invalid regex"), 1) {
		t.Error("an unclassified error is permanent and must not be retried")
	}
	if r.willRetry(&message.Message{}, transient, 1) {
		t.Error("a message with no JetStream handle cannot be redelivered, so must not be retried")
	}

	unset := newHeartbeatRunner()
	if got := unset.attemptLimit(); got != defaultMaxDeliver {
		t.Errorf("attemptLimit with no MaxDeliver = %d, want %d", got, defaultMaxDeliver)
	}
}

func TestRetryDelay_StaysBelowHeartbeatTTL(t *testing.T) {
	want := []time.Duration{5 * time.Second, 15 * time.Second, 30 * time.Second, 60 * time.Second, 60 * time.Second}
	for i, w := range want {
		got := retryDelay(i + 1)
		if got != w {
			t.Errorf("retryDelay(%d) = %v, want %v", i+1, got, w)
		}
		if got >= executionHeartbeatTTL {
			t.Errorf("retryDelay(%d) = %v must stay below the heartbeat TTL %v, or the retrying entry expires first", i+1, got, executionHeartbeatTTL)
		}
	}
}

// TestClaimOrNak_NoHeartbeatKV_ProcessesAnyway guards the nil-bucket degradation: if the
// EXECUTION_HEARTBEATS bucket could not be reached at startup, claimOrNak must not block
// processing.
func TestClaimOrNak_NoHeartbeatKV_ProcessesAnyway(t *testing.T) {
	jsMsg := &heartbeatMsg{}
	msg := buildMessageFor(t, jsMsg)

	_, proceed := newHeartbeatRunner().claimOrNak(context.Background(), msg, "wf1", "run1", "node1", "exec1")

	if !proceed {
		t.Fatal("expected claimOrNak to proceed when heartbeatKV is nil")
	}
}

// Once another execution holds the entry, the refresh is refused: the next tick writes nothing,
// no later tick writes, the refusal is logged once and counted as "refresh", and the ack deadline
// keeps being extended (the unit keeps running, as after a failed write).
func TestStartAckHeartbeat_RefreshStopsWhenClaimLost(t *testing.T) {
	withShortHeartbeat(t, 5*time.Millisecond)
	kv := &fakeHeartbeatKV{}
	kv.seed(t, claimTestKey, ownRunning("exec1"), time.Now())
	cl := claimOn(kv, kv.revision(claimTestKey))
	jsMsg, msg := unitMsg(t, 1, nil)
	core, logs := observer.New(zapcore.WarnLevel)
	obs := &refusalCounter{}
	r := newHeartbeatRunnerWithKV(kv)
	r.logger = zap.New(core)
	r.unitObserver = obs

	_, stop := r.startAckHeartbeat(context.Background(), msg, cl, "wf1", "run1", "node1")
	defer stop()
	eventually(t, 2*time.Second, "a refresh through the claim", func() bool { return len(kv.writes()) >= 2 })

	newer := executionHeartbeat{ExecutionID: "exec2", State: heartbeatRunning, Owner: "another-process"}
	kv.seed(t, claimTestKey, newer, time.Now())
	writesAtLoss := len(kv.writes())
	eventually(t, 2*time.Second, "the refusal", func() bool { return obs.count("TEST", claimStateRefresh) == 1 })
	extensions := jsMsg.inProgress.Load()
	time.Sleep(20 * executionHeartbeatEveryNTicks * 5 * time.Millisecond) // about 20 more refresh ticks

	if got := len(kv.writes()); got != writesAtLoss {
		t.Fatalf("%d writes after the claim was lost, want none", got-writesAtLoss)
	}
	if hb, _ := kv.entry(t, claimTestKey); hb != newer {
		t.Fatalf("entry = %+v, want the newer claim unchanged", hb)
	}
	if got := obs.count("TEST", claimStateRefresh); got != 1 {
		t.Fatalf("refused refresh count = %d, want 1 (no later tick writes)", got)
	}
	if got := logs.FilterMessage(claimRefusedLog).Len(); got != 1 {
		t.Fatalf("refusal log lines = %d, want 1", got)
	}
	if jsMsg.inProgress.Load() <= extensions {
		t.Fatal("the ack deadline must keep being extended after the claim is lost")
	}
}

// reportJS is a message.JSContext for the result publish only. Each Publish calls onPublish,
// waits hold (or until its context ends) and returns err.
type reportJS struct {
	hold      time.Duration
	err       error
	onPublish func(start bool)
}

func (js *reportJS) Publish(ctx context.Context, _ string, _ []byte, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if js.onPublish != nil {
		js.onPublish(true)
		defer js.onPublish(false)
	}
	select {
	case <-time.After(js.hold):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if js.err != nil {
		return nil, js.err
	}
	return &jetstream.PubAck{Stream: "RESULTS", Sequence: 1}, nil
}
func (js *reportJS) Stream(context.Context, string) (jetstream.Stream, error) {
	return nil, jetstream.ErrStreamNotFound
}
func (js *reportJS) CreateStream(context.Context, jetstream.StreamConfig) (jetstream.Stream, error) {
	return nil, nil
}
func (js *reportJS) Consumer(context.Context, string, string) (jetstream.Consumer, error) {
	return nil, errors.New("not used")
}
func (js *reportJS) CreateConsumer(context.Context, string, jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	return nil, errors.New("not used")
}

// reportWindow records the claim writes made while the result was being published.
type reportWindow struct {
	kv         *fakeHeartbeatKV
	mu         sync.Mutex
	start, end int
}

func (w *reportWindow) onPublish(start bool) {
	n := len(w.kv.writes())
	w.mu.Lock()
	defer w.mu.Unlock()
	if start {
		w.start = n
	} else {
		w.end = n
	}
}

// refreshes is how many running refreshes of exec1 landed while the report was blocked.
func (w *reportWindow) refreshes() int {
	w.mu.Lock()
	start, end := w.start, w.end
	w.mu.Unlock()
	n := 0
	for _, hb := range w.kv.writes()[start:end] {
		if hb.State == heartbeatRunning && hb.ExecutionID == "exec1" {
			n++
		}
	}
	return n
}

// reportRunner is a runner over kv whose result publish waits hold and then returns pubErr. The
// service publishes once (no retries) so a failed report returns at once.
func reportRunner(t *testing.T, kv *fakeHeartbeatKV, hold time.Duration, pubErr error) (*Runner, *reportWindow) {
	t.Helper()
	w := &reportWindow{kv: kv}
	svc, err := message.NewMessageService(&reportJS{hold: hold, err: pubErr, onPublish: w.onPublish}, 5, 1, "RESULTS", "result")
	if err != nil {
		t.Fatal(err)
	}
	svc.SetLogger(zap.NewNop())
	r := newHeartbeatRunnerWithKV(kv)
	r.client = &client.Client{Messages: svc}
	r.processTimeout = time.Minute
	r.tracer = otel.Tracer("icarus/runner/test")
	return r, w
}

// unitResult is a successful result of the unit unitMsg builds.
func unitResult() message.Message {
	m := message.NewMessage()
	m.Workflow = &message.Workflow{WorkflowID: "wf1", RunID: "run1"}
	m.Payload = &message.Payload{ExecutionID: "exec1", NodeID: "node1", WorkflowID: "wf1", RunID: "run1",
		BlobReference: &message.BlobReference{URL: "blob://results/exec1", SizeBytes: 1}}
	return *m
}

func ackableUnit(t *testing.T) (*ackMsg, *message.Message) {
	t.Helper()
	hb, _ := unitMsg(t, 1, nil)
	jsMsg := &ackMsg{heartbeatMsg: hb}
	msg, err := message.FromJetStreamMsg(jsMsg)
	if err != nil {
		t.Fatal(err)
	}
	return jsMsg, msg
}

// reportHold is how long the tests' reports block: over six refresh intervals at the tests'
// 5 ms tick (a refresh every executionHeartbeatEveryNTicks ticks).
const reportHold = 100 * time.Millisecond

// assertNoWriteAfter fails if any claim write lands after the entry reached state.
func assertNoWriteAfter(t *testing.T, kv *fakeHeartbeatKV, state string) {
	t.Helper()
	writes := kv.writes()
	time.Sleep(10 * executionHeartbeatEveryNTicks * 5 * time.Millisecond) // about 10 refresh ticks
	after := kv.writes()
	if len(after) != len(writes) {
		t.Fatalf("%d claim writes after the entry turned %s, want none", len(after)-len(writes), state)
	}
	if last := after[len(after)-1]; last.State != state {
		t.Fatalf("last claim write = %+v, want %s", last, state)
	}
}

// The claim is refreshed while the result is reported (the report can take minutes; a claim with
// no write for claimStaleAfter is taken over by another delivery), turns "done" after it, and is
// not refreshed after "done".
func TestClaimRefreshedWhileReporting(t *testing.T) {
	withShortHeartbeat(t, 5*time.Millisecond)
	kv := &fakeHeartbeatKV{}
	r, w := reportRunner(t, kv, reportHold, nil)
	r.processor = funcProcessor(func(context.Context, *message.Message) (message.Message, error) {
		return unitResult(), nil
	})
	jsMsg, msg := ackableUnit(t)

	if err := r.processMessage(context.Background(), msg); err != nil {
		t.Fatalf("processMessage: %v", err)
	}
	if jsMsg.acks.Load() != 1 {
		t.Fatalf("acks = %d, want 1 (the result was reported)", jsMsg.acks.Load())
	}
	if got := w.refreshes(); got < 2 {
		t.Fatalf("claim refreshes during the report = %d, want at least 2 (it blocked %s, refresh every %s)",
			got, reportHold, executionHeartbeatEveryNTicks*5*time.Millisecond)
	}
	if hb, _ := kv.entry(t, claimTestKey); hb.State != heartbeatDone || hb.ExecutionID != "exec1" {
		t.Fatalf("entry = %+v, want exec1 done", hb)
	}
	assertNoWriteAfter(t, kv, heartbeatDone)
}

// The kept-result path (a unit already executed here whose result could not be published) also
// keeps the claim fresh while its report runs.
func TestKeptResultReportRefreshesClaim(t *testing.T) {
	withShortHeartbeat(t, 5*time.Millisecond)
	kv := &fakeHeartbeatKV{}
	r, w := reportRunner(t, kv, reportHold, nil)
	r.processor = funcProcessor(func(context.Context, *message.Message) (message.Message, error) {
		t.Error("a unit with a kept result must not run again")
		return message.Message{}, errors.New("ran again")
	})
	r.keepUnpublished("exec1", unitResult())
	jsMsg, msg := ackableUnit(t)

	if err := r.processMessage(context.Background(), msg); err != nil {
		t.Fatalf("processMessage: %v", err)
	}
	if jsMsg.acks.Load() != 1 {
		t.Fatalf("acks = %d, want 1 (the kept result was reported)", jsMsg.acks.Load())
	}
	if got := w.refreshes(); got < 2 {
		t.Fatalf("claim refreshes during the kept result's report = %d, want at least 2", got)
	}
	if hb, _ := kv.entry(t, claimTestKey); hb.State != heartbeatDone {
		t.Fatalf("entry = %+v, want done", hb)
	}
	assertNoWriteAfter(t, kv, heartbeatDone)
}

// A report that fails transiently keeps the claim fresh while it runs, then the refresh stops
// before the entry turns "retrying", and nothing refreshes it after.
func TestFailedReportStopsRefreshBeforeRetrying(t *testing.T) {
	withShortHeartbeat(t, 5*time.Millisecond)
	kv := &fakeHeartbeatKV{}
	r, w := reportRunner(t, kv, reportHold, fmt.Errorf("publish: %w", syscall.ECONNRESET))
	r.processor = funcProcessor(func(context.Context, *message.Message) (message.Message, error) {
		return unitResult(), nil
	})
	jsMsg, msg := ackableUnit(t)

	if err := r.processMessage(context.Background(), msg); !errors.Is(err, message.ErrResultNotPublished) {
		t.Fatalf("processMessage err = %v, want ErrResultNotPublished", err)
	}
	if got := w.refreshes(); got < 2 {
		t.Fatalf("claim refreshes during the failed report = %d, want at least 2", got)
	}
	if hb, _ := kv.entry(t, claimTestKey); hb.State != heartbeatRetrying || hb.RetryAt == "" {
		t.Fatalf("entry = %+v, want retrying with a retry time", hb)
	}
	if naks := jsMsg.delayedNaks(); len(naks) != 1 {
		t.Fatalf("delayed naks = %v, want one (the retry)", naks)
	}
	assertNoWriteAfter(t, kv, heartbeatRetrying)
}
