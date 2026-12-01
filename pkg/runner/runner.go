// Package runner provides a concurrent message processing framework using NATS JetStream.
// It allows processing messages from a stream with configurable batch sizes and worker-pool-based concurrency,
// with built-in success and error reporting capabilities.
package runner

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	icarusnats "github.com/wehubfusion/Icarus/internal/nats"
	internaltracing "github.com/wehubfusion/Icarus/internal/tracing"
	"github.com/wehubfusion/Icarus/pkg/client"
	"github.com/wehubfusion/Icarus/pkg/message"
	"github.com/wehubfusion/Icarus/pkg/storage"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

// Processor defines the interface for message processing implementations.
//
// Goroutine safety: the runner invokes Process concurrently from multiple
// worker goroutines. Implementations MUST be safe for concurrent use. Shared
// state (e.g. gRPC clients, connection pools, caches) must use locks or be
// immutable after construction.
//
// Return semantics:
//   - nil error → processing succeeded; the runner calls ReportSuccess and
//     ACKs the NATS message.
//   - non-nil error → processing failed. A transient error (see
//     message.IsTransientError) with delivery attempts left is
//     retried: the message is nak'd with a backoff delay (5s, 15s, 30s, 60s)
//     and nothing is reported. On the last attempt, or for a permanent error,
//     the runner calls ReportError, which publishes the failed result once and
//     acks (permanent) or terminates (transient) the message, then invokes
//     ProcessFailureObserver.
//   - ErrHandOff (wrapped or not), while HandOffAllowed(ctx) → the unit is handed
//     to another replica without using a delivery attempt (see ErrHandOff).
//
// Context: the ctx passed to Process is derived from the runner's main context
// with an additional processTimeout deadline. When processTimeout fires,
// ctx.Err() == context.DeadlineExceeded. Check ctx.Err() before long
// operations to avoid unnecessary work after cancellation.
type Processor interface {
	Process(ctx context.Context, msg *message.Message) (message message.Message, err error)
}

// ProcessFailureObserver is called after ReportError publishes a failed result:
// once per unit, for a permanent error or for a transient error on its last
// delivery attempt. Transient failures that are retried do not invoke it.
//
// Typical use: emit a node.ended Argus observation event with HasError=true
// (see pkg/runner/argus/observer.go for the standard implementation).
//
// Idempotency: the observer MAY be called more than once for the same message
// when JetStream redelivers the message after an AckWait timeout. Implementations
// MUST be idempotent or tolerate duplicate invocations (e.g. use the message
// dedup key as the Argus event ID).
//
// Return errors only for logging; the runner does not retry the observer and
// does not change the NATS ack outcome based on the observer's return value.
type ProcessFailureObserver func(ctx context.Context, msg *message.Message, processErr error) error

// Metadata keys the runner sets on msg.Metadata when processErr carries EmbeddedFailureDetail,
// so a registered ProcessFailureObserver (e.g. pkg/runner/argus's) can tell a structured
// embedded-node failure apart from a plugin failing before its embedded subflow ever ran.
const (
	MetaEmbedFailedNodeID = "embed_failed_node_id"
	MetaEmbedRootCause    = "embed_root_cause"
)

// EmbeddedFailureDetail is implemented by an error that names which embedded node inside an
// execution unit actually failed. A plugin's embedded-node runtime (e.g. Icarus's own
// pkg/embedded/runtime, wrapped by a plugin's error type) already emits its own node.ended for
// every embedded node it processed before returning such an error; the runner reads this
// interface via errors.As so a ProcessFailureObserver can skip re-emitting (and so overwriting)
// those nodes' real statuses, rather than blanket-marking the whole unit failed.
type EmbeddedFailureDetail interface {
	EmbeddedFailureDetail() (failedNodeID, rootCause string)
}

// RunnerOption configures a Runner at construction time.
// Options are applied after the Runner struct is initialised and after stream/consumer
// existence is verified, so option closures may safely reference the resolved config.
type RunnerOption func(*Runner)

// WithProcessFailureObserver registers a ProcessFailureObserver that is called after
// every successful ReportError. Without this option, processing failures are logged but
// no Argus node.ended event is emitted, which causes nodes to remain in the "running"
// state in Athena and may cause Hermes trigger-sync to hang indefinitely waiting for
// the node-ended manifest entry.
//
// Use pkg/runner/argus.NewProcessFailureObserver for the standard Argus implementation.
func WithProcessFailureObserver(obs ProcessFailureObserver) RunnerOption {
	return func(r *Runner) {
		r.processFailureObserver = obs
	}
}

// UnitObserver is told when each unit enters and leaves Process, for metrics. runner is the
// stream name, a small bounded set; never pass ids as labels. Calls are made on the worker
// goroutine and must not block.
type UnitObserver interface {
	UnitStarted(runner string, queueWait time.Duration, inputBytes int64)
	UnitFinished(runner string, d time.Duration, err error, outputBytes int64)
}

// WithUnitObserver registers a UnitObserver.
func WithUnitObserver(obs UnitObserver) RunnerOption {
	return func(r *Runner) {
		r.unitObserver = obs
	}
}

// payloadBytes is the size a message reports for its payload: the blob reference's.
func payloadBytes(p *message.Payload) int64 {
	if p == nil || p.BlobReference == nil {
		return 0
	}
	return p.BlobReference.SizeBytes
}

// WithConsumerFilterSubject sets the JetStream consumer FilterSubject (tenant/default routing).
func WithConsumerFilterSubject(filterSubject string) RunnerOption {
	return func(r *Runner) {
		r.consumerFilterSubject = filterSubject
	}
}

// Runner manages concurrent message processing from a NATS JetStream consumer.
// It pulls only as many messages as it has idle workers and hands each straight to one, with
// automatic success and error reporting to the RESULTS stream. A message the runner cannot
// start yet stays undelivered in the stream: no ack deadline runs on it, no delivery attempt is
// used, and another replica with a free worker can take it.
//
// Goroutine safety: Runner itself is not safe for concurrent Start/Stop calls.
// Call Run once per Runner instance. Run is safe to call from a single
// goroutine; all internal concurrency is managed by the runner's worker pool.
//
// Cancellation: cancel the context passed to Run to initiate graceful shutdown.
// Run drains the job channel and waits for all in-flight Process calls to
// complete before returning. In-flight messages are allowed to finish; new
// pulls stop immediately on context cancellation. If a process context
// deadline (processTimeout) fires during shutdown, the worker logs a warning
// and reports the error, then the drain continues.
//
// Worker pool size: resolved at construction from Config.WorkerCount,
// ICARUS_RUNNER_WORKERS env, ICARUS_RUNNER_WORKER_MULTIPLIER × GOMAXPROCS,
// or GOMAXPROCS as the fallback (in that order). With WithGate there is no pool:
// the runner takes work as the Gate admits it and runs each unit in its own goroutine.
type Runner struct {
	client                *client.Client
	processor             Processor
	stream                string
	consumer              string
	consumerFilterSubject string
	batchSize             int
	logger                *zap.Logger
	processTimeout        time.Duration
	tracer                trace.Tracer
	tracingShutdown       func(context.Context) error
	config                Config
	jobChan               chan *message.Message
	// idle holds one token per worker that is free to take a message. The fetch loop takes
	// tokens before it fetches and asks for no more messages than it holds; a worker returns its
	// token when it finishes a message.
	idle chan struct{}
	// maxDeliver is the consumer's MaxDeliver, read when the consumer is resolved. It decides
	// whether a transient failure is retried or reported as final (see retryPolicy).
	maxDeliver             atomic.Int64
	processFailureObserver ProcessFailureObserver
	unitObserver           UnitObserver
	// heartbeatKV is the EXECUTION_HEARTBEATS bucket used for the liveness heartbeat and the
	// claim-per-execution-unit idempotency check (see startAckHeartbeat and claimExecutionUnit).
	// Use heartbeats(ctx), which reopens it when it is missing or bound to a connection the client
	// has since replaced. When it still cannot be used, the claim fails closed: the unit waits
	// rather than risk running twice (workplan infra-fault-tolerance, D5).
	heartbeatKV   jetstream.KeyValue
	heartbeatMu   sync.Mutex
	heartbeatConn *nats.Conn

	// unpublished holds the result of each unit that succeeded but whose result could not be
	// published, by execution id, so its redelivery publishes that result instead of running the
	// unit again (keepUnpublished).
	unpublishedMu    sync.Mutex
	unpublished      map[string]message.Message
	unpublishedOrder []string

	// local remembers the executions this process is handling or has finished, so a redelivery of
	// one is neither run concurrently nor run again (see processMessage).
	localMu    sync.Mutex
	local      map[string]int
	localOrder []string

	// busySince holds, per worker, the UnixNano time it took its current message, or 0 while it
	// is idle. The watchdog reads it to tell a runner whose workers are all busy (nothing to
	// fetch for) from one that has stopped fetching, and to spot a worker that never returns.
	busySince []atomic.Int64
	// lastProgress is the UnixNano time of the last successful fetch or finished unit.
	lastProgress atomic.Int64
	// running is true from the start of Run until its context ends; Health reports no stall
	// outside it, so a pod that is draining is not restarted for not fetching.
	running atomic.Bool
	// dropConsumer asks the fetch loop to resolve the consumer again on its next iteration. Set
	// by the watchdog.
	dropConsumer atomic.Bool
	// connected reports whether the NATS connection is up; nil means r.client.IsConnected.
	// A seam for tests, which have no real connection.
	connected func() bool

	// gate, when set, replaces the worker pool: the fetch loop takes only what it admits and runs
	// each unit in its own goroutine (see WithGate).
	gate Gate
	// gateWaiting is true while the fetch loop waits on the gate. The process is then at capacity,
	// so the runner has nothing to fetch for and is not stalled.
	gateWaiting atomic.Bool
	// inFlight holds, in gated mode, the UnixNano start time of each unit being processed, by a
	// sequence number. It plays the role busySince plays for the worker pool.
	inFlightMu  sync.Mutex
	inFlight    map[uint64]int64
	inFlightSeq uint64
	// republish publishes a handed-off unit; nil means the client's JetStream. A seam for tests.
	republish publishMsgFunc
}

// Config controls runner worker pool behavior.
type Config struct {
	// WorkerCount is the number of concurrent worker goroutines processing messages.
	// If 0 or less, it will be resolved from env or CPU count.
	WorkerCount int

	// QueueSize is ignored. The runner used to buffer fetched messages in a queue of this
	// size; it now fetches only as many messages as it has idle workers, so nothing waits
	// inside the runner. Kept so existing callers compile.
	//
	// Deprecated: no effect since v0.28.0.
	QueueSize int

	// StallTimeout is how long the runner may go without a successful fetch, while it has an
	// idle worker and its NATS connection is up, before the watchdog logs an error, resolves the
	// consumer again and Health reports the runner stalled. If 0, it is resolved from the
	// ICARUS_RUNNER_STALL_TIMEOUT env (a Go duration, e.g. "2m"), else defaultStallTimeout.
	// Negative disables the watchdog.
	StallTimeout time.Duration
}

// defaultStallTimeout is the StallTimeout used when neither Config nor env sets one. An idle
// runner completes a fetch every fetchMaxWait (10 s), so two minutes without one is far outside
// normal operation.
const defaultStallTimeout = 2 * time.Minute

// DefaultConfig provides baseline values resolved at runtime.
func DefaultConfig() Config {
	return Config{
		WorkerCount: 0,
		QueueSize:   0,
	}
}

func (c Config) withDefaults() Config {
	return Config{
		WorkerCount:  resolveWorkerCount(c.WorkerCount),
		QueueSize:    c.QueueSize,
		StallTimeout: resolveStallTimeout(c.StallTimeout),
	}
}

func resolveStallTimeout(configured time.Duration) time.Duration {
	if configured != 0 {
		return configured
	}
	if v := os.Getenv("ICARUS_RUNNER_STALL_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d != 0 {
			return d
		}
	}
	return defaultStallTimeout
}

func resolveWorkerCount(configured int) int {
	if configured > 0 {
		return configured
	}

	if v := getEnvInt("ICARUS_RUNNER_WORKERS", 0); v > 0 {
		return v
	}
	if mult := getEnvInt("ICARUS_RUNNER_WORKER_MULTIPLIER", 0); mult > 0 {
		workers := runtime.GOMAXPROCS(0) * mult
		if workers > 0 {
			return workers
		}
	}

	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		return 1
	}
	return workers
}

func getEnvInt(key string, defaultValue int) int {
	val := os.Getenv(key)
	if val == "" {
		return defaultValue
	}
	parsed, err := strconv.Atoi(val)
	if err != nil {
		return defaultValue
	}
	return parsed
}

// NewRunner creates a new Runner instance with a connected client and stream/consumer configuration.
// The client must already be connected before creating the runner.
// The processor must implement the Processor interface for message handling.
// batchSize caps how many messages one fetch asks for. A fetch never asks for more messages
// than the runner has idle workers, so batchSize only matters when it is smaller than that.
// processTimeout specifies the maximum time allowed for processing a single message.
// logger is the zap logger instance for structured logging.
// tracingConfig is optional - if nil, no tracing will be set up. If provided, tracing will be automatically configured and cleaned up.
// cfg controls worker pool sizing; if nil, DefaultConfig() is used.
// opts apply additional configuration (e.g. WithProcessFailureObserver).
// Returns an error if any of the parameters are invalid.
func NewRunner(client *client.Client, processor Processor, stream, consumer string, batchSize int, processTimeout time.Duration, logger *zap.Logger, tracingConfig *TracingConfig, cfg *Config, opts ...RunnerOption) (*Runner, error) {
	if client == nil {
		return nil, errors.New("client cannot be nil")
	}
	if processor == nil {
		return nil, errors.New("processor cannot be nil")
	}
	if stream == "" {
		return nil, errors.New("stream name cannot be empty")
	}
	if consumer == "" {
		return nil, errors.New("consumer name cannot be empty")
	}
	if batchSize <= 0 {
		return nil, errors.New("batchSize must be greater than 0")
	}
	if processTimeout <= 0 {
		return nil, errors.New("processTimeout must be greater than 0")
	}
	if logger == nil {
		return nil, errors.New("logger cannot be nil")
	}

	config := DefaultConfig()
	if cfg != nil {
		config = *cfg
	}
	config = config.withDefaults()

	runner := &Runner{
		client:         client,
		processor:      processor,
		stream:         stream,
		consumer:       consumer,
		batchSize:      batchSize,
		processTimeout: processTimeout,
		logger:         logger,
		tracer:         otel.Tracer("icarus/runner"),
		config:         config,
		jobChan:        make(chan *message.Message, config.WorkerCount),
		idle:           make(chan struct{}, config.WorkerCount),
		busySince:      make([]atomic.Int64, config.WorkerCount),
	}
	for i := 0; i < config.WorkerCount; i++ {
		runner.idle <- struct{}{}
	}
	if config.QueueSize > 0 {
		logger.Info("runner Config.QueueSize is ignored: the runner fetches only as many messages as it has idle workers",
			zap.String("stream", stream), zap.String("consumer", consumer), zap.Int("queue_size", config.QueueSize))
	}

	for _, opt := range opts {
		opt(runner)
	}
	if runner.gate != nil && cfg != nil && cfg.WorkerCount > 0 {
		logger.Info("runner Config.WorkerCount is ignored: the runner takes work as its Gate admits it",
			zap.String("stream", stream), zap.String("consumer", consumer), zap.Int("worker_count", cfg.WorkerCount))
	}

	// Ensure the stream and consumer exist, create them if necessary
	//
	// A verify-only client (Client.SetVerifyOnly) may not create the stream. A missing one is then
	// not fatal: the platform creates it, and the consume loop below keeps resolving the consumer
	// with backoff and creates the durable once the stream is there.
	ensureCtx := context.Background()
	verifyOnly := client.Messages.VerifyOnly()
	streamReady := true
	if err := client.Messages.EnsureStream(ensureCtx, stream); err != nil {
		if !verifyOnly || !errors.Is(err, message.ErrVerifyOnlyStreamMissing) {
			return nil, fmt.Errorf("failed to ensure stream '%s' exists: %w", stream, err)
		}
		streamReady = false
		logger.Warn("JetStream stream does not exist yet and this runner may not create it; waiting for the platform to create it",
			zap.String("stream", stream),
			zap.String("consumer", consumer))
	}

	if streamReady {
		if err := client.Messages.EnsureConsumer(ensureCtx, stream, consumer, runner.consumerFilterSubject); err != nil {
			return nil, fmt.Errorf("failed to ensure consumer '%s' exists: %w", consumer, err)
		}
	}

	// Ensure the EXECUTION_HEARTBEATS KV bucket exists. Multiple runners (multiple plugins,
	// multiple replicas) race this at startup; treat "already exists" as success, the same way
	// EnsureConsumer above tolerates an existing durable. A missing bucket must not stop the
	// runner from processing messages — heartbeatKV stays nil and both the heartbeat write and
	// the claim check degrade gracefully (see startAckHeartbeat and claimExecutionUnit).
	//
	// client.JetStream() can be a nil jetstream.JetStream (e.g. client.NewClientWithJSContext,
	// a test-only constructor that never sets the underlying js handle); calling a method on a
	// nil interface panics, so guard it the same way a real KV-unreachable error is handled.
	if client.JetStream() == nil {
		logger.Warn("JetStream handle not available; EXECUTION_HEARTBEATS heartbeat and claim disabled for this runner")
	} else if kv, err := client.JetStream().KeyValue(ensureCtx, executionHeartbeatBucket); err == nil {
		runner.heartbeatKV = runner.guardHeartbeats(kv, client.Connection())
		runner.heartbeatConn = client.Connection()
	} else if errors.Is(err, jetstream.ErrBucketNotFound) && verifyOnly {
		// Zeus creates the bucket at startup; heartbeatBucket opens it once it is there.
		logger.Warn("EXECUTION_HEARTBEATS bucket does not exist and this runner may not create it; heartbeat and claim disabled until it appears")
	} else if errors.Is(err, jetstream.ErrBucketNotFound) {
		kv, createErr := client.JetStream().CreateKeyValue(ensureCtx, message.HeartbeatBucketConfig())
		if createErr == nil {
			runner.heartbeatKV = runner.guardHeartbeats(kv, client.Connection())
			runner.heartbeatConn = client.Connection()
		} else if errors.Is(createErr, jetstream.ErrBucketExists) {
			if kv, getErr := client.JetStream().KeyValue(ensureCtx, executionHeartbeatBucket); getErr == nil {
				runner.heartbeatKV = runner.guardHeartbeats(kv, client.Connection())
				runner.heartbeatConn = client.Connection()
			} else {
				logger.Warn("EXECUTION_HEARTBEATS bucket exists but could not be opened; heartbeat and claim disabled for this runner", zap.Error(getErr))
			}
		} else {
			logger.Warn("Failed to create EXECUTION_HEARTBEATS bucket; heartbeat and claim disabled for this runner", zap.Error(createErr))
		}
	} else {
		logger.Warn("Failed to reach EXECUTION_HEARTBEATS bucket; heartbeat and claim disabled for this runner", zap.Error(err))
	}

	// Setup tracing if configuration is provided
	if tracingConfig != nil {
		ctx := context.Background()
		internalCfg := tracingConfig.toInternalConfig()
		shutdown, err := internaltracing.SetupTracing(ctx, internalCfg, logger)
		if err != nil {
			logger.Warn("Failed to setup tracing, continuing without tracing", zap.Error(err))
		} else {
			runner.tracingShutdown = shutdown
			logger.Info("Tracing setup complete",
				zap.String("service", tracingConfig.ServiceName),
				zap.String("endpoint", tracingConfig.OTLPEndpoint))
		}
	}

	return runner, nil
}

// Close gracefully shuts down the runner and cleans up resources including tracing.
// This should be called when the runner is no longer needed.
func (r *Runner) Close() error {
	if r.tracingShutdown != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := r.tracingShutdown(ctx); err != nil {
			r.logger.Error("Error shutting down tracing", zap.Error(err))
			return err
		}
		r.logger.Info("Tracing shutdown complete")
	}

	return nil
}

// fetchMaxWait bounds one fetch request: the server holds the pull this long, and nats.go stops
// reading its replies one second after that. A message the server sends once the client has
// stopped reading is lost to that delivery: it is redelivered only after AckWait (30 s), and
// MaxDeliver (5) such losses strand the unit. At 1 s (it was cut from 5 s), any round trip over
// about 2 s lost even a message sent at once, and under 1 to 3 s of latency every unit queued in
// those minutes burned its five deliveries (chaos CN-06, 10/10/2026). At 10 s a round trip up to
// about 11 s is safe for those, and only a message that arrives at the very end of an idle pull
// is exposed.
//
// A fetch returns as soon as it has the messages it asked for, so the wait only applies while
// there is no backlog: freed workers do not wait for work that exists. The cost is a shutdown
// that may wait up to this long for the open fetch, and server heartbeats on the pull (nats.go
// enables them for waits of 10 s or more), which also bring a dead pull to light sooner.
var fetchMaxWait = 10 * time.Second

// Run starts the message processing pipeline and blocks until shutdown completes.
//
// Startup: Run launches WorkerCount worker goroutines and one fetch goroutine. The fetch
// goroutine waits until at least one worker is idle, fetches up to that many messages (capped
// at batchSize) and hands each straight to a worker. With a Gate there are no workers: the fetch
// goroutine waits until the gate admits at least one unit, fetches up to that many, and starts a
// goroutine per message. It never holds a message no worker can
// start, so every delivered message is processed at once, under its ack heartbeat. Work that
// cannot start yet waits undelivered in the stream, where no ack deadline runs and no delivery
// attempt is used, and where another replica with a free worker can take it.
//
// Shutdown — cancel the context to stop: fetching stops, and Run returns once every in-flight
// Process call has returned. A message fetched but not yet started when shutdown begins is
// nak'd so another replica can take it at once. Each Process call is bounded by processTimeout,
// which bounds the drain.
//
// Error handling on fetch failures: a deleted or missing consumer is resolved again (and
// created again if it no longer exists), and a dead transport reconnects, with exponential
// backoff (100 ms → 5 s). The consumer is also resolved again whenever the client's connection
// is replaced, since a consumer handle stays bound to the connection it was resolved on.
//
// Watchdog: while Config.StallTimeout is positive, a goroutine checks that the loop keeps
// fetching. A stall is logged at Error, the consumer is resolved again, and Health reports it
// until fetching resumes (see Health).
//
// Return values:
//   - context.Canceled / context.DeadlineExceeded — normal shutdown path when
//     the caller cancels ctx.
//
// There is no separate Stop method. Stopping is always done by cancelling the
// context passed to Run.
func (r *Runner) Run(ctx context.Context) error {
	var (
		backgroundWG sync.WaitGroup
		processWG    sync.WaitGroup
	)

	r.lastProgress.Store(time.Now().UnixNano())
	r.running.Store(true)

	// Start workers. A gated runner has none: each unit runs in its own goroutine (runUnit).
	if r.gate == nil {
		for i := 0; i < r.config.WorkerCount; i++ {
			processWG.Add(1)
			go func(id int) {
				defer processWG.Done()
				r.worker(ctx, id)
			}(i)
		}
	}

	// toUnit wraps a fetched JetStream message, or naks it and returns nil when it is malformed.
	toUnit := func(jsMsg jetstream.Msg) *message.Message {
		msg, err := message.FromJetStreamMsg(jsMsg)
		if err != nil {
			deliverCount := ""
			if md, mdErr := jsMsg.Metadata(); mdErr == nil && md != nil {
				deliverCount = strconv.FormatUint(md.NumDelivered, 10)
			}
			r.logger.Warn("Dropping malformed consumed message; NAK for redelivery",
				zap.String("stream", r.stream),
				zap.String("consumer", r.consumer),
				zap.String("subject", jsMsg.Subject()),
				zap.String("jetstream_deliver_count", deliverCount),
				zap.Error(err))
			_ = jsMsg.Nak()
			return nil
		}
		if msg.Metadata == nil {
			msg.Metadata = make(map[string]string)
		}
		if _, ok := msg.Metadata[message.MetaIcarusEnqueueUnixMs]; !ok {
			msg.WithMetadata(message.MetaIcarusEnqueueUnixMs, fmt.Sprintf("%d", time.Now().UnixMilli()))
		}
		return msg
	}

	// handleMsg hands a fetched message to a worker, or in gated mode starts its goroutine. The
	// caller holds an idle token or a gate slot for it, so the hand-over does not wait. It reports
	// whether the message was taken; when it was not, the caller returns the token or slot. A
	// message that is not a unit of work from this runner's consumer (admitDelivery) is refused
	// before it is read.
	handleMsg := func(jsMsg jetstream.Msg, filters []string) bool {
		if !r.admitDelivery(jsMsg, filters) {
			return false
		}
		msg := toUnit(jsMsg)
		if msg == nil {
			return false
		}
		if r.gate != nil {
			processWG.Add(1)
			go func() {
				defer processWG.Done()
				r.runUnit(ctx, msg)
			}()
			return true
		}
		select {
		case r.jobChan <- msg:
			return true
		case <-ctx.Done():
			// Shutting down before a worker took it: hand it back so another replica can.
			_ = jsMsg.Nak()
			return false
		}
	}

	backgroundWG.Add(1)
	go func() {
		defer backgroundWG.Done()
		r.watchdog(ctx)
	}()

	if obs, ok := r.unitObserver.(ConsumerObserver); ok {
		backgroundWG.Add(1)
		go func() {
			defer backgroundWG.Done()
			r.observeConsumer(ctx, obs)
		}()
	}

	// Start the fetch goroutine.
	backgroundWG.Add(1)
	go func() {
		defer backgroundWG.Done()

		backoffDelay := 100 * time.Millisecond
		maxBackoff := 5 * time.Second

		// waitBackoff sleeps for the current backoff delay (doubling it up to
		// maxBackoff) unless the context is cancelled first.
		waitBackoff := func() bool {
			select {
			case <-time.After(backoffDelay):
				if backoffDelay < maxBackoff {
					backoffDelay *= 2
				}
				return true
			case <-ctx.Done():
				return false
			}
		}

		var (
			cons jetstream.Consumer
			// consConn is the client's connection when cons was resolved. A consumer handle
			// fetches over that connection for as long as it lives, so once the client replaces
			// it (tryReconnectNATS, from this loop, a worker or another runner sharing the
			// client) cons is resolved again, or it keeps fetching over a connection that is
			// closed or abandoned.
			consConn *nats.Conn
			// filters are the subjects cons delivers, read when it is resolved (admitDelivery).
			filters []string
			// want is how many units a gated fetch asks for: as many as the consumer reported
			// still waiting after the last fetch (up to batchSize), or 1 when nothing is, so an
			// idle runner's open pull holds one slot rather than a batch.
			want = 1
		)
		for {
			if ctx.Err() != nil {
				r.logger.Info("Shutting down message processor...")
				return
			}

			if r.dropConsumer.Swap(false) && cons != nil {
				cons = nil
			}
			if cons != nil && r.client.Connection() != consConn {
				r.logger.Info("NATS connection was replaced; resolving the JetStream consumer again",
					zap.String("stream", r.stream),
					zap.String("consumer", r.consumer))
				cons = nil
			}

			if cons == nil {
				conn := r.client.Connection()
				c, err := r.client.Messages.GetConsumer(ctx, r.stream, r.consumer)
				if err != nil {
					if ctx.Err() != nil {
						r.logger.Debug("Message consuming stopped due to context cancellation")
						return
					}
					r.logger.Error("Error resolving JetStream consumer", zap.Error(err))
					if errors.Is(err, jetstream.ErrStreamNotFound) {
						// The stream itself is gone (lost with the server's store, or not loaded at a
						// restart): recreate it, then the consumer below. Retrying the resolve alone
						// can never succeed, and the runner stopped consuming for the life of the
						// process.
						if ensureErr := r.client.Messages.EnsureStream(ctx, r.stream); errors.Is(ensureErr, message.ErrVerifyOnlyStreamMissing) {
							r.logger.Warn("JetStream stream does not exist and this runner may not create it; waiting for the platform to create it",
								zap.String("stream", r.stream))
						} else if ensureErr != nil {
							r.logger.Error("Failed to create the missing JetStream stream again",
								zap.String("stream", r.stream),
								zap.Error(ensureErr))
						} else {
							r.logger.Warn("JetStream stream was missing; created it again",
								zap.String("stream", r.stream))
							err = jetstream.ErrConsumerNotFound
						}
					}
					if errors.Is(err, jetstream.ErrConsumerNotFound) {
						// Deleted while the runner was up (lost in a server restart, or removed by
						// its InactiveThreshold): resolving it again can never succeed, so create it
						// the way NewRunner did.
						if ensureErr := r.client.Messages.EnsureConsumer(ctx, r.stream, r.consumer, r.consumerFilterSubject); ensureErr != nil {
							r.logger.Error("Failed to create the missing JetStream consumer again",
								zap.String("stream", r.stream),
								zap.String("consumer", r.consumer),
								zap.Error(ensureErr))
						} else {
							r.logger.Warn("JetStream consumer was missing; created it again",
								zap.String("stream", r.stream),
								zap.String("consumer", r.consumer))
						}
					}
					if icarusnats.IsTransportError(err) || !r.isConnected() {
						if r.tryReconnectNATS() {
							backoffDelay = 100 * time.Millisecond
						}
					}
					if !waitBackoff() {
						return
					}
					continue
				}
				cons = c
				consConn = conn
				filters = consumerFilters(cons, r.consumerFilterSubject)
				r.recordMaxDeliver(cons)
				r.logger.Info("JetStream fetch started",
					zap.String("stream", r.stream),
					zap.String("consumer", r.consumer),
					zap.Bool("gated", r.gate != nil),
					zap.Int("worker_count", r.config.WorkerCount),
					zap.Int("batch_size", r.batchSize),
					zap.Int64("max_deliver", r.maxDeliver.Load()))
				backoffDelay = 100 * time.Millisecond
			}

			taken, ok := r.takeSlots(ctx, want)
			if !ok {
				r.logger.Info("Shutting down message processor...")
				return
			}

			batch, err := cons.Fetch(taken, jetstream.FetchMaxWait(fetchMaxWait))
			if err != nil {
				r.returnSlots(taken)
				if ctx.Err() != nil {
					return
				}
				if r.handleFetchError(err, &cons) && !waitBackoff() {
					return
				}
				continue
			}

			handed := 0
			var (
				pendingAfter uint64
				sawPending   bool
			)
			for jsMsg := range batch.Messages() {
				if md, mdErr := jsMsg.Metadata(); mdErr == nil && md != nil {
					pendingAfter, sawPending = md.NumPending, true
				}
				if handleMsg(jsMsg, filters) {
					handed++
				}
			}
			r.returnSlots(taken - handed)
			// Ask next for what is waiting: the last message's NumPending is how many the consumer
			// still has undelivered. A fetch for more than is waiting stays open for fetchMaxWait,
			// holding gate slots for work that is not there and taking whatever arrives meanwhile,
			// however busy the process has become since the gate admitted it. With nothing waiting
			// the runner holds one slot in an open pull.
			switch {
			case handed == 0 || !sawPending || pendingAfter == 0:
				want = 1
			default:
				want = int(min(pendingAfter, uint64(r.batchSize)))
			}

			if berr := batch.Error(); berr != nil {
				if ctx.Err() != nil {
					return
				}
				if r.handleFetchError(berr, &cons) && !waitBackoff() {
					return
				}
				continue
			}
			r.lastProgress.Store(time.Now().UnixNano())
			backoffDelay = 100 * time.Millisecond
		}
	}()

	// Wait for all goroutines to finish or context cancellation
	done := make(chan struct{})
	go func() {
		defer close(done)
		backgroundWG.Wait()
	}()

	// Wait for completion or context cancellation
	select {
	case <-done:
		close(r.jobChan)
		processWG.Wait()
		r.nakUnstarted()
		r.logger.Info("Runner completed successfully")
		return nil
	case <-ctx.Done():
		backgroundWG.Wait()
		// Stop accepting new messages and drain workers
		close(r.jobChan)
		processWG.Wait()
		r.nakUnstarted()
		r.logger.Info("Runner stopped due to context cancellation")
		return ctx.Err()
	}
}

// takeIdle waits for at least one idle worker, then takes every other idle token available up
// to batchSize, and returns how many it took. It returns false when ctx ends first.
func (r *Runner) takeIdle(ctx context.Context) (int, bool) {
	select {
	case <-r.idle:
	case <-ctx.Done():
		return 0, false
	}
	n := 1
	for n < r.batchSize {
		select {
		case <-r.idle:
			n++
		default:
			return n, true
		}
	}
	return n, true
}

// returnIdle gives back n idle tokens the fetch loop took but did not use.
func (r *Runner) returnIdle(n int) {
	for i := 0; i < n; i++ {
		r.idle <- struct{}{}
	}
}

// takeSlots waits until the runner may take more work and returns how many units the next fetch
// may ask for. With a gate it asks the gate for up to want (capped at batchSize); without one it
// takes idle workers (takeIdle), and want is not used. It returns false when ctx ends first.
func (r *Runner) takeSlots(ctx context.Context, want int) (int, bool) {
	if r.gate == nil {
		return r.takeIdle(ctx)
	}
	want = max(1, min(want, r.batchSize))
	r.gateWaiting.Store(true)
	n, err := r.gate.Acquire(ctx, want)
	r.gateWaiting.Store(false)
	if err != nil || ctx.Err() != nil {
		if err == nil && n > 0 {
			r.gate.Release(n)
		}
		return 0, false
	}
	n = max(1, min(n, want))
	// Waiting on the gate is not a stall, and the watchdog must not count it as time without a
	// fetch once the loop moves on to the fetch it now makes.
	r.lastProgress.Store(time.Now().UnixNano())
	return n, true
}

// returnSlots gives back n slots takeSlots granted but the fetch did not use.
func (r *Runner) returnSlots(n int) {
	if n <= 0 {
		return
	}
	if r.gate != nil {
		r.gate.Release(n)
		return
	}
	r.returnIdle(n)
}

// runUnit processes one unit in gated mode and gives its gate slot back.
func (r *Runner) runUnit(ctx context.Context, msg *message.Message) {
	defer r.gate.Release(1)
	id := r.trackStart()
	if err := r.processMessage(ctx, msg); err != nil {
		r.logger.Error("Message processing failed", zap.Error(err))
	}
	r.trackEnd(id)
	r.lastProgress.Store(time.Now().UnixNano())
}

// trackStart records a gated unit as in flight and returns its id for trackEnd.
func (r *Runner) trackStart() uint64 {
	r.inFlightMu.Lock()
	defer r.inFlightMu.Unlock()
	if r.inFlight == nil {
		r.inFlight = make(map[uint64]int64)
	}
	r.inFlightSeq++
	r.inFlight[r.inFlightSeq] = time.Now().UnixNano()
	return r.inFlightSeq
}

func (r *Runner) trackEnd(id uint64) {
	r.inFlightMu.Lock()
	defer r.inFlightMu.Unlock()
	delete(r.inFlight, id)
}

// consumerObserveInterval is how often a runner whose observer implements ConsumerObserver reads
// its consumer's state. A var so tests can shorten it.
var consumerObserveInterval = 15 * time.Second

// observeConsumer reports the consumer's backlog to obs every consumerObserveInterval until ctx
// ends. A failed read is skipped: the next tick tries again.
func (r *Runner) observeConsumer(ctx context.Context, obs ConsumerObserver) {
	ticker := time.NewTicker(consumerObserveInterval)
	defer ticker.Stop()
	read := func() {
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		// Resolving the consumer is one CONSUMER.INFO request, and the handle caches its reply.
		cons, err := r.client.Messages.GetConsumer(readCtx, r.stream, r.consumer)
		if err != nil {
			return
		}
		info := cons.CachedInfo()
		if info == nil {
			return
		}
		obs.ConsumerObserved(r.stream, info.NumPending, info.NumAckPending)
	}
	read()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			read()
		}
	}
}

// handleFetchError logs a fetch failure and prepares the next attempt: a deleted or missing
// consumer is resolved again and a dead transport is reconnected. It reports whether the loop
// should back off before fetching again.
//
// A transport failure also drops the consumer. The handle is bound to the connection it was
// resolved on, and when that connection is closed tryReconnectNATS gives the client a new one,
// so keeping the handle would fail every fetch from then on without ever sending a pull.
func (r *Runner) handleFetchError(err error, cons *jetstream.Consumer) bool {
	transport := icarusnats.IsTransportError(err) || !r.isConnected()
	if isFatalConsumeError(err) || transport {
		r.logger.Error("JetStream fetch failure; resolving the consumer again",
			zap.String("stream", r.stream),
			zap.String("consumer", r.consumer),
			zap.Error(err))
		*cons = nil
	} else {
		r.logger.Warn("JetStream fetch error",
			zap.String("stream", r.stream),
			zap.String("consumer", r.consumer),
			zap.Error(err))
	}
	if transport {
		r.tryReconnectNATS()
	}
	return true
}

// workerStuckGrace is how long a worker may hold one unit past processTimeout before the
// watchdog counts it as stuck. It covers the bounded calls after Process returns: reporting the
// result (up to 10 minutes) and the heartbeat, retry and observer calls after it. A Process
// that ignores its context never returns, and its worker never takes another message. A var
// so tests can shorten it.
var workerStuckGrace = 15 * time.Minute

// Health reports whether the runner is pulling work. It returns nil while it is, before Run
// starts, once Run's context ends (a draining runner is not stalled), and while the NATS
// connection is down (an outage is the connection's to report, and restarting every replica
// for it would not help). Otherwise it returns an error naming the stall:
//   - no successful fetch for Config.StallTimeout while a worker was idle; or
//   - a worker holding one unit for longer than processTimeout plus workerStuckGrace.
//
// Hosts wire it into their liveness probe: the watchdog first resolves the consumer again, so a
// stall that clears within the probe's failure threshold does not restart the pod. Safe for
// concurrent use.
func (r *Runner) Health() error {
	if reason := r.stallReason(time.Now()); reason != "" {
		return fmt.Errorf("runner for stream %q consumer %q is stalled: %s", r.stream, r.consumer, reason)
	}
	return nil
}

// stallReason describes why the runner counts as stalled at now, or returns "" if it does not.
func (r *Runner) stallReason(now time.Time) string {
	if r.config.StallTimeout <= 0 || !r.running.Load() {
		return ""
	}
	busy, oldest := r.busyWorkers(now)
	if limit := r.processTimeout + workerStuckGrace; oldest > limit {
		return fmt.Sprintf("a worker has held one unit for %s, past processTimeout (%s) plus %s",
			oldest.Round(time.Second), r.processTimeout, workerStuckGrace)
	}
	if r.gate != nil {
		if r.gateWaiting.Load() {
			return "" // the process is at capacity: there is nothing to fetch for
		}
	} else if busy >= len(r.busySince) {
		return "" // every worker is busy within its deadline: there is nothing to fetch for
	}
	if !r.isConnected() {
		return ""
	}
	if since := now.Sub(time.Unix(0, r.lastProgress.Load())); since > r.config.StallTimeout {
		if r.gate != nil {
			return fmt.Sprintf("no successful fetch for %s with %d units in flight and the gate open",
				since.Round(time.Second), busy)
		}
		return fmt.Sprintf("no successful fetch for %s with %d of %d workers idle",
			since.Round(time.Second), len(r.busySince)-busy, len(r.busySince))
	}
	return ""
}

// busyWorkers returns how many workers (in gated mode, units) hold a message and how long the
// oldest has held its own.
func (r *Runner) busyWorkers(now time.Time) (busy int, oldest time.Duration) {
	if r.gate != nil {
		r.inFlightMu.Lock()
		defer r.inFlightMu.Unlock()
		for _, since := range r.inFlight {
			busy++
			if d := now.Sub(time.Unix(0, since)); d > oldest {
				oldest = d
			}
		}
		return busy, oldest
	}
	for i := range r.busySince {
		since := r.busySince[i].Load()
		if since == 0 {
			continue
		}
		busy++
		if d := now.Sub(time.Unix(0, since)); d > oldest {
			oldest = d
		}
	}
	return busy, oldest
}

func (r *Runner) isConnected() bool {
	if r.connected != nil {
		return r.connected()
	}
	return r.client != nil && r.client.IsConnected()
}

// watchdog checks stallReason every quarter of StallTimeout until ctx ends. On a stall it logs
// the runner's state at Error and asks the fetch loop to resolve the consumer again, at most once
// per StallTimeout while the stall lasts. It only observes the fetch loop: a loop blocked for
// good is reported through Health, for the host to restart the pod.
func (r *Runner) watchdog(ctx context.Context) {
	defer r.running.Store(false)
	if r.config.StallTimeout <= 0 {
		<-ctx.Done()
		return
	}
	interval := r.config.StallTimeout / 4
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var stalledAt, lastAction time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			reason := r.stallReason(now)
			if reason == "" {
				if !stalledAt.IsZero() {
					r.logger.Info("Runner is pulling again after a stall",
						zap.String("stream", r.stream),
						zap.String("consumer", r.consumer),
						zap.Duration("stalled_for", now.Sub(stalledAt)))
				}
				stalledAt, lastAction = time.Time{}, time.Time{}
				continue
			}
			if stalledAt.IsZero() {
				stalledAt = now
			}
			if !lastAction.IsZero() && now.Sub(lastAction) < r.config.StallTimeout {
				continue
			}
			lastAction = now
			busy, oldest := r.busyWorkers(now)
			r.logger.Error("Runner stalled: not pulling messages; resolving the JetStream consumer again",
				zap.String("stream", r.stream),
				zap.String("consumer", r.consumer),
				zap.String("reason", reason),
				zap.Bool("gated", r.gate != nil),
				zap.Int("idle_slots", len(r.idle)),
				zap.Int("in_flight", busy),
				zap.Int("worker_count", len(r.busySince)),
				zap.Duration("oldest_in_flight", oldest),
				zap.Duration("since_last_progress", now.Sub(time.Unix(0, r.lastProgress.Load()))),
				zap.Duration("stall_timeout", r.config.StallTimeout))
			r.dropConsumer.Store(true)
		}
	}
}

// nakUnstarted naks any message still waiting in jobChan after the workers stopped, so another
// replica can take it at once instead of after the ack deadline.
func (r *Runner) nakUnstarted() {
	for msg := range r.jobChan {
		_ = msg.Nak()
	}
}

// worker executes messages from the job channel until context cancellation or channel close,
// returning its idle token after each one so the fetch loop can take another message for it.
func (r *Runner) worker(ctx context.Context, id int) {
	r.logger.Debug("runner worker started", zap.Int("worker_id", id))
	for {
		select {
		case <-ctx.Done():
			r.logger.Debug("runner worker stopping due to context cancellation", zap.Int("worker_id", id))
			return
		case msg, ok := <-r.jobChan:
			if !ok {
				r.logger.Debug("runner worker stopping, job channel closed", zap.Int("worker_id", id))
				return
			}
			if id < len(r.busySince) {
				r.busySince[id].Store(time.Now().UnixNano())
			}
			if err := r.processMessage(ctx, msg); err != nil {
				r.logger.Error("Message processing failed", zap.Error(err))
			}
			if id < len(r.busySince) {
				r.busySince[id].Store(0)
			}
			r.lastProgress.Store(time.Now().UnixNano())
			r.idle <- struct{}{}
		}
	}
}

// backgroundWithSpan returns a fresh context.Background()-rooted context (so report/observer
// calls still go through even if the parent ctx is cancelled by a runner shutdown) that carries
// the given span's SpanContext, so a traceparent can still be Inject-ed from it. Trace linkage
// without cancellation coupling.
func backgroundWithSpan(span trace.Span) context.Context {
	return trace.ContextWithSpanContext(context.Background(), span.SpanContext())
}

// processMessage handles the actual message processing logic.
// It returns an error when message processing or result reporting fails.
// ackHeartbeatInterval is how often an in-flight message extends its ack deadline.
//
// EnsureConsumer creates durables without an explicit AckWait, so the NATS server default of
// 30s applies; 10s gives three chances to extend before that expires. It is deliberately not
// derived from consumer config: existing durables are never modified, so a deployed consumer's
// real AckWait cannot be assumed to match anything we would compute locally. A fixed interval
// comfortably under the smallest plausible AckWait is the safe choice.
//
// A var rather than a const so tests can shorten it; nothing outside this package writes it.
var ackHeartbeatInterval = 10 * time.Second

// executionHeartbeatBucket is the NATS KV bucket used for the liveness heartbeat Zeus's sweeper
// polls (see the temporal-removal plan's phase-2) and for the claim-per-execution-unit idempotency
// check in processMessage. New as of this change; nothing else in Icarus reads or writes it.
const executionHeartbeatBucket = message.ExecutionHeartbeatsBucket

// executionHeartbeatTTL is how long a heartbeat entry survives with no refresh. Three missed
// writes (executionHeartbeatEveryNTicks x ackHeartbeatInterval x 3 = 90s) before expiry, so a
// single missed KV write does not read as a dead pod.
const executionHeartbeatTTL = message.ExecutionHeartbeatTTL

// heartbeatKVTimeout bounds each EXECUTION_HEARTBEATS call (claim, heartbeat write, state
// write). They used to run on the process context, which for a long unit (esr-operation allows
// 30 minutes) let one KV request whose reply was lost in a NATS restart hold a worker for the
// rest of processTimeout after Process had returned. A var so tests can shorten it.
var heartbeatKVTimeout = 10 * time.Second

// executionHeartbeatEveryNTicks makes the KV write fire every 3rd ack-extension tick (10s x 3 =
// 30s), per the design doc: one ticker, two cadences, rather than a second time.Ticker.
const executionHeartbeatEveryNTicks = 3

// Heartbeat states. A unit's EXECUTION_HEARTBEATS entry says what the unit is doing, so a
// redelivery can tell a unit waiting to retry, or abandoned by a dead pod, from one another pod
// is still running, and Zeus's sweeper can treat a retrying unit as alive.
const (
	// heartbeatRunning: a worker is running the unit. Refreshed every executionHeartbeatEveryNTicks.
	heartbeatRunning = "running"
	// heartbeatRetrying: the last attempt failed with a transient error and the message was
	// nak'd with a delay; the next delivery takes the claim over.
	heartbeatRetrying = "retrying"
	// heartbeatDone: the unit's result is published. A redelivery of the same execution is a
	// duplicate and is terminated.
	heartbeatDone = "done"
	// heartbeatQueued: the unit was handed off and waits in its stream as a new message, at
	// QueuedStream/QueuedSeq; the next delivery takes the claim over (see handOff).
	heartbeatQueued = "queued"
)

// claimStaleAfter is how long a running entry may go without a write before its pod is presumed
// dead and a redelivery may take the claim over: two missed heartbeat writes (every 30s).
//
// A var rather than a const so the live claim test can shorten it; nothing outside this package
// writes it.
var claimStaleAfter = 60 * time.Second

// claimBusyNakDelay is how long a delivery that finds the unit running elsewhere waits before
// it is redelivered. A plain Nak would come straight back and use up the delivery attempts in
// milliseconds.
const claimBusyNakDelay = 30 * time.Second

// executionHeartbeat is the JSON payload written to executionHeartbeatBucket.
type executionHeartbeat struct {
	WorkflowID  string `json:"workflow_id"`
	RunID       string `json:"run_id"`
	NodeID      string `json:"node_id"`
	ExecutionID string `json:"execution_id"`
	Attempt     int    `json:"attempt"`
	Pod         string `json:"pod"`
	StartedAt   string `json:"started_at"` // RFC3339, set once per delivery, not per tick
	// State is one of heartbeatRunning, heartbeatRetrying or heartbeatDone. Empty in entries
	// written before v0.28.0, which are treated as running.
	State string `json:"state,omitempty"`
	// RetryAt is when the next delivery is due, for heartbeatRetrying.
	RetryAt string `json:"retry_at,omitempty"`
	// Owner identifies the runner process that wrote the entry (processToken). Pod alone cannot:
	// HOSTNAME is empty outside Kubernetes, and one pod runs a process per restart.
	Owner string `json:"owner,omitempty"`
	// QueuedStream, QueuedSubject and QueuedSeq locate the re-published message of a unit in
	// heartbeatQueued, so Zeus's liveness sweep can tell it is still waiting in its stream.
	QueuedStream  string `json:"queued_stream,omitempty"`
	QueuedSubject string `json:"queued_subject,omitempty"`
	QueuedSeq     uint64 `json:"queued_seq,omitempty"`
}

// processToken identifies this runner process in the claims it writes, so it can recognise its
// own claim when a write's reply was lost (see claimExecutionUnit).
var processToken = newProcessToken()

func newProcessToken() string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("pid-%d-%d", os.Getpid(), time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

// executionHeartbeatKey builds the EXECUTION_HEARTBEATS key for one execution unit. Dots, not
// colons, since KV keys become NATS subject tokens internally and ':' is not a valid one.
func executionHeartbeatKey(workflowID, runID, nodeID string) string {
	return fmt.Sprintf("%s.%s.%s", workflowID, runID, nodeID)
}

// scopedExecutionHeartbeatKey prefixes the key with the runner id when there is one
// (Client.SetRunnerScope), so NATS can confine a customer runner to keys under its own id. Zeus's
// liveness sweeper reads this form first and the unprefixed one after it.
func scopedExecutionHeartbeatKey(runnerScope, workflowID, runID, nodeID string) string {
	if runnerScope == "" {
		return executionHeartbeatKey(workflowID, runID, nodeID)
	}
	return runnerScope + "." + executionHeartbeatKey(workflowID, runID, nodeID)
}

// heartbeatKey is this runner's EXECUTION_HEARTBEATS key for one execution unit.
func (r *Runner) heartbeatKey(workflowID, runID, nodeID string) string {
	return scopedExecutionHeartbeatKey(r.client.RunnerScope(), workflowID, runID, nodeID)
}

// deliverAttempt returns which attempt this delivery of msg's unit is: its JetStream NumDelivered,
// plus the attempts the unit used before it was last handed off (HeaderAttemptOffset), so a
// hand-off neither resets nor uses up the unit's attempts. It returns 0 if msg has no JetStream
// handle or the metadata call fails (Core NATS / synthesised messages, or a transient
// metadata-fetch error).
func deliverAttempt(msg *message.Message) int {
	jsMsg := msg.GetJetStreamMsg()
	if jsMsg == nil {
		return 0
	}
	md, err := jsMsg.Metadata()
	if err != nil || md == nil {
		return 0
	}
	return int(md.NumDelivered) + headerInt(jsMsg, HeaderAttemptOffset)
}

// claimOutcome is what claimExecutionUnit decided.
type claimOutcome int

const (
	// claimWon: this delivery owns the unit and runs it.
	claimWon claimOutcome = iota
	// claimBusy: another worker is running the unit; redeliver later.
	claimBusy
	// claimDuplicate: this execution's result is already published; drop the delivery.
	claimDuplicate
)

// claimExecutionUnit claims key for hb's execution. With no entry it Creates one. With an
// entry it decides from the entry's state:
//   - done for the same execution: a duplicate delivery (claimDuplicate);
//   - retrying, queued (handed off), done for an earlier execution (Zeus dispatched the node
//     again), or running
//     with no write for claimStaleAfter (its pod is presumed dead): taken over with an Update
//     on the entry's revision, so two deliveries racing for it cannot both win;
//   - running and fresh: claimBusy, unless this process wrote it for this execution (Owner):
//     then it is this process's own claim, whose Create reply was lost, and it is taken over.
//
// On claimWon it also returns the revision it wrote, which the delivery's claim handle keeps so
// its later writes are conditional on it (claim.write).
//
// A non-nil error means the KV could not be used; the caller fails CLOSED on it (claimOrNak
// naks the delivery for later), so a unit is never run twice across a KV outage (D5).
func claimExecutionUnit(ctx context.Context, kv jetstream.KeyValue, key string, hb executionHeartbeat, now time.Time) (claimOutcome, uint64, error) {
	payload, err := json.Marshal(hb)
	if err != nil {
		return claimBusy, 0, err
	}
	// Up to three passes: a Create or Update that loses to another writer re-reads what that writer
	// wrote and decides again. The other write is not always a rival claim: a hand-off adds the
	// copy's sequence to a queued entry just as the copy's delivery claims it, and treating that as
	// "busy" nak'd the copy for claimBusyNakDelay.
	for pass := 0; pass < 3; pass++ {
		entry, err := kv.Get(ctx, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			if rev, err := kv.Create(ctx, key, payload); err == nil {
				return claimWon, rev, nil
			} else if errors.Is(err, jetstream.ErrKeyExists) {
				continue
			} else {
				return claimBusy, 0, err
			}
		}
		if err != nil {
			return claimBusy, 0, err
		}

		// A reflected entry (guardedHeartbeats) was not written by a runner: nothing in it is read,
		// and it is taken over on its revision, which replaces it.
		reflected := reflectedEntry(entry)
		var cur executionHeartbeat
		if !reflected {
			_ = json.Unmarshal(entry.Value(), &cur) // an unreadable entry is treated as running
		}
		switch {
		case !reflected && cur.State == heartbeatDone && cur.ExecutionID == hb.ExecutionID:
			return claimDuplicate, 0, nil
		case reflected,
			cur.State == heartbeatRetrying,
			cur.State == heartbeatQueued,
			cur.State == heartbeatDone,
			now.Sub(entry.Created()) >= claimStaleAfter,
			// This process's own claim for this execution, which it is not running (the caller
			// checks its local memory first): a Create whose reply was lost, so the claim was
			// stored but reported unavailable. Read as someone else's, it made every redelivery
			// back off until the deliveries ran out and the unit was stranded (chaos CN-06,
			// latency).
			hb.Owner != "" && cur.Owner == hb.Owner && cur.ExecutionID == hb.ExecutionID:
			if rev, err := kv.Update(ctx, key, payload, entry.Revision()); err == nil {
				return claimWon, rev, nil
			} else if errors.Is(err, jetstream.ErrKeyExists) {
				continue // the entry changed under us: read it again and decide on what is there now
			} else {
				return claimBusy, 0, err
			}
		default:
			return claimBusy, 0, nil
		}
	}
	return claimBusy, 0, nil
}

// claimOrNak is processMessage's entry-point wrapper around claimExecutionUnit. It returns true
// when processing should proceed (the claim was won, or the message is not an execution unit, or
// the client has no JetStream at all, as in tests), and false when the message has already been
// nak'd or terminated and processMessage must return without calling Process. A KV that cannot
// be used fails closed: the delivery is nak'd for later.
//
// With a won claim it also returns the delivery's claim handle, through which every later write
// of the entry goes (claim.write), so a late write cannot replace a newer execution's claim. It
// returns a nil handle when there was nothing to claim.
//
// Isolated as its own method (rather than inlined in processMessage) so the fail-closed and
// lost-claim paths are testable without a real *client.Client — both would otherwise be
// unreachable in a unit test, since a won claim falls through into Process and the real
// ReportSuccess/ReportError machinery.
func (r *Runner) claimOrNak(ctx context.Context, msg *message.Message, workflowID, runID, nodeID, executionID string) (*claim, bool) {
	if workflowID == "" || runID == "" || nodeID == "" {
		return nil, true // not an execution unit of a run: there is nothing to claim
	}
	kv := r.heartbeats(ctx)
	if kv == nil {
		if r.client == nil || r.client.JetStream() == nil {
			return nil, true // no JetStream at all (a test-only client): nothing to claim against
		}
		r.nakClaimUnavailable(msg, workflowID, runID, nodeID, errors.New("EXECUTION_HEARTBEATS bucket unavailable"))
		return nil, false
	}
	key := r.heartbeatKey(workflowID, runID, nodeID)
	hb := executionHeartbeat{
		WorkflowID:  workflowID,
		RunID:       runID,
		NodeID:      nodeID,
		ExecutionID: executionID,
		Attempt:     deliverAttempt(msg),
		Pod:         os.Getenv("HOSTNAME"),
		StartedAt:   time.Now().UTC().Format(time.RFC3339Nano),
		State:       heartbeatRunning,
		Owner:       processToken,
	}
	claimCtx, cancel := context.WithTimeout(ctx, heartbeatKVTimeout)
	defer cancel()
	outcome, rev, claimErr := claimExecutionUnit(claimCtx, kv, key, hb, time.Now())
	if claimErr != nil {
		// KV unreachable: fail CLOSED (D5). This used to process anyway, and after a partition a
		// redelivered unit then ran alongside the original or after it had already finished: the
		// chaos suite saw whole chains execute twice, emails and uploads included. Without NATS
		// the result cannot be published either, so waiting costs nothing the outage did not.
		if bucketGone(claimErr) || errors.Is(claimErr, nats.ErrConnectionClosed) {
			// Reopen it on the next delivery: the bucket was recreated, or the handle belongs to a
			// connection the client has since replaced and closed. Keeping such a handle made every
			// claim fail and, failing closed, stopped all processing after a NATS restart.
			r.forgetHeartbeats()
		}
		r.nakClaimUnavailable(msg, workflowID, runID, nodeID, claimErr)
		return nil, false
	}
	switch outcome {
	case claimDuplicate:
		r.logger.Info("Execution unit already completed; terminating duplicate delivery",
			zap.String("stream", r.stream),
			zap.String("consumer", r.consumer),
			zap.String("workflow_id", workflowID),
			zap.String("run_id", runID),
			zap.String("node_id", nodeID),
			zap.String("execution_id", executionID))
		if err := msg.Term(); err != nil {
			r.logger.Warn("Failed to terminate duplicate delivery", zap.Error(err))
		}
		return nil, false
	case claimBusy:
		r.logger.Info("Execution unit is running elsewhere; redelivering later",
			zap.String("stream", r.stream),
			zap.String("consumer", r.consumer),
			zap.String("workflow_id", workflowID),
			zap.String("run_id", runID),
			zap.String("node_id", nodeID),
			zap.Duration("nak_delay", claimBusyNakDelay))
		if err := msg.NakWithDelay(claimBusyNakDelay); err != nil {
			r.logger.Warn("Failed to nak message after losing the claim", zap.Error(err))
		}
		return nil, false
	}
	return newClaim(r.heartbeats, key, executionID, rev), true
}

// setHeartbeatState writes the unit's entry with state (and retryAt for heartbeatRetrying),
// keeping the claim this pod holds. Failures are logged: the claim and Zeus both cope with a
// stale entry, more slowly.
//
// With the delivery's claim handle the write is conditional (claim.write): if the entry now
// belongs to another execution it is refused, logged and counted, and the entry is left as it is.
// A refused "done" changes nothing else (the result is published and the message settled); a
// refused "retrying" leaves the claim with the execution that holds it while this delivery naks
// as usual. With no handle (nothing was claimed) it writes unconditionally, as before.
func (r *Runner) setHeartbeatState(cl *claim, msg *message.Message, workflowID, runID, nodeID, executionID, state string, retryAt time.Time) {
	if workflowID == "" || runID == "" || nodeID == "" {
		return
	}
	kv := r.heartbeats(context.Background())
	if kv == nil {
		return
	}
	hb := executionHeartbeat{
		WorkflowID:  workflowID,
		RunID:       runID,
		NodeID:      nodeID,
		ExecutionID: executionID,
		Attempt:     deliverAttempt(msg),
		Pod:         os.Getenv("HOSTNAME"),
		StartedAt:   time.Now().UTC().Format(time.RFC3339Nano),
		State:       state,
		Owner:       processToken,
	}
	if !retryAt.IsZero() {
		hb.RetryAt = retryAt.UTC().Format(time.RFC3339Nano)
	}
	ctx, cancel := context.WithTimeout(context.Background(), heartbeatKVTimeout)
	defer cancel()
	var err error
	if cl != nil {
		err = cl.write(ctx, hb)
		if errors.Is(err, errClaimLost) {
			r.claimWriteRefused(workflowID, runID, nodeID, executionID, state, err)
			return
		}
	} else {
		var payload []byte
		if payload, err = json.Marshal(hb); err != nil {
			return
		}
		_, err = kv.Put(ctx, r.heartbeatKey(workflowID, runID, nodeID), payload)
	}
	if err != nil {
		r.logger.Warn("Failed to write execution heartbeat state",
			zap.String("workflow_id", workflowID),
			zap.String("run_id", runID),
			zap.String("node_id", nodeID),
			zap.String("state", state),
			zap.Error(err))
	}
}

// defaultMaxDeliver is the attempt limit assumed when the consumer sets none (MaxDeliver 0 or
// -1): message.NewMessageService's own default. Without a limit a transient failure would be
// retried forever and never reported.
const defaultMaxDeliver = 5

// recordMaxDeliver stores the consumer's MaxDeliver from its cached info.
func (r *Runner) recordMaxDeliver(cons jetstream.Consumer) {
	limit := int64(defaultMaxDeliver)
	if info := cons.CachedInfo(); info != nil && info.Config.MaxDeliver > 0 {
		limit = int64(info.Config.MaxDeliver)
	}
	r.maxDeliver.Store(limit)
}

// attemptLimit is the number of deliveries a unit gets.
func (r *Runner) attemptLimit() int {
	if v := r.maxDeliver.Load(); v > 0 {
		return int(v)
	}
	return defaultMaxDeliver
}

// retryDelay is how long a unit waits before its next attempt after a transient failure on
// attempt: 5s, 15s, 30s, then 60s. Every delay is below executionHeartbeatTTL, so the retrying
// entry is still there when the redelivery arrives to take it over.
func retryDelay(attempt int) time.Duration {
	switch {
	case attempt <= 1:
		return 5 * time.Second
	case attempt == 2:
		return 15 * time.Second
	case attempt == 3:
		return 30 * time.Second
	default:
		return 60 * time.Second
	}
}

// willRetry reports whether a failure of processErr on this delivery is retried rather than
// reported: the error is transient, the message can be redelivered, and attempts remain.
func (r *Runner) willRetry(msg *message.Message, processErr error, attempt int) bool {
	return msg.GetJetStreamMsg() != nil &&
		message.IsTransientError(processErr) &&
		attempt > 0 && attempt < r.attemptLimit()
}

// handleReportSuccessError settles a unit whose plugin succeeded but whose result could not be
// reported. Zeus treats the first failed result as final, so at most one is published:
//   - published but not acked: the unit is complete; mark it done so a redelivery is Term'd;
//   - not published, attempts left: retry after a delay, publishing nothing;
//   - otherwise: report one final failure.
//
// stopKV ends the claim's refresh; it is called immediately before each terminal claim write, so
// the claim stays fresh while the final failure is reported. A nil stopKV is a no-op.
func (r *Runner) handleReportSuccessError(span trace.Span, msg *message.Message, cl *claim, stopKV func(), workflowID, runID, nodeID, executionID, correlationID string, reportErr error, result message.Message) error {
	if stopKV == nil {
		stopKV = func() {}
	}
	if errors.Is(reportErr, message.ErrAckAfterPublish) {
		r.setLocalExecution(executionID, localDone)
		r.logger.Warn("Result published but the source message was not acked; a redelivery will be dropped as a duplicate",
			zap.String("workflowID", workflowID),
			zap.String("execution_id", executionID),
			zap.Error(reportErr))
		stopKV()
		r.setHeartbeatState(cl, msg, workflowID, runID, nodeID, executionID, heartbeatDone, time.Time{})
		return nil
	}
	if icarusnats.IsTransportError(reportErr) || !r.client.IsConnected() {
		r.tryReconnectNATS()
	}
	attempt := deliverAttempt(msg)
	if errors.Is(reportErr, message.ErrResultNotPublished) && r.willRetry(msg, reportErr, attempt) {
		// Keep the result: the redelivery publishes it rather than running the unit again.
		r.keepUnpublished(executionID, result)
		delay := retryDelay(attempt)
		stopKV()
		r.setHeartbeatState(cl, msg, workflowID, runID, nodeID, executionID, heartbeatRetrying, time.Now().Add(delay))
		r.logger.Warn("Result not published; retrying the unit after a delay",
			zap.String("workflowID", workflowID),
			zap.String("execution_id", executionID),
			zap.Int("attempt", attempt),
			zap.Duration("retry_in", delay),
			zap.Error(reportErr))
		if nakErr := msg.NakWithDelay(delay); nakErr != nil {
			r.logger.Error("Failed to nak message for retry; it is redelivered after the ack deadline instead",
				zap.String("execution_id", executionID),
				zap.Error(nakErr))
		}
		return reportErr
	}
	errorCtx, errorCancel := context.WithTimeout(backgroundWithSpan(span), 30*time.Second)
	defer errorCancel()
	opts := []message.ReportErrorOption{message.WithAttempt(attempt), message.FinalAttempt()}
	if err := r.client.Messages.ReportError(errorCtx, executionID, workflowID, runID, correlationID, reportErr, msg.GetJetStreamMsg(), opts...); err != nil {
		r.logger.Error("CRITICAL: Failed to report error after the success report failed - workflow may hang",
			zap.String("workflowID", workflowID),
			zap.String("runID", runID),
			zap.String("executionID", executionID),
			zap.String("originalError", reportErr.Error()),
			zap.Error(err))
		stopKV()
		r.setHeartbeatState(cl, msg, workflowID, runID, nodeID, executionID, heartbeatRetrying, time.Time{})
		return reportErr
	}
	stopKV()
	r.setLocalExecution(executionID, localDone)
	r.setHeartbeatState(cl, msg, workflowID, runID, nodeID, executionID, heartbeatDone, time.Time{})
	return reportErr
}

// startAckHeartbeat extends the message's ack deadline every ackHeartbeatInterval until the
// returned stop function is called. Stop is idempotent and waits for the goroutine to exit.
//
// Handlers routinely run far longer than the ack deadline (Elysium's plugin timeouts range
// from 2 to 30 minutes against a 30s AckWait). Without heartbeating, JetStream redelivers
// while the original is still running, and after MaxDeliver attempts the message is exhausted
// mid-flight. With more than one consumer replica the redelivery lands on a *different* pod,
// so the same unit executes twice concurrently.
//
// Failures are logged, not propagated: a missed extension costs a redelivery, whereas failing
// the message would discard work that is still in progress.
//
// It returns two functions. stopKV ends the EXECUTION_HEARTBEATS "running" writes and is called
// once the result is reported, immediately before the unit's terminal claim write ("done" or
// "retrying") or a hand-off, not when Process returns: the report can take minutes, and a claim
// left without a write for claimStaleAfter is taken over by another delivery, which runs the unit
// again while this pod is still reporting it. Once stopKV returns no refresh is in flight, so the
// terminal write that follows cannot be overwritten by one. stop ends the ack-deadline extension
// as well, and is called once the message is settled: the deadline must keep being extended while
// the result is reported, or a report that is slow (NATS partitioned) lets the deadline lapse, the
// unit is redelivered while this pod is still reporting it, and it runs twice. Both are idempotent.
//
// Each refresh goes through cl (claim.write), so it is refused once the entry belongs to another
// execution; a refused refresh is logged and counted, and stops the refreshes of this delivery
// (the unit keeps running, as after a failed write). With a nil cl (nothing was claimed) the
// refresh writes unconditionally, as before.
func (r *Runner) startAckHeartbeat(ctx context.Context, msg *message.Message, cl *claim, workflowID, runID, nodeID string) (stopKV func(), stop func()) {
	if msg == nil || msg.GetJetStreamMsg() == nil {
		return func() {}, func() {} // Core NATS or a synthesised message: nothing to extend.
	}

	// hbCtx ends when stop is called, so stop never waits on a KV write in flight.
	hbCtx, hbCancel := context.WithCancel(ctx)
	stopped := make(chan struct{})
	var kvStopped atomic.Bool
	// kvCtx ends when stopKV is called, and kvMu is held around each KV write, so once stopKV
	// returns no running write can be sent. A write sent just before is ordered before any write
	// the caller makes after (one connection), so it cannot overwrite the unit's next state: a
	// hand-off's queued entry was turned back into running by a refresh still in flight.
	kvCtx, kvCancel := context.WithCancel(hbCtx)
	var kvMu sync.Mutex

	executionID := ""
	if msg.Payload != nil {
		executionID = msg.Payload.ExecutionID
	}
	pod := os.Getenv("HOSTNAME")
	startedAt := time.Now().UTC().Format(time.RFC3339Nano)
	key := r.heartbeatKey(workflowID, runID, nodeID)

	go func() {
		defer close(stopped)
		ticker := time.NewTicker(ackHeartbeatInterval)
		defer ticker.Stop()
		tick := 0
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				if err := msg.InProgress(); err != nil {
					r.logger.Warn("Failed to extend ack deadline for in-flight message; it may be redelivered while still running",
						zap.String("stream", r.stream),
						zap.String("consumer", r.consumer),
						zap.String("workflow_id", workflowID),
						zap.String("run_id", runID),
						zap.String("node_id", nodeID),
						zap.Error(err))
					continue
				}
				r.logger.Debug("Extended ack deadline for in-flight message",
					zap.String("stream", r.stream),
					zap.String("consumer", r.consumer),
					zap.String("workflow_id", workflowID),
					zap.String("run_id", runID),
					zap.String("node_id", nodeID))

				tick++
				if tick%executionHeartbeatEveryNTicks != 0 || kvStopped.Load() {
					continue
				}
				// Opening the bucket can block, so it happens outside kvMu.
				kv := r.heartbeats(kvCtx)
				if kv == nil {
					continue
				}
				hb := executionHeartbeat{
					WorkflowID:  workflowID,
					RunID:       runID,
					NodeID:      nodeID,
					ExecutionID: executionID,
					Attempt:     deliverAttempt(msg),
					Pod:         pod,
					StartedAt:   startedAt,
					State:       heartbeatRunning,
					Owner:       processToken,
				}
				var payload []byte
				if cl == nil {
					var marshalErr error
					if payload, marshalErr = json.Marshal(hb); marshalErr != nil {
						r.logger.Warn("Failed to marshal execution heartbeat", zap.Error(marshalErr))
						continue
					}
				}
				// Every write here is a refresh of the claim processMessage made before this
				// ticker started. Through the claim handle it is conditional: it lands only while
				// the entry is still this process's claim for this execution.
				kvMu.Lock()
				if kvStopped.Load() {
					kvMu.Unlock()
					continue
				}
				putCtx, putCancel := context.WithTimeout(kvCtx, heartbeatKVTimeout)
				var err error
				if cl != nil {
					err = cl.write(putCtx, hb)
				} else {
					_, err = kv.Put(putCtx, key, payload)
				}
				putCancel()
				refused := errors.Is(err, errClaimLost)
				if refused {
					kvStopped.Store(true) // no later refresh: the claim is another execution's now
				}
				kvMu.Unlock()
				if refused {
					r.claimWriteRefused(workflowID, runID, nodeID, executionID, claimStateRefresh, err)
					continue
				}
				if err != nil {
					r.logger.Warn("Failed to write execution heartbeat; Zeus's sweeper may see this unit as stalled while it is actually running",
						zap.String("workflow_id", workflowID),
						zap.String("run_id", runID),
						zap.String("node_id", nodeID),
						zap.Error(err))
				}
			}
		}
	}()

	var once sync.Once
	stopKV = func() {
		kvStopped.Store(true)
		kvCancel()
		kvMu.Lock() // waits for a write in flight to return, which kvCancel makes prompt
		kvMu.Unlock()
	}
	return stopKV, func() {
		once.Do(func() {
			kvStopped.Store(true)
			hbCancel()
			<-stopped
		})
	}
}

func (r *Runner) processMessage(ctx context.Context, msg *message.Message) error {
	// Extract workflow information for reporting
	var workflowID, runID, correlationID string
	if msg.Workflow != nil {
		workflowID = msg.Workflow.WorkflowID
		runID = msg.Workflow.RunID
	}
	correlationID = msg.CorrelationID

	// Generate correlation ID if not present
	if correlationID == "" && workflowID != "" && runID != "" {
		correlationID = fmt.Sprintf("%s-%s", workflowID, runID)
		msg.CorrelationID = correlationID
	}

	executionID := ""
	nodeID := ""
	if msg.Payload != nil {
		executionID = msg.Payload.ExecutionID
		nodeID = msg.Payload.NodeID
	}
	jetstreamDeliver := ""
	if msg.Metadata != nil {
		jetstreamDeliver = msg.Metadata[message.MetaJetStreamDeliverCount]
	}
	queueWaitMs := int64(0)
	if msg.Metadata != nil {
		if s := msg.Metadata[message.MetaIcarusEnqueueUnixMs]; s != "" {
			if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
				queueWaitMs = time.Now().UnixMilli() - ms
			}
		}
	}
	r.logger.Debug("Runner processMessage start",
		zap.String("stream", r.stream),
		zap.String("consumer", r.consumer),
		zap.String("workflow_id", workflowID),
		zap.String("run_id", runID),
		zap.String("correlation_id", correlationID),
		zap.String("execution_id", executionID),
		zap.String("node_id", nodeID),
		zap.String("jetstream_deliver_count", jetstreamDeliver),
		zap.Int64("queue_wait_ms", queueWaitMs))

	// Extract the publisher's traceparent (if any) from Metadata before starting our span, so
	// this becomes a child of the publisher's span instead of a disconnected root. Icarus's NATS
	// publish path has no header option, so this travels inside the already-serialized Metadata
	// map (message.MetaTraceParent) rather than a NATS message header — see that constant's doc
	// comment. A no-op (fresh root span) if absent, e.g. an older publisher.
	if msg.Metadata != nil {
		if tp := msg.Metadata[message.MetaTraceParent]; tp != "" {
			ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier{"traceparent": tp})
		}
	}

	// Start tracing span for message processing
	ctx, span := r.tracer.Start(ctx, "runner.processMessage",
		trace.WithAttributes(
			attribute.String("workflow.id", workflowID),
			attribute.String("workflow.run_id", runID),
			attribute.String("correlation.id", correlationID),
			attribute.String("stream", r.stream),
			attribute.String("consumer", r.consumer),
		))
	defer span.End()

	// Create a timeout context for message processing that respects both the main context and timeout.
	// It carries one unit cache, so the resolver reads each small upstream archive once however many
	// times the unit resolves from it (its input, then its embedded nodes' prior unit outputs).
	processCtx, cancel := context.WithTimeout(storage.WithUnitCache(ctx), r.processTimeout)
	defer cancel()

	// Check if the main context is already cancelled before starting processing
	select {
	case <-ctx.Done():
		r.logger.Info("Skipping message processing due to context cancellation",
			zap.String("workflowID", workflowID),
			zap.String("runID", runID),
			zap.String("correlationID", correlationID))
		span.SetStatus(codes.Error, "Context cancelled before processing")
		if nakErr := msg.Nak(); nakErr != nil {
			r.logger.Warn("Failed to nak unstarted message at shutdown", zap.Error(nakErr))
		}
		return ctx.Err()
	default:
		// Continue with processing
	}

	start := time.Now()
	r.logger.Debug("Processing message",
		zap.String("workflowID", workflowID),
		zap.String("runID", runID),
		zap.String("correlationID", correlationID))

	// Start nested span for processor.Process call
	processCtx, processSpan := r.tracer.Start(processCtx, "processor.Process")
	// Add message attributes if available
	if correlationID != "" {
		processSpan.SetAttributes(attribute.String("correlation.id", correlationID))
	}
	if msg.Node != nil {
		processSpan.SetAttributes(attribute.String("message.node.id", msg.Node.NodeID))
	}
	if msg.Payload != nil {
		attrs := []attribute.KeyValue{}
		// Add plugin type from metadata if available
		if pluginType := msg.Metadata["plugin_type"]; pluginType != "" {
			attrs = append(attrs, attribute.String("message.plugin_type", pluginType))
		}
		// Add execution context fields from Payload
		if msg.Payload.ExecutionID != "" {
			attrs = append(attrs, attribute.String("message.execution_id", msg.Payload.ExecutionID))
		}
		if msg.Payload.WorkflowID != "" {
			attrs = append(attrs, attribute.String("message.workflow_id", msg.Payload.WorkflowID))
		}
		if msg.Payload.RunID != "" {
			attrs = append(attrs, attribute.String("message.run_id", msg.Payload.RunID))
		}
		if msg.Payload.NodeID != "" {
			attrs = append(attrs, attribute.String("message.node_id", msg.Payload.NodeID))
		}
		processSpan.SetAttributes(attrs...)
	}
	processSpan.SetAttributes(attribute.String("message.created_at", msg.CreatedAt))
	defer processSpan.End()

	// Claim this execution unit before doing any work, so a second pod racing the same unit
	// (a redelivery landing on a different pod while the first pod is still alive and
	// heartbeating) backs off instead of running the plugin twice. This is the idempotency
	// replacement for Temporal's deterministic-workflow-ID dedup.
	// A redelivery of a unit this process is still handling (its report slowed by a partition) or
	// has already finished must not run it again. The claim store cannot tell when this pod's own
	// writes to it failed in the same partition: it then sees a stale "running" entry and lets the
	// redelivery take over.
	switch r.localExecution(executionID) {
	case localRunning:
		r.logger.Info("Execution unit is still being handled by this process; redelivering later",
			zap.String("stream", r.stream), zap.String("execution_id", executionID))
		if err := msg.NakWithDelay(claimBusyNakDelay); err != nil {
			r.logger.Warn("Failed to nak a redelivery of a unit still in progress", zap.Error(err))
		}
		return nil
	case localDone:
		r.logger.Info("Execution unit already finished by this process; terminating duplicate delivery",
			zap.String("stream", r.stream), zap.String("execution_id", executionID))
		if err := msg.Term(); err != nil {
			r.logger.Warn("Failed to terminate duplicate delivery", zap.Error(err))
		}
		return nil
	}
	cl, claimed := r.claimOrNak(processCtx, msg, workflowID, runID, nodeID, executionID)
	if !claimed {
		return nil
	}
	r.setLocalExecution(executionID, localRunning)
	// A unit handed off is forgotten by handOff itself, before its copy is published: by the time
	// this returns the copy may be running here, and its record must not be cleared.
	handedOff := false
	defer func() {
		if !handedOff {
			r.clearLocalRunning(executionID)
		}
	}()

	// A unit that already succeeded here, but whose result could not be published, is not run
	// again: its kept result is published instead. Running it again repeated every side effect it
	// has (an email, an upload, an HTTP call) after any NATS outage the publish could not ride out;
	// the chaos suite saw whole chains execute twice after a partition.
	if kept, ok := r.takeUnpublished(executionID); ok {
		r.logger.Info("Publishing the kept result of an already-executed unit instead of running it again",
			zap.String("workflowID", workflowID),
			zap.String("execution_id", executionID))
		// Keep the claim fresh (and the ack deadline extended) while the report runs: it can take
		// minutes, and a claim with no write for claimStaleAfter is taken over by another delivery.
		stopKeptKV, stopKept := r.startAckHeartbeat(processCtx, msg, cl, workflowID, runID, nodeID)
		defer stopKept()
		reportCtx, reportCancel := context.WithTimeout(backgroundWithSpan(span), 10*time.Minute)
		defer reportCancel()
		if reportErr := r.client.Messages.ReportSuccess(reportCtx, kept, msg.GetJetStreamMsg()); reportErr != nil {
			return r.handleReportSuccessError(span, msg, cl, stopKeptKV, workflowID, runID, nodeID, executionID, correlationID, reportErr, kept)
		}
		stopKeptKV()
		r.setLocalExecution(executionID, localDone)
		r.setHeartbeatState(cl, msg, workflowID, runID, nodeID, executionID, heartbeatDone, time.Time{})
		return nil
	}

	// Hold the JetStream ack deadline open for as long as Process runs. Without this, any
	// handler slower than the server's AckWait is redelivered while it is still executing —
	// see startAckHeartbeat.
	stopKVHeartbeat, stopHeartbeat := r.startAckHeartbeat(processCtx, msg, cl, workflowID, runID, nodeID)
	defer stopHeartbeat()

	if r.unitObserver != nil {
		r.unitObserver.UnitStarted(r.stream, time.Duration(queueWaitMs)*time.Millisecond, payloadBytes(msg.Payload))
	}

	// Process the message. The processor may hand the unit off instead (ErrHandOff) when this
	// process cannot start it soon enough; if the re-publish fails it runs here after all.
	processStart := time.Now()
	canHandOff := r.canHandOff(msg, workflowID, runID, nodeID)
	resultMessage, processErr := r.processor.Process(withHandOff(processCtx, canHandOff, handOffCount(msg)), msg)
	if canHandOff && errors.Is(processErr, ErrHandOff) {
		// Stop extending the original's deadline: it is acked as part of the hand-off.
		stopKVHeartbeat()
		stopHeartbeat()
		handOffErr := r.handOff(msg, workflowID, runID, nodeID, executionID)
		if handOffErr == nil {
			handedOff = true
			if r.unitObserver != nil {
				r.unitObserver.UnitFinished(r.stream, time.Since(processStart), ErrHandOff, 0)
			}
			span.SetAttributes(attribute.Bool("unit.handed_off", true))
			return nil
		}
		r.logger.Warn("Could not hand the unit off; running it here",
			zap.String("stream", r.stream),
			zap.String("execution_id", executionID),
			zap.Error(handOffErr))
		// The claim is still this process's own running entry (the queued write only follows a
		// successful re-publish), so resume the heartbeat and run the unit here.
		stopKVHeartbeat, stopHeartbeat = r.startAckHeartbeat(processCtx, msg, cl, workflowID, runID, nodeID)
		defer stopHeartbeat()
		resultMessage, processErr = r.processor.Process(withHandOff(processCtx, false, handOffCount(msg)), msg)
	}
	// The claim's refresh keeps running past this point: the report below can take minutes, and
	// a claim with no write for claimStaleAfter is taken over by another delivery while this pod
	// is still reporting. stopKVHeartbeat is called immediately before each terminal claim write.
	processingTime := time.Since(start)
	if r.unitObserver != nil {
		r.unitObserver.UnitFinished(r.stream, time.Since(processStart), processErr, payloadBytes(resultMessage.Payload))
	}

	// Add processing time to spans
	span.SetAttributes(attribute.Int64("processing.duration_ms", processingTime.Milliseconds()))
	processSpan.SetAttributes(attribute.Int64("processing.duration_ms", processingTime.Milliseconds()))

	if processErr != nil {
		// Record error in spans
		span.RecordError(processErr)
		span.SetStatus(codes.Error, processErr.Error())
		processSpan.RecordError(processErr)
		processSpan.SetStatus(codes.Error, processErr.Error())

		// Surface which embedded node actually failed (if any) onto msg.Metadata before
		// ReportError/the failure observer run, so a registered ProcessFailureObserver can
		// take its safe, no-re-emit path instead of blanket-marking every embedded node in
		// the unit as failed — which would overwrite nodes that already reported their own,
		// real "success".
		var failureDetail EmbeddedFailureDetail
		if errors.As(processErr, &failureDetail) {
			if failedNodeID, rootCause := failureDetail.EmbeddedFailureDetail(); failedNodeID != "" {
				if msg.Metadata == nil {
					msg.Metadata = make(map[string]string)
				}
				msg.Metadata[MetaEmbedFailedNodeID] = failedNodeID
				msg.Metadata[MetaEmbedRootCause] = rootCause
			}
		}

		// Explicitly detect process-timeout vs parent-shutdown vs regular errors so callers
		// can distinguish "Icarus processTimeout hit" from a genuine plugin error.
		if processCtx.Err() == context.DeadlineExceeded {
			r.logger.Warn("Process timeout exceeded for message (processCtx deadline exceeded — Icarus processTimeout config; node.ended will be emitted via ProcessFailureObserver if client_id is set)",
				zap.Duration("processingTime", processingTime),
				zap.Duration("process_timeout_config", r.processTimeout),
				zap.String("workflowID", workflowID),
				zap.String("runID", runID),
				zap.String("correlationID", correlationID),
				zap.String("execution_id", executionID),
				zap.String("node_id", nodeID),
				zap.String("jetstream_deliver_count", jetstreamDeliver),
				zap.String("grep_hint", "If Temporal run.Get is blocked, FHIR/HL7 workflow may be stuck; check Temporal for workflow_id"))
		} else if ctx.Err() != nil {
			r.logger.Warn("Process cancelled by parent context (runner shutting down?)",
				zap.Duration("processingTime", processingTime),
				zap.String("workflowID", workflowID),
				zap.String("runID", runID),
				zap.String("correlationID", correlationID),
				zap.String("execution_id", executionID),
				zap.String("node_id", nodeID),
				zap.String("jetstream_deliver_count", jetstreamDeliver),
				zap.Error(ctx.Err()))
		}

		r.logger.Error("Error processing message",
			zap.Duration("processingTime", processingTime),
			zap.String("workflowID", workflowID),
			zap.String("runID", runID),
			zap.String("correlationID", correlationID),
			zap.String("execution_id", executionID),
			zap.String("node_id", nodeID),
			zap.String("jetstream_deliver_count", jetstreamDeliver),
			zap.Error(processErr))

		// A transient failure with attempts left is retried, not reported: Zeus records the
		// first failed result it sees as final, so publishing one now would end the node
		// before the retry could succeed. The entry is marked retrying so the redelivery takes
		// the claim over, and so Zeus's sweeper sees the unit as alive while it waits.
		attempt := deliverAttempt(msg)
		// The runner is shutting down, so the plugin was cancelled, not failed. Hand the unit
		// back at once for another replica; only the last attempt is reported, as a failure.
		if ctx.Err() != nil && workflowID != "" && runID != "" && msg.GetJetStreamMsg() != nil && attempt > 0 && attempt < r.attemptLimit() {
			stopKVHeartbeat()
			r.setHeartbeatState(cl, msg, workflowID, runID, nodeID, executionID, heartbeatRetrying, time.Time{})
			if nakErr := msg.Nak(); nakErr != nil {
				r.logger.Error("Failed to nak message at shutdown; it is redelivered after the ack deadline instead",
					zap.String("execution_id", executionID),
					zap.Error(nakErr))
			}
			return processErr
		}
		// A unit that outran processTimeout is reported, not retried: each retry would take as
		// long again before failing the same way.
		outranTimeout := processCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil
		if workflowID != "" && runID != "" && !outranTimeout && r.willRetry(msg, processErr, attempt) {
			delay := retryDelay(attempt)
			stopKVHeartbeat()
			r.setHeartbeatState(cl, msg, workflowID, runID, nodeID, executionID, heartbeatRetrying, time.Now().Add(delay))
			r.logger.Warn("Transient failure; retrying after a delay",
				zap.String("workflowID", workflowID),
				zap.String("runID", runID),
				zap.String("execution_id", executionID),
				zap.String("node_id", nodeID),
				zap.Int("attempt", attempt),
				zap.Int("max_attempts", r.attemptLimit()),
				zap.Duration("retry_in", delay),
				zap.Error(processErr))
			if nakErr := msg.NakWithDelay(delay); nakErr != nil {
				r.logger.Error("Failed to nak message for retry; it is redelivered after the ack deadline instead",
					zap.String("execution_id", executionID),
					zap.Error(nakErr))
			}
			return processErr
		}

		// Report error if we have workflow information
		// Use a background context with timeout to ensure reporting works even if parent context is cancelled
		if workflowID != "" && runID != "" {
			// Extract executionID from Payload
			executionID := ""
			if msg.Payload != nil {
				executionID = msg.Payload.ExecutionID
			}

			reportCtx, reportCancel := context.WithTimeout(backgroundWithSpan(span), 10*time.Minute)
			defer reportCancel()

			reportOpts := []message.ReportErrorOption{message.WithAttempt(attempt), message.FinalAttempt()}
			if reportErr := r.client.Messages.ReportError(reportCtx, executionID, workflowID, runID, correlationID, processErr, msg.GetJetStreamMsg(), reportOpts...); reportErr != nil {
				// Critical: If we can't report the error, log it extensively but don't fail silently
				r.logger.Error("CRITICAL: Failed to report error to JetStream - workflow may hang",
					zap.String("workflowID", workflowID),
					zap.String("runID", runID),
					zap.String("executionID", executionID),
					zap.String("originalError", processErr.Error()),
					zap.Error(reportErr))

				if icarusnats.IsTransportError(reportErr) || !r.client.IsConnected() {
					r.tryReconnectNATS()
				}

				// Try one more time with a fresh context after a brief delay
				time.Sleep(2 * time.Second)
				retryCtx, retryCancel := context.WithTimeout(backgroundWithSpan(span), 30*time.Second)
				if retryErr := r.client.Messages.ReportError(retryCtx, executionID, workflowID, runID, correlationID, processErr, msg.GetJetStreamMsg(), reportOpts...); retryErr != nil {
					r.logger.Error("CRITICAL: Retry also failed to report error to JetStream",
						zap.String("workflowID", workflowID),
						zap.String("runID", runID),
						zap.String("executionID", executionID),
						zap.Error(retryErr))
					// The message was nak'd; let its redelivery take the claim over at once.
					stopKVHeartbeat()
					r.setHeartbeatState(cl, msg, workflowID, runID, nodeID, executionID, heartbeatRetrying, time.Time{})
				} else {
					r.logger.Info("Successfully reported error to JetStream on retry",
						zap.String("workflowID", workflowID),
						zap.String("executionID", executionID))
					stopKVHeartbeat()
					r.setHeartbeatState(cl, msg, workflowID, runID, nodeID, executionID, heartbeatDone, time.Time{})
				}
				retryCancel()
			} else {
				stopKVHeartbeat()
				r.setHeartbeatState(cl, msg, workflowID, runID, nodeID, executionID, heartbeatDone, time.Time{})
			}
		} else {
			// If we don't have workflow info, still nak the message since processing failed
			r.logger.Warn("Runner: processing failed without workflow/run_id on message — NAK for redelivery",
				zap.String("execution_id", executionID),
				zap.String("node_id", nodeID),
				zap.String("jetstream_deliver_count", jetstreamDeliver),
				zap.String("correlation_id", correlationID))
			stopKVHeartbeat() // nothing was claimed and nothing is reported
			if nakErr := msg.Nak(); nakErr != nil {
				r.logger.Error("Error naking message after processing failure",
					zap.Error(nakErr))
			}
		}

		if r.processFailureObserver != nil {
			obsCtx, obsCancel := context.WithTimeout(backgroundWithSpan(span), 30*time.Second)
			if obsErr := r.processFailureObserver(obsCtx, msg, processErr); obsErr != nil {
				r.logger.Error("process failure observer failed after ReportError",
					zap.String("workflowID", workflowID),
					zap.String("runID", runID),
					zap.Error(obsErr))
			}
			obsCancel()
		} else {
			r.logger.Error("process failure observer not set, skipping",
				zap.String("workflowID", workflowID),
				zap.String("runID", runID))
		}

		return processErr
	}

	// Mark spans as successful
	span.SetStatus(codes.Ok, "Message processed successfully")
	processSpan.SetStatus(codes.Ok, "Message processed successfully")

	// Ensure result message has correlation ID and workflow/node info
	if resultMessage.CorrelationID == "" && correlationID != "" {
		resultMessage.CorrelationID = correlationID
	}
	// Ensure workflow info is preserved in result message
	if resultMessage.Workflow == nil && workflowID != "" && runID != "" {
		resultMessage.Workflow = &message.Workflow{
			WorkflowID: workflowID,
			RunID:      runID,
		}
	}
	// Ensure node info is preserved in result message
	if resultMessage.Node == nil && msg.Node != nil {
		resultMessage.Node = msg.Node
	}

	// Add result message attributes if available
	if resultMessage.CorrelationID != "" {
		span.SetAttributes(attribute.String("result.correlation.id", resultMessage.CorrelationID))
	}
	if resultMessage.Node != nil {
		span.SetAttributes(attribute.String("result.message.node.id", resultMessage.Node.NodeID))
	}
	if resultMessage.Output != nil {
		span.SetAttributes(attribute.String("result.message.output.destination_type", resultMessage.Output.DestinationType))
	}

	jetstreamDeliverEnd := ""
	if msg.Metadata != nil {
		jetstreamDeliverEnd = msg.Metadata[message.MetaJetStreamDeliverCount]
	}
	// The one Info line per unit (phase 12 step 1): the per-step lines before it are Debug.
	r.logger.Info("Unit processed",
		zap.String("stream", r.stream),
		zap.String("workflowID", workflowID),
		zap.String("runID", runID),
		zap.String("node_id", nodeID),
		zap.String("execution_id", executionID),
		zap.String("correlationID", correlationID),
		zap.String("jetstream_deliver_count", jetstreamDeliverEnd),
		zap.Int64("queue_wait_ms", queueWaitMs),
		zap.Duration("processingTime", processingTime))
	// Report success if we have workflow information
	// Use a longer timeout for large blob uploads (10 minutes to handle very large files)
	if workflowID != "" && runID != "" {
		reportCtx, reportCancel := context.WithTimeout(backgroundWithSpan(span), 10*time.Minute)
		defer reportCancel()
		if reportErr := r.client.Messages.ReportSuccess(reportCtx, resultMessage, msg.GetJetStreamMsg()); reportErr != nil {
			return r.handleReportSuccessError(span, msg, cl, stopKVHeartbeat, workflowID, runID, nodeID, executionID, correlationID, reportErr, resultMessage)
		}
		stopKVHeartbeat() // no refresh can be in flight after this returns (kvMu)
		r.setLocalExecution(executionID, localDone)
		r.setHeartbeatState(cl, msg, workflowID, runID, nodeID, executionID, heartbeatDone, time.Time{})
	} else {
		// If we don't have workflow info, still ack the message since processing succeeded
		r.logger.Warn("Runner: processed message success without workflow/run_id — direct Ack (no result publish to Zeus)",
			zap.String("jetstream_deliver_count", jetstreamDeliverEnd),
			zap.String("correlation_id", correlationID),
			zap.String("execution_id", executionID),
			zap.String("node_id", nodeID))
		stopKVHeartbeat() // nothing was claimed and nothing is reported
		if ackErr := msg.Ack(); ackErr != nil {
			r.logger.Error("Error acking message after successful processing",
				zap.Error(ackErr))
			return ackErr
		}
	}

	return nil
}

// isFatalConsumeError reports whether a fetch error means the consumer handle is unusable and
// must be resolved again.
//
// Fetch on a closed connection fails with nats.ErrConnectionClosed, from subscribing to its
// reply inbox; jetstream.ErrConnectionClosed is a different value that only the Consume and
// Messages iterators return, so both are listed.
func isFatalConsumeError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, jetstream.ErrConsumerDeleted) ||
		errors.Is(err, jetstream.ErrConsumerNotFound) ||
		errors.Is(err, jetstream.ErrConnectionClosed) ||
		errors.Is(err, nats.ErrConnectionClosed) ||
		errors.Is(err, nats.ErrConnectionDraining) ||
		// After the server's store is lost, a pull for the vanished durable gets no responder or
		// no heartbeat, never "consumer deleted": resolve it again, which recreates the stream
		// and the durable, instead of fetching from nothing until the stall watchdog fires.
		errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, jetstream.ErrNoHeartbeat)
}

// tryReconnectNATS attempts to restore a dead NATS connection. Returns true on success.
func (r *Runner) tryReconnectNATS() bool {
	reconnectCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := r.client.EnsureConnected(reconnectCtx); err != nil {
		r.logger.Warn("NATS reconnect failed", zap.Error(err))
		return false
	}
	r.logger.Info("NATS reconnected after transport failure")
	return true
}

// claimUnavailableNakDelay is how long a delivery waits when the claim store cannot be used.
const claimUnavailableNakDelay = 10 * time.Second

// nakClaimUnavailable hands a message back for later because its execution unit could not be
// claimed (the EXECUTION_HEARTBEATS bucket is unreachable or missing).
func (r *Runner) nakClaimUnavailable(msg *message.Message, workflowID, runID, nodeID string, cause error) {
	r.logger.Warn("Cannot claim execution unit (claim store unavailable); redelivering later instead of risking a second run",
		zap.String("stream", r.stream),
		zap.String("workflow_id", workflowID),
		zap.String("run_id", runID),
		zap.String("node_id", nodeID),
		zap.Duration("nak_delay", claimUnavailableNakDelay),
		zap.Error(cause))
	if err := msg.NakWithDelay(claimUnavailableNakDelay); err != nil {
		r.logger.Warn("Failed to nak message after a claim-store failure", zap.Error(err))
	}
}

// heartbeats returns the EXECUTION_HEARTBEATS bucket, opening (or creating) it when the runner has
// none or holds one bound to a connection the client has since replaced. It returns nil when the
// bucket cannot be reached.
func (r *Runner) heartbeats(ctx context.Context) jetstream.KeyValue {
	r.heartbeatMu.Lock()
	defer r.heartbeatMu.Unlock()
	if r.client == nil || r.client.JetStream() == nil {
		return r.heartbeatKV // nothing to reopen it from (an injected bucket in tests)
	}
	conn := r.client.Connection()
	if r.heartbeatKV != nil && r.heartbeatConn == conn && (conn == nil || !conn.IsClosed()) {
		return r.heartbeatKV
	}
	js := r.client.JetStream()
	if js == nil {
		return r.heartbeatKV
	}
	openCtx, cancel := context.WithTimeout(ctx, heartbeatKVTimeout)
	defer cancel()
	kv, err := js.KeyValue(openCtx, executionHeartbeatBucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) && !r.client.Messages.VerifyOnly() {
		kv, err = js.CreateKeyValue(openCtx, message.HeartbeatBucketConfig())
		if errors.Is(err, jetstream.ErrBucketExists) {
			kv, err = js.KeyValue(openCtx, executionHeartbeatBucket)
		}
	}
	if err != nil {
		r.logger.Warn("EXECUTION_HEARTBEATS bucket unavailable", zap.Error(err))
		r.heartbeatKV = nil
		return nil
	}
	r.heartbeatKV = r.guardHeartbeats(kv, conn)
	r.heartbeatConn = conn
	return r.heartbeatKV
}

// bucketGone reports whether a KV error means the bucket itself no longer exists.
func bucketGone(err error) bool {
	// A KV call on a bucket whose stream has been deleted gets no responder at all: the stream's
	// API subject has nobody behind it. That is the common case (bucket deleted, or lost with the
	// server's store), and missing it left every claim failing closed with the bucket never made
	// again.
	return errors.Is(err, jetstream.ErrBucketNotFound) || errors.Is(err, jetstream.ErrStreamNotFound) ||
		errors.Is(err, nats.ErrNoResponders) || errors.Is(err, jetstream.ErrNoStreamResponse)
}

// forgetHeartbeats drops the open bucket so heartbeats opens it again.
func (r *Runner) forgetHeartbeats() {
	r.heartbeatMu.Lock()
	r.heartbeatKV = nil
	r.heartbeatMu.Unlock()
}

// maxUnpublishedResults bounds how many unpublished results a runner keeps. An outage long enough
// to fill it drops the oldest, whose units then run again on redelivery, as they always did.
const maxUnpublishedResults = 10000

// keepUnpublished keeps the result of a unit that succeeded but could not be published.
func (r *Runner) keepUnpublished(executionID string, result message.Message) {
	if executionID == "" {
		return
	}
	r.unpublishedMu.Lock()
	defer r.unpublishedMu.Unlock()
	if r.unpublished == nil {
		r.unpublished = make(map[string]message.Message)
	}
	if _, exists := r.unpublished[executionID]; !exists {
		r.unpublishedOrder = append(r.unpublishedOrder, executionID)
	}
	r.unpublished[executionID] = result
	for len(r.unpublishedOrder) > maxUnpublishedResults {
		delete(r.unpublished, r.unpublishedOrder[0])
		r.unpublishedOrder = r.unpublishedOrder[1:]
	}
}

// takeUnpublished removes and returns the kept result for an execution, if there is one.
func (r *Runner) takeUnpublished(executionID string) (message.Message, bool) {
	if executionID == "" {
		return message.Message{}, false
	}
	r.unpublishedMu.Lock()
	defer r.unpublishedMu.Unlock()
	result, ok := r.unpublished[executionID]
	if ok {
		delete(r.unpublished, executionID)
		for i, id := range r.unpublishedOrder {
			if id == executionID {
				r.unpublishedOrder = append(r.unpublishedOrder[:i], r.unpublishedOrder[i+1:]...)
				break
			}
		}
	}
	return result, ok
}

const (
	localRunning = 1
	localDone    = 2
	// maxLocalExecutions bounds the executions a runner remembers as finished.
	maxLocalExecutions = 20000
)

// localExecution says whether this process is handling, or has finished, an execution.
func (r *Runner) localExecution(executionID string) int {
	if executionID == "" {
		return 0
	}
	r.localMu.Lock()
	defer r.localMu.Unlock()
	return r.local[executionID]
}

func (r *Runner) setLocalExecution(executionID string, state int) {
	if executionID == "" {
		return
	}
	r.localMu.Lock()
	defer r.localMu.Unlock()
	if r.local == nil {
		r.local = make(map[string]int)
	}
	if _, seen := r.local[executionID]; !seen {
		r.localOrder = append(r.localOrder, executionID)
	}
	r.local[executionID] = state
	for len(r.localOrder) > maxLocalExecutions {
		oldest := r.localOrder[0]
		r.localOrder = r.localOrder[1:]
		if r.local[oldest] != localRunning {
			delete(r.local, oldest)
		}
	}
}

// clearLocalRunning forgets an execution that ended without finishing (it will be retried).
func (r *Runner) clearLocalRunning(executionID string) {
	if executionID == "" {
		return
	}
	r.localMu.Lock()
	defer r.localMu.Unlock()
	if r.local[executionID] == localRunning {
		delete(r.local, executionID)
	}
}
