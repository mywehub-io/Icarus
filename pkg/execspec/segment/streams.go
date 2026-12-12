package segment

import (
	"strings"
	"time"
)

// The three class streams segments travel on (Olympus/docs/architecture/event-streams.md). Zeus creates them at start; Elysium
// consumes them. A plan v3 segment is never published to a per-plugin stream.
const (
	StreamSync  = "SEGMENTS_SYNC"
	StreamAsync = "SEGMENTS_ASYNC"
	StreamHeavy = "SEGMENTS_HEAVY"
)

// classStreams maps each class to its stream base and Elysium durable prefix. The one table
// Zeus and Elysium both read.
var classStreams = []struct {
	Class, Stream, Durable, RunnerKey string
}{
	{ClassSync, StreamSync, "segments-sync-consumer", "segments-sync"},
	{ClassAsync, StreamAsync, "segments-async-consumer", "segments-async"},
	{ClassHeavy, StreamHeavy, "segments-heavy-consumer", "segments-heavy"},
}

// ClassStream is one class's stream base, Elysium durable prefix and Elysium runner key.
type ClassStream struct {
	Class     string // "sync" | "async" | "heavy"
	Stream    string // stream base, before the stack suffix
	Durable   string // Elysium durable prefix, "-<runner>" appended for a customer runner
	RunnerKey string // Elysium runner key ("segments-sync", ...)
}

// ClassStreams is the three class streams, in sync, async, heavy order.
func ClassStreams() []ClassStream {
	out := make([]ClassStream, len(classStreams))
	for i, c := range classStreams {
		out[i] = ClassStream(c)
	}
	return out
}

// StreamForClass is a class's stream base, "" for an unknown class.
func StreamForClass(class string) string {
	for _, c := range classStreams {
		if c.Class == class {
			return c.Stream
		}
	}
	return ""
}

// IsClassStream reports whether a stream name (with or without its stack suffix) is a class stream.
func IsClassStream(name string) bool {
	for _, c := range classStreams {
		if name == c.Stream || strings.HasPrefix(name, c.Stream+"_") {
			return true
		}
	}
	return false
}

// CapabilitiesBucket is the KV bucket Elysium pods write their Capability to. No stack suffix,
// like EXECUTION_HEARTBEATS, so the runner template's bucket loop covers it (Olympus/docs/operations/nats-operator-mode.md).
const CapabilitiesBucket = "RUNNER_CAPABILITIES"

// CapabilityTTL is how long an entry lives with no refresh: three missed writes.
const CapabilityTTL = 90 * time.Second

// CapabilityInterval is how often a pod rewrites its entry.
const CapabilityInterval = 30 * time.Second

// CloudRunnerToken is the runner token of the WeHub Cloud runner in subjects and keys.
const CloudRunnerToken = "00000000-0000-0000-0000-000000000000"

// CapabilityKey is "<runnerToken>.<podId>", the pod id's dots replaced by "_". An empty runner
// id is the WeHub Cloud runner.
func CapabilityKey(runnerID, podID string) string {
	if runnerID == "" {
		runnerID = CloudRunnerToken
	}
	return runnerID + "." + strings.ReplaceAll(podID, ".", "_")
}

// RunnerOfKey is the runner token of a capability key.
func RunnerOfKey(key string) string {
	if i := strings.IndexByte(key, '.'); i >= 0 {
		return key[:i]
	}
	return key
}
