package segment

import "testing"

func TestClassStreamsTable(t *testing.T) {
	cs := ClassStreams()
	if len(cs) != 3 || cs[0].Stream != "SEGMENTS_SYNC" || cs[1].Durable != "segments-async-consumer" || cs[2].RunnerKey != "segments-heavy" {
		t.Fatalf("table %+v", cs)
	}
	if StreamForClass(ClassHeavy) != StreamHeavy || StreamForClass("x") != "" {
		t.Fatal("StreamForClass")
	}
	if !IsClassStream("SEGMENTS_ASYNC_UAT") || !IsClassStream("SEGMENTS_SYNC") || IsClassStream("EMBEDDED_UNIT_EXECUTOR") {
		t.Fatal("IsClassStream")
	}
}

func TestCapabilityKey(t *testing.T) {
	if k := CapabilityKey("", "elysium-2.local"); k != CloudRunnerToken+".elysium-2_local" {
		t.Fatalf("key %q", k)
	}
	if RunnerOfKey("r1.pod_a") != "r1" {
		t.Fatal("RunnerOfKey")
	}
}
