package traits_test

// An external test package: segment imports plan, which imports traits.
import (
	"strings"
	"testing"

	"github.com/wehubfusion/Icarus/pkg/execspec/segment"
	"github.com/wehubfusion/Icarus/pkg/execspec/traits"
)

func TestStreamsTable(t *testing.T) {
	rows := traits.Streams()
	if len(rows) == 0 {
		t.Fatal("empty stream table")
	}
	seen := map[string]map[string]bool{"plugin": {}, "stream": {}, "durable": {}, "runner": {}}
	add := func(kind, v string, row traits.StreamRow) {
		if v == "" {
			t.Errorf("%+v: empty %s", row, kind)
			return
		}
		if seen[kind][v] {
			t.Errorf("%+v: %s %q appears twice", row, kind, v)
		}
		seen[kind][v] = true
	}
	for _, r := range rows {
		add("plugin", r.PluginType, r)
		add("stream", r.BaseStream, r)
		add("durable", r.DurablePrefix, r)
		add("runner", r.RunnerKey, r)
		if r.BaseStream != strings.ToUpper(r.BaseStream) || strings.ContainsAny(r.BaseStream, ".*> ") {
			t.Errorf("%+v: base stream must be an upper-case NATS stream name", r)
		}
		if !strings.HasSuffix(r.DurablePrefix, "-consumer") {
			t.Errorf("%+v: durable prefix must end in -consumer", r)
		}
		if segment.IsClassStream(r.BaseStream) {
			t.Errorf("%+v: a class stream is not a per-plugin stream", r)
		}
	}
	for _, c := range segment.ClassStreams() {
		if seen["runner"][c.RunnerKey] || seen["durable"][c.Durable] {
			t.Errorf("class stream %s shares a runner key or durable with a per-plugin stream", c.Stream)
		}
	}
}

func TestStreamsReturnsACopy(t *testing.T) {
	rows := traits.Streams()
	rows[0].BaseStream = "CHANGED"
	if traits.Streams()[0].BaseStream == "CHANGED" {
		t.Fatal("Streams must return a copy")
	}
}

func TestStreamFor(t *testing.T) {
	r, ok := traits.StreamFor("plugin-transform")
	if !ok || r.BaseStream != "TRANSFORM_REQUESTS" || r.DurablePrefix != "plugin-transform-consumer" || r.RunnerKey != "plugin-transform" {
		t.Fatalf("traits.StreamFor(plugin-transform) = %+v, %v", r, ok)
	}
	if r, ok := traits.StreamFor("plugin-sftp-client"); !ok || r.DurablePrefix != "sftp-client-consumer" {
		t.Fatalf("traits.StreamFor(plugin-sftp-client) = %+v, %v; the SFTP durable is sftp-client-consumer", r, ok)
	}
	if _, ok := traits.StreamFor("plugin-js"); ok {
		t.Fatal("an embeddable type has no per-plugin stream of its own")
	}
}
