package registry

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The sets come from the trees in testdata, built by testdata/gen.sh.
var update = flag.Bool("update", false, "rewrite testdata/golden from the findings")

// cases are the trees in testdata/cases, each laid over testdata/base.
var cases = []string{"additive", "head", "compare", "move"}

func load(t *testing.T, name string) *Set {
	t.Helper()
	s, err := Load(filepath.Join("testdata", "sets", name+".binpb"))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func lines(findings []Finding) string {
	var b strings.Builder
	for _, f := range findings {
		b.WriteString(f.String())
		b.WriteByte('\n')
	}
	return b.String()
}

func TestBaseIsClean(t *testing.T) {
	base := load(t, "base")
	if got := Lint(base, nil); len(got) > 0 {
		t.Errorf("base alone:\n%s", lines(got))
	}
	if got := Lint(base, base); len(got) > 0 {
		t.Errorf("base against itself:\n%s", lines(got))
	}
}

// Each case's findings against base match testdata/golden/<case>.txt. Run with -update to rewrite
// the golden files, then read the diff.
func TestCases(t *testing.T) {
	base := load(t, "base")
	for _, name := range cases {
		t.Run(name, func(t *testing.T) {
			got := lines(Lint(load(t, name), base))
			golden := filepath.Join("testdata", "golden", name+".txt")
			if *update {
				if err := os.WriteFile(golden, []byte(got), 0o644); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := os.ReadFile(golden)
			if err != nil {
				t.Fatal(err)
			}
			if got != string(want) {
				t.Errorf("findings differ from %s.\ngot:\n%s\nwant:\n%s", golden, got, want)
			}
		})
	}
}

func TestAdditiveChangesFindNothing(t *testing.T) {
	if got := Lint(load(t, "additive"), load(t, "base")); len(got) > 0 {
		t.Errorf("additive changes:\n%s", lines(got))
	}
}

// Every rule has a case that reports it.
func TestEveryRuleHasACase(t *testing.T) {
	var all strings.Builder
	for _, name := range cases {
		b, err := os.ReadFile(filepath.Join("testdata", "golden", name+".txt"))
		if err != nil {
			t.Fatal(err)
		}
		all.Write(b)
	}
	for _, rule := range []string{
		RuleID, RuleUnregistered, RuleOptionCount, RuleDirectory, RuleRequiredKey, RuleUnknownValue,
		RuleParties, RuleFeatures, RuleSupersedes, RuleAlias, RuleAliasMissing, RuleMove,
		RuleMoveWire, RuleMovedServiceDeprecated, RuleMovedServiceGrows, RuleComponent, RuleMeta,
		RuleKeyChanged, RuleKeyShrank, RuleDeleted,
	} {
		if !strings.Contains(all.String(), "("+rule+")") {
			t.Errorf("no case reports %s", rule)
		}
	}
}

// A NARROWING key loses a value only with a finding. The registry has no such key yet, so this
// builds one: InterfaceSpec.parties, marked NARROWING at the base.
func TestNarrowingKeyReportsALoss(t *testing.T) {
	base := load(t, "base")
	head := load(t, "compare")
	l := &linter{head: head, base: base, ifaces: head.Interfaces()}
	b, h := base.Interfaces()["legacy.shop.v1"], l.ifaces["legacy.shop.v1"]
	fd := b.Spec.Descriptor().Fields().ByName("parties")
	r := l.at("x.proto", span{1, 1, 1, 1})
	l.compareLost(b.Spec, fd, h.Spec, h.Spec.Descriptor().Fields().ByName("parties"), "legacy.shop.v1", "parties", RuleKeyNarrowed, "narrows", r)
	if len(l.findings) != 1 || l.findings[0].Rule != RuleKeyNarrowed || !strings.Contains(l.findings[0].Message, "lost CHECKOUT") {
		t.Errorf("findings: %v", l.findings)
	}
}

// A set built with its imports holds its own descriptor.proto, whose option messages the
// extensions extend: the registry still decodes, with the same findings.
func TestSetWithItsImports(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("testdata", "sets", "move.binpb"))
	if err != nil {
		t.Fatal(err)
	}
	var fds descriptorpb.FileDescriptorSet
	if err := (proto.UnmarshalOptions{Resolver: new(protoregistry.Types)}).Unmarshal(b, &fds); err != nil {
		t.Fatal(err)
	}
	var wkt []*descriptorpb.FileDescriptorProto
	for _, fd := range []protoreflect.FileDescriptor{
		descriptorpb.File_google_protobuf_descriptor_proto,
		timestamppb.File_google_protobuf_timestamp_proto,
		durationpb.File_google_protobuf_duration_proto,
	} {
		wkt = append(wkt, protodesc.ToFileDescriptorProto(fd))
	}
	fds.File = append(wkt, fds.File...)
	head, err := New(&fds)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := head.Files.FindFileByPath("google/protobuf/descriptor.proto"); err != nil {
		t.Fatal(err)
	}
	got := lines(Lint(head, load(t, "base")))
	want := lines(Lint(load(t, "move"), load(t, "base")))
	if got != want || got == "" {
		t.Errorf("with imports:\n%s\nwithout:\n%s", got, want)
	}
}

func TestSetWithoutRegistry(t *testing.T) {
	s, err := New(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{
		protodesc.ToFileDescriptorProto(emptypb.File_google_protobuf_empty_proto),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if got := Lint(s, load(t, "base")); got != nil {
		t.Errorf("findings: %v", got)
	}
	if len(s.Interfaces()) != 0 || s.Components() != nil {
		t.Error("a set without the registry has interfaces or components")
	}
}

func TestLoadErrors(t *testing.T) {
	dir := t.TempDir()
	if _, err := Load(filepath.Join(dir, "missing.binpb")); err == nil {
		t.Error("a missing file loaded")
	}
	bad := filepath.Join(dir, "bad.binpb")
	if err := os.WriteFile(bad, []byte{0x0a, 0x80}, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(bad); err == nil || !strings.Contains(err.Error(), "not a FileDescriptorSet") {
		t.Errorf("bad bytes: %v", err)
	}
	name, dep := "a.proto", "missing.proto"
	_, err := New(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{
		{Name: &name, Dependency: []string{dep}},
	}})
	if err == nil || !strings.Contains(err.Error(), "missing.proto: imported, but neither in the set nor linked") {
		t.Errorf("unresolved import: %v", err)
	}
}

func TestFindingJSONIsBufs(t *testing.T) {
	b, err := json.Marshal(Finding{Path: "a.proto", Line: 1, Column: 2, EndLine: 3, EndColumn: 4, Rule: RuleID, Message: "m"})
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"path":"a.proto","start_line":1,"start_column":2,"end_line":3,"end_column":4,"type":"REGISTRY_ID","message":"m"}`
	if string(b) != want {
		t.Errorf("got %s", b)
	}
}

func TestAliasID(t *testing.T) {
	for pkg, want := range map[string]string{
		"hermes":       "legacy.hermes.v1",
		"audit.v1":     "legacy.audit.v1",
		"http_trigger": "legacy.http_trigger.v1",
		"a.b.v2":       "legacy.a_b.v2",
		"v1":           "legacy.v1.v1",
	} {
		if got := aliasID(pkg); got != want {
			t.Errorf("aliasID(%q) = %q, want %q", pkg, got, want)
		}
	}
}

func TestIDGrammar(t *testing.T) {
	for id, want := range map[string]bool{
		"run.node_events.v1":      true,
		"trigger.http.route.v1":   true,
		"instance.acme_dns01.v12": true,
		"run.v1":                  false,
		"run.units.v0":            false,
		"run.units":               false,
		"Run.units.v1":            false,
		"run.node__events.v1":     false,
		"run.node_events_.v1":     false,
		"run.1units.v1":           false,
	} {
		if got := idRE.MatchString(id); got != want {
			t.Errorf("%s: valid = %v, want %v", id, got, want)
		}
	}
}

func TestThirdPartyPackagesArentLegacy(t *testing.T) {
	for pkg, want := range map[string]bool{
		"google.api": true,
		"grpc.gateway.protoc_gen_openapiv2.options": true,
		"buf.validate": true,
		"validate":     true,
		"grpcish":      false,
		"hermes":       false,
		"audit.v1":     false,
	} {
		if got := thirdParty(pkg); got != want {
			t.Errorf("thirdParty(%q) = %v, want %v", pkg, got, want)
		}
	}
}
