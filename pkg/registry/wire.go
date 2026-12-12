package registry

import (
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// checkWire checks that a move keeps the wire of the legacy services it carries. Each legacy
// service pairs with the interface's service of the same name or, when one of each is left, with
// the other. The interface may add RPCs, fields and enum values; it keeps every legacy RPC's name
// and streaming, every field's number, name, JSON name, type, cardinality and oneof, every enum
// value's number and name (REST JSON writes enum values by name), and every HTTP annotation, though
// an RPC that had none may gain one. Type names may change, because none is on the wire. Well-known
// and googleapis types stay as they are.
func (l *linter) checkWire(i *Interface, legacy []protoreflect.ServiceDescriptor, r reporter) {
	var domain []protoreflect.ServiceDescriptor
	for _, fd := range l.head.Packages()[i.File.Package()] {
		for k := 0; k < fd.Services().Len(); k++ {
			domain = append(domain, fd.Services().Get(k))
		}
	}
	w := &wire{seen: map[[2]protoreflect.FullName]bool{}}
	for _, p := range pairServices(legacy, domain) {
		if p.domain == nil {
			r(RuleMoveWire, "%s carries no service for %s", i.ID, p.legacy.FullName())
			continue
		}
		l.compareService(i, p.legacy, p.domain, w)
	}
}

type servicePair struct {
	legacy, domain protoreflect.ServiceDescriptor
}

func pairServices(legacy, domain []protoreflect.ServiceDescriptor) []servicePair {
	byName := map[protoreflect.Name]protoreflect.ServiceDescriptor{}
	for _, sd := range domain {
		byName[sd.Name()] = sd
	}
	pairs := make([]servicePair, len(legacy))
	used := map[protoreflect.FullName]bool{}
	var unpaired []int
	for k, ls := range legacy {
		pairs[k].legacy = ls
		if ds := byName[ls.Name()]; ds != nil && !used[ds.FullName()] {
			pairs[k].domain = ds
			used[ds.FullName()] = true
		} else {
			unpaired = append(unpaired, k)
		}
	}
	var left []protoreflect.ServiceDescriptor
	for _, ds := range domain {
		if !used[ds.FullName()] {
			left = append(left, ds)
		}
	}
	if len(unpaired) == 1 && len(left) == 1 {
		pairs[unpaired[0]].domain = left[0]
	}
	return pairs
}

func (l *linter) compareService(i *Interface, ls, ds protoreflect.ServiceDescriptor, w *wire) {
	for k := 0; k < ls.Methods().Len(); k++ {
		lm := ls.Methods().Get(k)
		dm := ds.Methods().ByName(lm.Name())
		if dm == nil {
			l.atDescriptor(l.head, ds)(RuleMoveWire, "%s: %s has no RPC %s, which %s has", i.ID, ds.FullName(), lm.Name(), ls.FullName())
			continue
		}
		r := l.atDescriptor(l.head, dm)
		label := fmt.Sprintf("%s: %s.%s", i.ID, ds.Name(), dm.Name())
		if lm.IsStreamingClient() != dm.IsStreamingClient() || lm.IsStreamingServer() != dm.IsStreamingServer() {
			r(RuleMoveWire, "%s streams %s, and %s streams %s", label, streaming(dm), lm.FullName(), streaming(lm))
		}
		w.diffs = nil
		w.message(lm.Input(), dm.Input(), "request")
		w.message(lm.Output(), dm.Output(), "response")
		for _, d := range w.diffs {
			r(RuleMoveWire, "%s doesn't keep the wire of %s: %s", label, lm.FullName(), d)
		}
		lr, lok := l.head.Option(lm, httpOption)
		if !lok {
			continue
		}
		dr, dok := l.head.Option(dm, httpOption)
		switch {
		case !dok:
			r(RuleMoveWire, "%s has no HTTP annotation, and %s has %s", label, lm.FullName(), renderMessage(lr))
		case !proto.Equal(lr.Interface(), dr.Interface()):
			r(RuleMoveWire, "%s has the HTTP annotation %s, and %s has %s", label, renderMessage(dr), lm.FullName(), renderMessage(lr))
		}
	}
}

func streaming(m protoreflect.MethodDescriptor) string {
	switch {
	case m.IsStreamingClient() && m.IsStreamingServer():
		return "both ways"
	case m.IsStreamingClient():
		return "requests"
	case m.IsStreamingServer():
		return "responses"
	}
	return "nothing"
}

// wire compares a legacy message with its copy, and collects the differences.
type wire struct {
	seen  map[[2]protoreflect.FullName]bool
	diffs []string
}

func (w *wire) diff(path, format string, args ...any) {
	w.diffs = append(w.diffs, path+" "+fmt.Sprintf(format, args...))
}

// fixed reports whether a type keeps its name in a copy: well-known and googleapis types do.
func fixed(name protoreflect.FullName) bool { return strings.HasPrefix(string(name), "google.") }

func (w *wire) message(lm, dm protoreflect.MessageDescriptor, path string) {
	if fixed(lm.FullName()) || fixed(dm.FullName()) {
		if lm.FullName() != dm.FullName() {
			w.diff(path, "is %s, and was %s", dm.FullName(), lm.FullName())
		}
		return
	}
	key := [2]protoreflect.FullName{lm.FullName(), dm.FullName()}
	if w.seen[key] {
		return
	}
	w.seen[key] = true
	for k := 0; k < lm.Fields().Len(); k++ {
		lf := lm.Fields().Get(k)
		df := dm.Fields().ByNumber(lf.Number())
		if df == nil {
			w.diff(path, "has no field %d, which was %s", lf.Number(), lf.Name())
			continue
		}
		w.field(lf, df, path+"."+string(lf.Name()))
	}
}

// field compares a legacy field with its copy. path names the field, and the findings add its
// number; a message or enum it holds is compared under path.
func (w *wire) field(lf, df protoreflect.FieldDescriptor, path string) {
	at := fmt.Sprintf("%s (field %d)", path, lf.Number())
	if lf.Name() != df.Name() {
		w.diff(at, "is named %s", df.Name())
	}
	if lf.JSONName() != df.JSONName() {
		w.diff(at, "has the JSON name %s, and had %s", df.JSONName(), lf.JSONName())
	}
	if lf.Kind() != df.Kind() {
		w.diff(at, "is %s, and was %s", df.Kind(), lf.Kind())
		return
	}
	if was, is := cardinality(lf), cardinality(df); was != is {
		w.diff(at, "is %s, and was %s", is, was)
		return
	}
	lo, do := realOneof(lf), realOneof(df)
	switch {
	case lo == nil && do != nil:
		w.diff(at, "is in oneof %s, and wasn't in a oneof", do.Name())
	case lo != nil && do == nil:
		w.diff(at, "isn't in a oneof, and was in %s", lo.Name())
	case lo != nil:
		for k := 0; k < lo.Fields().Len(); k++ {
			if n := lo.Fields().Get(k).Number(); do.Fields().ByNumber(n) == nil {
				w.diff(at, "is in oneof %s, which doesn't hold field %d, and %s held both", do.Name(), n, lo.Name())
			}
		}
	}
	switch {
	case lf.Message() != nil && (fixed(lf.Message().FullName()) || fixed(df.Message().FullName())):
		if lf.Message().FullName() != df.Message().FullName() {
			w.diff(at, "is %s, and was %s", df.Message().FullName(), lf.Message().FullName())
		}
	case lf.Message() != nil:
		w.message(lf.Message(), df.Message(), path)
	case lf.Enum() != nil:
		w.enum(lf.Enum(), df.Enum(), at)
	}
}

func cardinality(fd protoreflect.FieldDescriptor) string {
	switch {
	case fd.IsMap():
		return "a map"
	case fd.IsList():
		return "repeated"
	}
	return "singular"
}

func realOneof(fd protoreflect.FieldDescriptor) protoreflect.OneofDescriptor {
	if o := fd.ContainingOneof(); o != nil && !o.IsSynthetic() {
		return o
	}
	return nil
}

func (w *wire) enum(le, de protoreflect.EnumDescriptor, path string) {
	if fixed(le.FullName()) || fixed(de.FullName()) {
		if le.FullName() != de.FullName() {
			w.diff(path, "is %s, and was %s", de.FullName(), le.FullName())
		}
		return
	}
	key := [2]protoreflect.FullName{le.FullName(), de.FullName()}
	if w.seen[key] {
		return
	}
	w.seen[key] = true
	for k := 0; k < le.Values().Len(); k++ {
		lv := le.Values().Get(k)
		dv := de.Values().ByNumber(lv.Number())
		switch {
		case dv == nil:
			w.diff(path, "has no enum value %d, which was %s", lv.Number(), lv.Name())
		case dv.Name() != lv.Name():
			w.diff(path, "has enum value %d named %s, and it was %s", lv.Number(), dv.Name(), lv.Name())
		}
	}
}
