package registry

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

// The rules a finding names.
const (
	RuleID                     = "REGISTRY_ID"
	RuleUnregistered           = "REGISTRY_UNREGISTERED"
	RuleOptionCount            = "REGISTRY_OPTION_COUNT"
	RuleDirectory              = "REGISTRY_DIRECTORY"
	RuleRequiredKey            = "REGISTRY_REQUIRED_KEY"
	RuleUnknownValue           = "REGISTRY_UNKNOWN_VALUE"
	RuleParties                = "REGISTRY_PARTIES"
	RuleFeatures               = "REGISTRY_FEATURES"
	RuleSupersedes             = "REGISTRY_SUPERSEDES"
	RuleAlias                  = "REGISTRY_ALIAS"
	RuleAliasMissing           = "REGISTRY_ALIAS_MISSING"
	RuleMove                   = "REGISTRY_MOVE"
	RuleMoveWire               = "REGISTRY_MOVE_WIRE"
	RuleMovedServiceDeprecated = "REGISTRY_MOVED_SERVICE_DEPRECATED"
	RuleMovedServiceGrows      = "REGISTRY_MOVED_SERVICE_GROWS"
	RuleComponent              = "REGISTRY_COMPONENT"
	RuleMeta                   = "REGISTRY_META"
	RuleKeyChanged             = "REGISTRY_KEY_CHANGED"
	RuleKeyShrank              = "REGISTRY_KEY_SHRANK"
	RuleKeyNarrowed            = "REGISTRY_KEY_NARROWED"
	RuleDeleted                = "REGISTRY_DELETED"
)

// The change classes of the (meta) option.
const (
	changeFrozen    = "FROZEN"
	changeAddOnly   = "ADD_ONLY"
	changeNarrowing = "NARROWING"
	changeFree      = "FREE"
)

var (
	segment     = `[a-z][a-z0-9]*(?:_[a-z0-9]+)*`
	segmentRE   = regexp.MustCompile(`^` + segment + `$`)
	idRE        = regexp.MustCompile(`^` + segment + `(?:\.` + segment + `)+\.v[1-9][0-9]*$`)
	versionRE   = regexp.MustCompile(`^v[1-9][0-9]*$`)
	componentRE = regexp.MustCompile(`^[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)*$`)
)

// Finding is one problem the lint found. Its JSON form is buf's (`buf lint --error-format json`), so
// the tooling that reads buf's findings reads these too.
type Finding struct {
	Path      string `json:"path"`
	Line      int    `json:"start_line"`
	Column    int    `json:"start_column"`
	EndLine   int    `json:"end_line"`
	EndColumn int    `json:"end_column"`
	Rule      string `json:"type"`
	Message   string `json:"message"`
}

// String is the finding in buf's text form, with the rule after the message.
func (f Finding) String() string {
	return fmt.Sprintf("%s:%d:%d:%s (%s)", f.Path, f.Line, f.Column, f.Message, f.Rule)
}

// Lint checks head's registry and, when base isn't nil, compares head's registry with base's: the
// checks protos CI runs on a PR, with base at the PR's target. A set without the registry has
// nothing to check.
func Lint(head, base *Set) []Finding {
	if !head.hasRegistry() {
		return nil
	}
	l := &linter{head: head, ifaces: head.Interfaces(), legacy: head.LegacyPackages()}
	l.index()
	l.checkMeta()
	l.checkPackages()
	for _, id := range sortedKeys(l.ifaces) {
		l.checkInterface(l.ifaces[id])
	}
	l.checkLegacyCoverage()
	l.checkComponents()
	if base != nil && base.hasRegistry() {
		l.base = base
		l.compareMeta()
		l.compareInterfaces()
		l.compareComponents()
		l.compareMovedServices()
	}
	return l.sorted()
}

type linter struct {
	head, base *Set
	ifaces     map[string]*Interface
	legacy     map[protoreflect.FullName][]protoreflect.FileDescriptor
	// aliasOf maps each legacy package to its first alias, and movedTo each legacy service to the
	// first interface that names it in moved_from.
	aliasOf  map[string]string
	movedTo  map[string]string
	findings []Finding
}

// reporter reports findings at one place.
type reporter func(rule, format string, args ...any)

func (l *linter) at(file string, sp span) reporter {
	return func(rule, format string, args ...any) {
		l.findings = append(l.findings, Finding{
			Path: file, Line: sp.line, Column: sp.column, EndLine: sp.endLine, EndColumn: sp.endColumn,
			Rule: rule, Message: fmt.Sprintf(format, args...),
		})
	}
}

// atOption reports at an interface's option statement.
func (l *linter) atOption(s *Set, i *Interface) reporter {
	return l.at(i.File.Path(), s.position(i.File.Path(), s.optionPaths()...))
}

// atDescriptor reports at a descriptor's declaration, or its file's package statement.
func (l *linter) atDescriptor(s *Set, d protoreflect.Descriptor) reporter {
	file := d.ParentFile().Path()
	return l.at(file, s.position(file, descriptorPath(d), []int32{filePackage}))
}

func (l *linter) sorted() []Finding {
	sort.SliceStable(l.findings, func(a, b int) bool {
		fa, fb := l.findings[a], l.findings[b]
		if fa.Path != fb.Path {
			return fa.Path < fb.Path
		}
		if fa.Line != fb.Line {
			return fa.Line < fb.Line
		}
		if fa.Column != fb.Column {
			return fa.Column < fb.Column
		}
		if fa.Rule != fb.Rule {
			return fa.Rule < fb.Rule
		}
		return fa.Message < fb.Message
	})
	out := l.findings[:0]
	for k, f := range l.findings {
		if k == 0 || f != l.findings[k-1] {
			out = append(out, f)
		}
	}
	return out
}

// index finds each legacy package's alias, preferring the one with the ID the package gives, and
// the interface each legacy service moved to.
func (l *linter) index() {
	l.aliasOf = map[string]string{}
	l.movedTo = map[string]string{}
	ids := sortedKeys(l.ifaces)
	for _, id := range ids {
		if p := l.ifaces[id].String("package"); p != "" && aliasID(p) == id {
			l.aliasOf[p] = id
		}
	}
	for _, id := range ids {
		i := l.ifaces[id]
		if i.Group() == legacyGroup {
			if p := i.String("package"); p != "" && l.aliasOf[p] == "" {
				l.aliasOf[p] = id
			}
			continue
		}
		for _, e := range i.Strings("moved_from") {
			if l.movedTo[e] == "" {
				l.movedTo[e] = id
			}
		}
	}
}

// keyMessages returns the messages whose fields are registry keys: the types of the (interface) and
// (component) options, and the registry's message types their fields reach.
func (s *Set) keyMessages() []protoreflect.MessageDescriptor {
	var out []protoreflect.MessageDescriptor
	seen := map[protoreflect.FullName]bool{}
	var walk func(md protoreflect.MessageDescriptor)
	walk = func(md protoreflect.MessageDescriptor) {
		if md == nil || seen[md.FullName()] || md.ParentFile().Package() != RegistryPackage {
			return
		}
		seen[md.FullName()] = true
		out = append(out, md)
		for k := 0; k < md.Fields().Len(); k++ {
			walk(md.Fields().Get(k).Message())
		}
	}
	for _, name := range []protoreflect.FullName{InterfaceOption, ComponentOption} {
		if xt, err := s.types.FindExtensionByName(name); err == nil {
			walk(xt.TypeDescriptor().Message())
		}
	}
	return out
}

// isKeyMessage reports whether md's fields are registry keys, as keyMessages finds them.
func isKeyMessage(md protoreflect.MessageDescriptor) bool {
	return md != nil && md.ParentFile().Package() == RegistryPackage
}

func knownChange(c string) bool {
	switch c {
	case changeFrozen, changeAddOnly, changeNarrowing, changeFree:
		return true
	}
	return false
}

// checkMeta checks that every key says what it records, what its absence means and how it changes.
func (l *linter) checkMeta() {
	for _, md := range l.head.keyMessages() {
		for k := 0; k < md.Fields().Len(); k++ {
			fd := md.Fields().Get(k)
			r := l.atDescriptor(l.head, fd)
			meta, ok := l.head.Option(fd, MetaOption)
			if !ok {
				r(RuleMeta, "key %s has no (meta) option, so nothing says how it may change", fd.FullName())
				continue
			}
			var missing []string
			for _, key := range []protoreflect.Name{"concept", "absent"} {
				if stringKey(meta, key) == "" {
					missing = append(missing, string(key))
				}
			}
			switch change := enumName(meta, "change"); {
			case change == "":
				missing = append(missing, "change")
			case !knownChange(change):
				r(RuleMeta, "key %s has the change class %s, which this tool doesn't know, so it compares nothing on the key", fd.FullName(), change)
			}
			if len(missing) > 0 {
				r(RuleMeta, "the (meta) option of key %s doesn't set %s", fd.FullName(), strings.Join(missing, ", "))
			}
		}
	}
}

func stringKey(m protoreflect.Message, key protoreflect.Name) string {
	fd := m.Descriptor().Fields().ByName(key)
	if fd == nil || fd.Kind() != protoreflect.StringKind || fd.IsList() || !m.Has(fd) {
		return ""
	}
	return m.Get(fd).String()
}

// checkPackages checks each interface package's name, its option count and the option's file.
func (l *linter) checkPackages() {
	pkgs := l.head.Packages()
	for _, p := range sortedKeys(pkgs) {
		files := pkgs[p]
		id := strings.TrimPrefix(string(p), interfacePrefix)
		valid := idRE.MatchString(id)
		if !valid {
			l.atDescriptor(l.head, files[0])(RuleID, "package %s isn't wehub.<group>.<name>.v<major>: each segment is lower snake case, with at least one name segment, and the major is v1 or above", p)
		}
		var withOption []protoreflect.FileDescriptor
		for _, fd := range files {
			if _, ok := l.head.Option(fd, InterfaceOption); ok {
				withOption = append(withOption, fd)
			}
		}
		if len(withOption) == 0 {
			l.atDescriptor(l.head, files[0])(RuleUnregistered, "package %s doesn't set the (wehub.registry.v1.interface) option, so the registry doesn't know it", p)
			continue
		}
		for _, fd := range withOption[1:] {
			l.at(fd.Path(), l.head.position(fd.Path(), l.head.optionPaths()...))(RuleOptionCount, "package %s sets the (interface) option in %s already; a package sets it once", p, withOption[0].Path())
		}
		if want := optionFile(id); valid && withOption[0].Path() != want {
			l.at(withOption[0].Path(), l.head.position(withOption[0].Path(), l.head.optionPaths()...))(RuleDirectory, "the (interface) option of %s belongs in %s", id, want)
		}
	}
}

// optionFile is the file that sets an ID's option: run.node_events.v1 in
// wehub/run/node_events/v1/node_events.proto.
func optionFile(id string) string {
	segs := strings.Split(id, ".")
	return "wehub/" + strings.Join(segs, "/") + "/" + segs[len(segs)-2] + ".proto"
}

// checkInterface checks one interface version's keys.
func (l *linter) checkInterface(i *Interface) {
	r := l.atOption(l.head, i)
	l.checkKeys(i.Spec, i.ID, "", r)

	owner := i.Enum("owner")
	seen := map[string]bool{}
	for _, p := range i.Enums("parties") {
		if owner != "" && p == owner {
			r(RuleParties, "%s: the owner %s is also a party; the parties are the components at the other end", i.ID, p)
		}
		if seen[p] {
			r(RuleParties, "%s: party %s is listed twice", i.ID, p)
		}
		seen[p] = true
	}

	names := map[string]bool{}
	if fd := i.Spec.Descriptor().Fields().ByName("features"); fd != nil && fd.IsList() && fd.Message() != nil {
		list := i.Spec.Get(fd).List()
		for k := 0; k < list.Len(); k++ {
			name := stringKey(list.Get(k).Message(), "name")
			if name == "" {
				continue
			}
			if !segmentRE.MatchString(name) {
				r(RuleFeatures, "%s: feature %q isn't lower snake case", i.ID, name)
			}
			if names[name] {
				r(RuleFeatures, "%s: feature %q is listed twice", i.ID, name)
			}
			names[name] = true
		}
	}

	for _, e := range i.Strings("supersedes") {
		l.checkSupersedes(i, e, r)
	}

	pkg := i.String("package")
	switch {
	case i.Group() == legacyGroup:
		l.checkAlias(i, pkg, r)
	case pkg != "":
		r(RuleAlias, "%s: only an alias, in the legacy group, sets package", i.ID)
	}
	if moved := i.Strings("moved_from"); len(moved) > 0 && i.Group() != legacyGroup {
		l.checkMove(i, moved, r)
	}
}

// checkKeys reports required keys that are unset and enum values their vocabulary doesn't define,
// in m and the key messages it holds, as each key's (meta) option says.
func (l *linter) checkKeys(m protoreflect.Message, label, prefix string, r reporter) {
	fields := m.Descriptor().Fields()
	for k := 0; k < fields.Len(); k++ {
		fd := fields.Get(k)
		name := prefix + string(fd.Name())
		if meta, ok := l.head.Option(fd, MetaOption); ok && stringKey(meta, "absent") == "required" && !m.Has(fd) {
			r(RuleRequiredKey, "%s: key %s is required", label, name)
		}
		if ed := fd.Enum(); ed != nil {
			var values []protoreflect.EnumNumber
			if fd.IsList() {
				list := m.Get(fd).List()
				for j := 0; j < list.Len(); j++ {
					values = append(values, list.Get(j).Enum())
				}
			} else if m.Has(fd) {
				values = append(values, m.Get(fd).Enum())
			}
			for _, v := range values {
				if v == 0 || ed.Values().ByNumber(v) == nil {
					r(RuleUnknownValue, "%s: key %s holds %s, which isn't a value of %s", label, name, valueName(ed, v), ed.FullName())
				}
			}
		}
		if !isKeyMessage(fd.Message()) || fd.IsMap() {
			continue
		}
		if fd.IsList() {
			list := m.Get(fd).List()
			for j := 0; j < list.Len(); j++ {
				l.checkKeys(list.Get(j).Message(), label, fmt.Sprintf("%s[%d].", name, j), r)
			}
		} else if m.Has(fd) {
			l.checkKeys(m.Get(fd).Message(), label, name+".", r)
		}
	}
}

// checkSupersedes checks one supersedes entry: an interface ID, or <alias ID>/<Service>.
func (l *linter) checkSupersedes(i *Interface, entry string, r reporter) {
	id, svc, named := strings.Cut(entry, "/")
	if id == i.ID {
		r(RuleSupersedes, "%s supersedes itself", i.ID)
		return
	}
	target := l.ifaces[id]
	if target == nil {
		r(RuleSupersedes, "%s: supersedes %q, which isn't a registered interface", i.ID, entry)
		return
	}
	if !named {
		return
	}
	if target.Group() != legacyGroup {
		r(RuleSupersedes, "%s: supersedes %q, but only a legacy alias's entry names a service", i.ID, entry)
		return
	}
	pkg := target.String("package")
	if sd := l.legacyService(protoreflect.FullName(pkg + "." + svc)); sd == nil {
		r(RuleSupersedes, "%s: supersedes %q, but legacy package %s has no service %s", i.ID, entry, pkg, svc)
	}
}

// legacyService finds a service in a legacy package, or returns nil.
func (l *linter) legacyService(name protoreflect.FullName) protoreflect.ServiceDescriptor {
	return findService(l.head, name)
}

func findService(s *Set, name protoreflect.FullName) protoreflect.ServiceDescriptor {
	d, err := s.Files.FindDescriptorByName(name)
	if err != nil {
		return nil
	}
	sd, ok := d.(protoreflect.ServiceDescriptor)
	if !ok || strings.HasPrefix(string(sd.ParentFile().Package()), interfacePrefix) {
		return nil
	}
	return sd
}

// aliasID is the ID of a legacy package's alias: legacy.hermes.v1 for hermes, legacy.audit.v1 for
// audit.v1.
func aliasID(pkg string) string {
	name, major := pkg, "1"
	if k := strings.LastIndex(pkg, "."); k >= 0 && versionRE.MatchString(pkg[k+1:]) {
		name, major = pkg[:k], pkg[k+2:]
	}
	return legacyGroup + "." + strings.ReplaceAll(name, ".", "_") + ".v" + major
}

// checkAlias checks a package in the legacy group, which is an alias of a legacy package.
func (l *linter) checkAlias(i *Interface, pkg string, r reporter) {
	if pkg == "" {
		r(RuleAlias, "%s: a package in the legacy group is an alias, and names its legacy package in the package key", i.ID)
		return
	}
	if want := aliasID(pkg); want != i.ID {
		r(RuleAlias, "%s: the alias of legacy package %s is %s", i.ID, pkg, want)
	}
	if len(l.legacy[protoreflect.FullName(pkg)]) == 0 {
		r(RuleAliasMissing, "%s: legacy package %s isn't in the set, or defines nothing", i.ID, pkg)
	}
	if first := l.aliasOf[pkg]; first != i.ID {
		r(RuleAlias, "%s: legacy package %s has the alias %s already", i.ID, pkg, first)
	}
	for _, fd := range l.head.Packages()[i.File.Package()] {
		if fd.Messages().Len()+fd.Enums().Len()+fd.Services().Len()+fd.Extensions().Len() > 0 {
			r(RuleAlias, "%s: an alias holds only its option, and %s defines more", i.ID, fd.Path())
		}
	}
	if len(i.Strings("moved_from")) > 0 {
		r(RuleAlias, "%s: an alias isn't a move, so it has no moved_from", i.ID)
	}
}

// checkLegacyCoverage reports each legacy package that has no alias.
func (l *linter) checkLegacyCoverage() {
	for _, p := range sortedKeys(l.legacy) {
		if l.aliasOf[string(p)] == "" {
			l.atDescriptor(l.head, l.legacy[p][0])(RuleUnregistered, "legacy package %s has no alias (%s), so the registry doesn't know it", p, aliasID(string(p)))
		}
	}
}

// checkMove checks a move's legacy services, then its wire against theirs.
func (l *linter) checkMove(i *Interface, moved []string, r reporter) {
	var services []protoreflect.ServiceDescriptor
	for _, e := range moved {
		sd := l.legacyService(protoreflect.FullName(e))
		if sd == nil {
			r(RuleMove, "%s: moved_from names %s, which isn't a service in a legacy package", i.ID, e)
			continue
		}
		if first := l.movedTo[e]; first != i.ID {
			r(RuleMove, "%s: %s moved to %s already", i.ID, e, first)
			continue
		}
		pkg := string(sd.ParentFile().Package())
		if alias := l.ifaces[l.aliasOf[pkg]]; alias != nil {
			if was, is := alias.Enum("owner"), i.Enum("owner"); was != "" && is != "" && was != is {
				r(RuleMove, "%s: %s's server is %s, the owner of %s, and a move keeps its server, but this interface's owner is %s", i.ID, e, was, alias.ID, is)
			}
		}
		if opts, _ := sd.Options().(*descriptorpb.ServiceOptions); !opts.GetDeprecated() {
			l.atDescriptor(l.head, sd)(RuleMovedServiceDeprecated, "%s moved to %s, so it is marked deprecated (option deprecated = true)", e, i.ID)
		}
		services = append(services, sd)
	}
	l.checkWire(i, services, r)
}

// checkComponents checks each component's (component) option.
func (l *linter) checkComponents() {
	ed := l.head.Components()
	if ed == nil {
		return
	}
	for k := 0; k < ed.Values().Len(); k++ {
		v := ed.Values().Get(k)
		if v.Number() == 0 {
			continue
		}
		r := l.atDescriptor(l.head, v)
		label := "component " + string(v.Name())
		if !componentRE.MatchString(string(v.Name())) {
			r(RuleComponent, "%s: a component's name is its DNS-1123 label in upper snake case", label)
		}
		spec, ok := l.head.Option(v, ComponentOption)
		if !ok {
			r(RuleComponent, "%s has no (component) option", label)
			continue
		}
		l.checkKeys(spec, label, "", r)
		switch gate, reason := enumName(spec, "gate"), stringKey(spec, "reason"); {
		case gate == "EXEMPT" && reason == "":
			r(RuleComponent, "%s is exempt, so its reason says why", label)
		case gate == "GATED" && reason != "":
			r(RuleComponent, "%s is gated, so it has no reason", label)
		}
	}
}

// compareMeta reports keys whose change class differs from the base's. The comparisons use the
// base's, so a PR can't relax a key and change it at once.
func (l *linter) compareMeta() {
	head := map[protoreflect.FullName]protoreflect.MessageDescriptor{}
	for _, md := range l.head.keyMessages() {
		head[md.FullName()] = md
	}
	for _, bmd := range l.base.keyMessages() {
		hmd := head[bmd.FullName()]
		if hmd == nil {
			continue
		}
		for k := 0; k < bmd.Fields().Len(); k++ {
			bfd := bmd.Fields().Get(k)
			hfd := hmd.Fields().ByName(bfd.Name())
			if hfd == nil {
				continue
			}
			was, is := l.changeOf(l.base, bfd), l.changeOf(l.head, hfd)
			if was != is && was != "" {
				l.atDescriptor(l.head, hfd)(RuleMeta, "the change class of key %s was %s and is now %s; merged entries are compared under %s, the base's", hfd.FullName(), was, orNone(is), was)
			}
		}
	}
}

func (l *linter) changeOf(s *Set, fd protoreflect.FieldDescriptor) string {
	meta, ok := s.Option(fd, MetaOption)
	if !ok {
		return ""
	}
	return enumName(meta, "change")
}

func orNone(s string) string {
	if s == "" {
		return "unset"
	}
	return s
}

// compareInterfaces compares each merged interface version with head's, key by key.
func (l *linter) compareInterfaces() {
	base := l.base.Interfaces()
	for _, id := range sortedKeys(base) {
		b := base[id]
		h := l.ifaces[id]
		if h != nil {
			l.compareKeys(b.Spec, h.Spec, id, "", l.atOption(l.head, h))
			continue
		}
		if files := l.head.Packages()[b.File.Package()]; len(files) > 0 {
			l.atDescriptor(l.head, files[0])(RuleDeleted, "%s lost its (interface) option; nothing merged is deleted", id)
			continue
		}
		l.atOption(l.base, b)(RuleDeleted, "%s was deleted; nothing merged is deleted", id)
	}
}

// compareKeys compares a merged key message with head's, under each key's change class at the base.
func (l *linter) compareKeys(b, h protoreflect.Message, label, prefix string, r reporter) {
	fields := b.Descriptor().Fields()
	for k := 0; k < fields.Len(); k++ {
		bfd := fields.Get(k)
		hfd := h.Descriptor().Fields().ByName(bfd.Name())
		if hfd == nil || hfd.Kind() != bfd.Kind() || hfd.Cardinality() != bfd.Cardinality() {
			// buf breaking reports a key that was deleted or retyped.
			continue
		}
		name := prefix + string(bfd.Name())
		switch change := l.changeOf(l.base, bfd); change {
		case changeFrozen:
			if was, is := render(b, bfd), render(h, hfd); was != is {
				r(RuleKeyChanged, "%s: key %s is frozen, and changed from %s to %s", label, name, was, is)
			}
		case changeAddOnly:
			l.compareLost(b, bfd, h, hfd, label, name, RuleKeyShrank, "only gains values", r)
		case changeNarrowing:
			l.compareLost(b, bfd, h, hfd, label, name, RuleKeyNarrowed, "loses a value only once nothing in any window uses it, which the release board shows", r)
		}
	}
}

// compareLost reports the values of an add-only or narrowing key that head lost. Message values with
// a name key are matched by name, and their own keys compared.
func (l *linter) compareLost(b protoreflect.Message, bfd protoreflect.FieldDescriptor, h protoreflect.Message, hfd protoreflect.FieldDescriptor, label, name, rule, why string, r reporter) {
	switch {
	case bfd.IsMap():
		return
	case bfd.IsList() && isKeyMessage(bfd.Message()) && bfd.Message().Fields().ByName("name") != nil:
		hl := h.Get(hfd).List()
		byName := map[string]protoreflect.Message{}
		for j := 0; j < hl.Len(); j++ {
			byName[stringKey(hl.Get(j).Message(), "name")] = hl.Get(j).Message()
		}
		bl := b.Get(bfd).List()
		for j := 0; j < bl.Len(); j++ {
			bm := bl.Get(j).Message()
			key := stringKey(bm, "name")
			if hm, ok := byName[key]; ok {
				l.compareKeys(bm, hm, label, fmt.Sprintf("%s[%s].", name, key), r)
			} else {
				r(rule, "%s: key %s %s, and lost %s", label, name, why, renderMessage(bm))
			}
		}
	case bfd.IsList():
		have := map[string]int{}
		hl := h.Get(hfd).List()
		for j := 0; j < hl.Len(); j++ {
			have[renderValue(hfd, hl.Get(j))]++
		}
		bl := b.Get(bfd).List()
		for j := 0; j < bl.Len(); j++ {
			v := renderValue(bfd, bl.Get(j))
			if have[v] == 0 {
				r(rule, "%s: key %s %s, and lost %s", label, name, why, v)
				continue
			}
			have[v]--
		}
	case !b.Has(bfd):
	case isKeyMessage(bfd.Message()) && h.Has(hfd):
		l.compareKeys(b.Get(bfd).Message(), h.Get(hfd).Message(), label, name+".", r)
	default:
		if was, is := render(b, bfd), render(h, hfd); was != is {
			r(rule, "%s: key %s %s, and changed from %s to %s", label, name, why, was, is)
		}
	}
}

// compareComponents reports components that were deleted or renumbered, and compares the options
// of the rest.
func (l *linter) compareComponents() {
	be, he := l.base.Components(), l.head.Components()
	if be == nil || he == nil {
		return
	}
	for k := 0; k < be.Values().Len(); k++ {
		bv := be.Values().Get(k)
		if bv.Number() == 0 {
			continue
		}
		hv := he.Values().ByName(bv.Name())
		switch {
		case hv == nil:
			l.atDescriptor(l.head, he)(RuleDeleted, "component %s was deleted; a component is never removed", bv.Name())
		case hv.Number() != bv.Number():
			l.atDescriptor(l.head, hv)(RuleComponent, "component %s was renumbered from %d to %d; a component keeps its number", bv.Name(), bv.Number(), hv.Number())
		default:
			bs, bok := l.base.Option(bv, ComponentOption)
			hs, hok := l.head.Option(hv, ComponentOption)
			if bok && hok {
				l.compareKeys(bs, hs, "component "+string(bv.Name()), "", l.atDescriptor(l.head, hv))
			}
		}
	}
	for k := 0; k < he.Values().Len(); k++ {
		hv := he.Values().Get(k)
		if bv := be.Values().ByNumber(hv.Number()); bv != nil && bv.Name() != hv.Name() && he.Values().ByName(bv.Name()) == nil {
			l.atDescriptor(l.head, hv)(RuleComponent, "number %d was component %s, and is now %s; a number is never reused", hv.Number(), bv.Name(), hv.Name())
		}
	}
}

// compareMovedServices reports RPCs added to a legacy service that has moved: they go to its
// interface.
func (l *linter) compareMovedServices() {
	for _, e := range sortedKeys(l.movedTo) {
		hs := findService(l.head, protoreflect.FullName(e))
		bs := findService(l.base, protoreflect.FullName(e))
		if hs == nil || bs == nil {
			continue
		}
		for k := 0; k < hs.Methods().Len(); k++ {
			m := hs.Methods().Get(k)
			if bs.Methods().ByName(m.Name()) == nil {
				l.atDescriptor(l.head, m)(RuleMovedServiceGrows, "%s moved to %s, so %s, a new RPC, belongs there", e, l.movedTo[e], m.Name())
			}
		}
	}
}

// render writes a key's value for messages and comparisons.
func render(m protoreflect.Message, fd protoreflect.FieldDescriptor) string {
	switch {
	case fd.IsMap():
		var parts []string
		m.Get(fd).Map().Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
			parts = append(parts, k.String()+": "+renderValue(fd.MapValue(), v))
			return true
		})
		sort.Strings(parts)
		return "{" + strings.Join(parts, ", ") + "}"
	case fd.IsList():
		list := m.Get(fd).List()
		parts := make([]string, list.Len())
		for k := range parts {
			parts[k] = renderValue(fd, list.Get(k))
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case !m.Has(fd):
		return "(unset)"
	}
	return renderValue(fd, m.Get(fd))
}

func renderValue(fd protoreflect.FieldDescriptor, v protoreflect.Value) string {
	switch {
	case fd.Enum() != nil:
		return valueName(fd.Enum(), v.Enum())
	case fd.Kind() == protoreflect.StringKind:
		return strconv.Quote(v.String())
	case fd.Message() != nil:
		return renderMessage(v.Message())
	}
	return fmt.Sprint(v.Interface())
}

func renderMessage(m protoreflect.Message) string {
	var parts []string
	fields := m.Descriptor().Fields()
	for k := 0; k < fields.Len(); k++ {
		if fd := fields.Get(k); m.Has(fd) {
			parts = append(parts, string(fd.Name())+": "+render(m, fd))
		}
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

func sortedKeys[K ~string, V any](m map[K]V) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(a, b int) bool { return keys[a] < keys[b] })
	return keys
}
