// Package registry reads the WeHub interface registry from a protobuf descriptor set, and checks it.
//
// The registry is custom options on the .proto files in the protos repository
// (interfaces/wehub/registry/v1). Each interface version is its own package, wehub.<id>, which sets
// the (wehub.registry.v1.interface) option once, and each component is a value of the
// wehub.registry.v1.Component enum with the (component) option. Every key in those options is a
// field that carries the (meta) option, which says how the key may change once its entry has
// merged.
//
// The package reads all of it from the descriptors at hand, with no generated types, so a new key,
// component or vocabulary value needs no release of this package.
package registry

import (
	"fmt"
	"os"
	"sort"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	// The well-known types, linked so that a set built with --exclude-imports, which leaves them
	// out, still resolves its imports of them.
	_ "google.golang.org/protobuf/types/known/anypb"
	_ "google.golang.org/protobuf/types/known/apipb"
	_ "google.golang.org/protobuf/types/known/durationpb"
	_ "google.golang.org/protobuf/types/known/emptypb"
	_ "google.golang.org/protobuf/types/known/fieldmaskpb"
	_ "google.golang.org/protobuf/types/known/sourcecontextpb"
	_ "google.golang.org/protobuf/types/known/structpb"
	_ "google.golang.org/protobuf/types/known/timestamppb"
	_ "google.golang.org/protobuf/types/known/typepb"
	_ "google.golang.org/protobuf/types/known/wrapperspb"
)

// The registry's own names.
const (
	RegistryPackage protoreflect.FullName = "wehub.registry.v1"
	InterfaceOption protoreflect.FullName = RegistryPackage + ".interface"
	ComponentOption protoreflect.FullName = RegistryPackage + ".component"
	MetaOption      protoreflect.FullName = RegistryPackage + ".meta"
	ComponentEnum   protoreflect.FullName = RegistryPackage + ".Component.Value"
	httpOption      protoreflect.FullName = "google.api.http"

	interfacePrefix = "wehub."
	// The reserved groups: the registry's own packages, and the aliases of legacy packages.
	registryGroup = "registry"
	legacyGroup   = "legacy"
)

// Set is one descriptor set, as `buf build --as-file-descriptor-set` writes it.
type Set struct {
	Files  *protoregistry.Files
	protos map[string]*descriptorpb.FileDescriptorProto
	types  *protoregistry.Types
}

// Load reads a binary FileDescriptorSet.
func Load(path string) (*Set, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var fds descriptorpb.FileDescriptorSet
	// An empty resolver keeps every extension in the options as unknown fields, whatever this
	// binary links, so that each one decodes with the types the set itself defines.
	if err := (proto.UnmarshalOptions{Resolver: new(protoregistry.Types)}).Unmarshal(b, &fds); err != nil {
		return nil, fmt.Errorf("%s: not a FileDescriptorSet: %w", path, err)
	}
	s, err := New(&fds)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}

// New builds a Set from a FileDescriptorSet whose options hold their extensions as unknown fields.
// An import the set doesn't hold, such as google/protobuf/descriptor.proto when the set was built
// with --exclude-imports, comes from the files this binary links.
func New(fds *descriptorpb.FileDescriptorSet) (*Set, error) {
	s := &Set{
		Files:  new(protoregistry.Files),
		protos: map[string]*descriptorpb.FileDescriptorProto{},
		types:  new(protoregistry.Types),
	}
	for _, f := range fds.GetFile() {
		s.protos[f.GetName()] = f
	}
	visiting := map[string]bool{}
	var add func(path string) error
	add = func(path string) error {
		if _, err := s.Files.FindFileByPath(path); err == nil {
			return nil
		}
		if visiting[path] {
			return fmt.Errorf("%s: import cycle", path)
		}
		visiting[path] = true
		if fdp, ok := s.protos[path]; ok {
			for _, dep := range fdp.GetDependency() {
				if err := add(dep); err != nil {
					return err
				}
			}
			fd, err := protodesc.NewFile(fdp, s.Files)
			if err != nil {
				return err
			}
			return s.Files.RegisterFile(fd)
		}
		fd, err := protoregistry.GlobalFiles.FindFileByPath(path)
		if err != nil {
			return fmt.Errorf("%s: imported, but neither in the set nor linked", path)
		}
		for i := 0; i < fd.Imports().Len(); i++ {
			if err := add(fd.Imports().Get(i).Path()); err != nil {
				return err
			}
		}
		return s.Files.RegisterFile(fd)
	}
	for _, f := range fds.GetFile() {
		if err := add(f.GetName()); err != nil {
			return nil, fmt.Errorf("descriptor set: %w", err)
		}
	}
	var regErr error
	s.Files.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		regErr = registerExtensions(s.types, fd.Extensions())
		for i := 0; regErr == nil && i < fd.Messages().Len(); i++ {
			regErr = registerNested(s.types, fd.Messages().Get(i))
		}
		return regErr == nil
	})
	if regErr != nil {
		return nil, fmt.Errorf("descriptor set: %w", regErr)
	}
	return s, nil
}

func registerExtensions(types *protoregistry.Types, exts protoreflect.ExtensionDescriptors) error {
	for i := 0; i < exts.Len(); i++ {
		if err := types.RegisterExtension(dynamicpb.NewExtensionType(exts.Get(i))); err != nil {
			return err
		}
	}
	return nil
}

func registerNested(types *protoregistry.Types, md protoreflect.MessageDescriptor) error {
	if err := registerExtensions(types, md.Extensions()); err != nil {
		return err
	}
	for i := 0; i < md.Messages().Len(); i++ {
		if err := registerNested(types, md.Messages().Get(i)); err != nil {
			return err
		}
	}
	return nil
}

// Option returns the value of the named extension in d's options, decoded with the set's types.
func (s *Set) Option(d protoreflect.Descriptor, name protoreflect.FullName) (protoreflect.Message, bool) {
	xt, err := s.types.FindExtensionByName(name)
	if err != nil {
		return nil, false
	}
	opts := d.Options()
	if opts == nil || !opts.ProtoReflect().IsValid() {
		return nil, false
	}
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(opts)
	if err != nil {
		return nil, false
	}
	m := opts.ProtoReflect().Type().New()
	if err := (proto.UnmarshalOptions{Resolver: s.types}).Unmarshal(b, m.Interface()); err != nil {
		return nil, false
	}
	if !m.Has(xt.TypeDescriptor()) {
		return nil, false
	}
	return m.Get(xt.TypeDescriptor()).Message(), true
}

// hasRegistry reports whether the set defines the registry's options.
func (s *Set) hasRegistry() bool {
	_, err := s.types.FindExtensionByName(InterfaceOption)
	return err == nil
}

// Interface is one interface version: a package under wehub. that sets the (interface) option.
type Interface struct {
	// ID is the package without its "wehub." prefix, such as run.node_events.v1.
	ID string
	// File is the file that sets the option.
	File protoreflect.FileDescriptor
	// Spec is the option's value, a wehub.registry.v1.InterfaceSpec.
	Spec protoreflect.Message
}

// Group is the ID's first segment.
func (i *Interface) Group() string { return strings.SplitN(i.ID, ".", 2)[0] }

// Enum returns an enum key's value name, or "" when it is unset.
func (i *Interface) Enum(key protoreflect.Name) string { return enumName(i.Spec, key) }

// Enums returns a repeated enum key's value names.
func (i *Interface) Enums(key protoreflect.Name) []string { return enumNames(i.Spec, key) }

// String returns a string key's value.
func (i *Interface) String(key protoreflect.Name) string {
	fd := i.Spec.Descriptor().Fields().ByName(key)
	if fd == nil || fd.IsList() || !i.Spec.Has(fd) {
		return ""
	}
	return i.Spec.Get(fd).String()
}

// Strings returns a repeated string key's values.
func (i *Interface) Strings(key protoreflect.Name) []string {
	fd := i.Spec.Descriptor().Fields().ByName(key)
	if fd == nil || !fd.IsList() || fd.Kind() != protoreflect.StringKind {
		return nil
	}
	l := i.Spec.Get(fd).List()
	out := make([]string, 0, l.Len())
	for j := 0; j < l.Len(); j++ {
		out = append(out, l.Get(j).String())
	}
	return out
}

func enumName(m protoreflect.Message, key protoreflect.Name) string {
	fd := m.Descriptor().Fields().ByName(key)
	if fd == nil || fd.Enum() == nil || fd.IsList() || !m.Has(fd) {
		return ""
	}
	return valueName(fd.Enum(), m.Get(fd).Enum())
}

func enumNames(m protoreflect.Message, key protoreflect.Name) []string {
	fd := m.Descriptor().Fields().ByName(key)
	if fd == nil || fd.Enum() == nil || !fd.IsList() {
		return nil
	}
	l := m.Get(fd).List()
	out := make([]string, 0, l.Len())
	for j := 0; j < l.Len(); j++ {
		out = append(out, valueName(fd.Enum(), l.Get(j).Enum()))
	}
	return out
}

// valueName is an enum value's name, or its number when the enum doesn't define it.
func valueName(ed protoreflect.EnumDescriptor, n protoreflect.EnumNumber) string {
	if v := ed.Values().ByNumber(n); v != nil {
		return string(v.Name())
	}
	return fmt.Sprint(int32(n))
}

// Packages returns every interface package in the set, registered or not, with its files sorted by
// path. The registry's own packages aren't interfaces.
func (s *Set) Packages() map[protoreflect.FullName][]protoreflect.FileDescriptor {
	out := map[protoreflect.FullName][]protoreflect.FileDescriptor{}
	for _, fd := range s.sourceFiles() {
		p := string(fd.Package())
		if strings.HasPrefix(p, interfacePrefix) && !strings.HasPrefix(p, interfacePrefix+registryGroup+".") {
			out[fd.Package()] = append(out[fd.Package()], fd)
		}
	}
	return out
}

// Interfaces returns each registered interface version by ID. When a package sets the option in
// more than one file, its first file counts.
func (s *Set) Interfaces() map[string]*Interface {
	out := map[string]*Interface{}
	for p, files := range s.Packages() {
		for _, fd := range files {
			if spec, ok := s.Option(fd, InterfaceOption); ok {
				id := strings.TrimPrefix(string(p), interfacePrefix)
				if out[id] == nil {
					out[id] = &Interface{ID: id, File: fd, Spec: spec}
				}
			}
		}
	}
	return out
}

// LegacyPackages returns the packages outside wehub. that define anything, with their files: the
// legacy packages in protos services/. Third-party packages (google., grpc., buf. and validate)
// aren't legacy.
func (s *Set) LegacyPackages() map[protoreflect.FullName][]protoreflect.FileDescriptor {
	out := map[protoreflect.FullName][]protoreflect.FileDescriptor{}
	for _, fd := range s.sourceFiles() {
		p := string(fd.Package())
		if p == "" || strings.HasPrefix(p, interfacePrefix) || thirdParty(p) {
			continue
		}
		if fd.Services().Len() > 0 || fd.Messages().Len() > 0 || fd.Enums().Len() > 0 {
			out[fd.Package()] = append(out[fd.Package()], fd)
		}
	}
	return out
}

func thirdParty(pkg string) bool {
	for _, prefix := range []string{"google.", "grpc.", "buf.", "validate."} {
		if strings.HasPrefix(pkg+".", prefix) {
			return true
		}
	}
	return false
}

// sourceFiles returns the set's own files, sorted by path: not the files only linked for imports.
func (s *Set) sourceFiles() []protoreflect.FileDescriptor {
	paths := make([]string, 0, len(s.protos))
	for p := range s.protos {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	out := make([]protoreflect.FileDescriptor, 0, len(paths))
	for _, p := range paths {
		if fd, err := s.Files.FindFileByPath(p); err == nil {
			out = append(out, fd)
		}
	}
	return out
}

// Components returns the Component enum, or nil when the set has no registry.
func (s *Set) Components() protoreflect.EnumDescriptor {
	d, err := s.Files.FindDescriptorByName(ComponentEnum)
	if err != nil {
		return nil
	}
	ed, _ := d.(protoreflect.EnumDescriptor)
	return ed
}

// span is a source range, 1-based.
type span struct{ line, column, endLine, endColumn int }

// position returns the source range of the first of paths that file's source info holds, or line 1
// when it holds none.
func (s *Set) position(file string, paths ...[]int32) span {
	fdp := s.protos[file]
	for _, path := range paths {
		for _, loc := range fdp.GetSourceCodeInfo().GetLocation() {
			sp := loc.GetSpan()
			if !equalPath(loc.GetPath(), path) || len(sp) < 3 {
				continue
			}
			if len(sp) == 3 {
				return span{int(sp[0]) + 1, int(sp[1]) + 1, int(sp[0]) + 1, int(sp[2]) + 1}
			}
			return span{int(sp[0]) + 1, int(sp[1]) + 1, int(sp[2]) + 1, int(sp[3]) + 1}
		}
	}
	return span{1, 1, 1, 1}
}

func equalPath(a, b []int32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Source paths of descriptor elements: descriptor.proto's field numbers.
const (
	filePackage      = 2
	fileMessageType  = 4
	fileEnumType     = 5
	fileService      = 6
	fileExtension    = 7
	fileOptions      = 8
	messageField     = 2
	messageNested    = 3
	messageEnumType  = 4
	messageExtension = 6
	enumValue        = 2
	serviceMethod    = 2
)

// optionPaths are the source paths of a file's (interface) option statement, then of its package
// statement.
func (s *Set) optionPaths() [][]int32 {
	var paths [][]int32
	if xt, err := s.types.FindExtensionByName(InterfaceOption); err == nil {
		paths = append(paths, []int32{fileOptions, int32(xt.TypeDescriptor().Number())})
	}
	return append(paths, []int32{filePackage})
}

// descriptorPath is the source path of a message, field, enum, enum value, service or method, and
// for a file, of its package statement.
func descriptorPath(d protoreflect.Descriptor) []int32 {
	switch d := d.(type) {
	case protoreflect.FileDescriptor:
		return []int32{filePackage}
	case protoreflect.MessageDescriptor:
		if p, ok := d.Parent().(protoreflect.MessageDescriptor); ok {
			return append(descriptorPath(p), messageNested, int32(d.Index()))
		}
		return []int32{fileMessageType, int32(d.Index())}
	case protoreflect.FieldDescriptor:
		p, ok := d.Parent().(protoreflect.MessageDescriptor)
		switch {
		case d.IsExtension() && ok:
			return append(descriptorPath(p), messageExtension, int32(d.Index()))
		case d.IsExtension():
			return []int32{fileExtension, int32(d.Index())}
		case ok:
			return append(descriptorPath(p), messageField, int32(d.Index()))
		}
	case protoreflect.EnumDescriptor:
		if p, ok := d.Parent().(protoreflect.MessageDescriptor); ok {
			return append(descriptorPath(p), messageEnumType, int32(d.Index()))
		}
		return []int32{fileEnumType, int32(d.Index())}
	case protoreflect.EnumValueDescriptor:
		return append(descriptorPath(d.Parent()), enumValue, int32(d.Index()))
	case protoreflect.ServiceDescriptor:
		return []int32{fileService, int32(d.Index())}
	case protoreflect.MethodDescriptor:
		return append(descriptorPath(d.Parent()), serviceMethod, int32(d.Index()))
	}
	return nil
}
