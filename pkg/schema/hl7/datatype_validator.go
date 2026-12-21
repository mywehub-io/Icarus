package hl7

import (
	"strings"

	"github.com/wehubfusion/Icarus/pkg/schema/hl7/datatypes"
	"github.com/wehubfusion/Icarus/pkg/schema/hl7/primitive"
)

type leafDef struct {
	DataType string
	Length   int
}

// validateDataType checks a repetition at the position at against a datatype (normalizeType).
func (v *fieldValidator) validateDataType(tid string, rep *Repetition, at position) {
	def := v.types.composite(tid)
	if def == nil {
		// Primitive or unknown type: validate the whole repetition as a scalar.
		v.validatePrimitive(tid, repetitionStringWithDelimiters(*rep, v.msg), at)
		return
	}

	// Composite at field level: each component is separated by the component delimiter (^).
	for compNum := def.count + 1; compNum <= len(rep.Components); compNum++ {
		if strings.TrimLeft(componentStringWithDelimiters(rep.Components[compNum-1], v.msg), "&") == "" {
			continue
		}
		at := at
		at.comp = compNum
		v.fail(at, "field has more components than datatype definition allows", "HL7_EXTRA_COMPONENT")
	}

	for i := range def.components {
		p := &def.components[i]
		c, ok := rep.ComponentAt(p.num)
		if !ok {
			continue
		}
		at.comp = p.num
		if p.composite {
			v.validateLeaves(p.leaves, c, at)
			continue
		}

		// Primitive component: report extra subcomponents, then validate only
		// the first subcomponent value as the scalar. Using the full joined string
		// (e.g. "3.5&2.1") would cause false positives on NM/DT/etc checks.
		v.extraSubcomponents(c, 1, at)
		if len(c.Subcomponents) > 0 {
			v.validatePrimitive(p.dataType, c.Subcomponents[0].Value, at)
		}
	}
}

// validatePrimitive checks a scalar. The truncation marker (v2.7+ '#') is stripped before format
// validation so that a sender-intentional truncation does not produce a false HL7_DATATYPE error.
func (v *fieldValidator) validatePrimitive(tid, value string, at position) {
	if err := primitive.ValidatePrimitive(tid, truncateAtMarker(value, v.msg), "", 0); err != nil {
		err.Path = at.String()
		v.errs = append(v.errs, *err)
	}
}

// extraSubcomponents reports each non-empty subcomponent after the first allowed ones.
func (v *fieldValidator) extraSubcomponents(c Component, allowed int, at position) {
	for subNum := allowed + 1; subNum <= len(c.Subcomponents); subNum++ {
		if strings.TrimSpace(c.Subcomponents[subNum-1].Value) == "" {
			continue
		}
		at.sub = subNum
		v.fail(at, "component has more subcomponents than datatype definition allows", "HL7_EXTRA_SUBCOMPONENT")
	}
}

func flattenLeaves(typeID string, reg *datatypes.Registry, version string, visiting map[string]bool) []leafDef {
	tid := strings.ToUpper(strings.TrimSpace(typeID))
	if tid == "" {
		tid = "ST"
	}
	if visiting[tid] {
		return nil
	}
	def, ok := reg.Lookup(version, tid)
	if !ok || def == nil || !def.IsComposite {
		return []leafDef{{DataType: tid, Length: 0}}
	}

	visiting[tid] = true
	defer func() { visiting[tid] = false }()

	var leaves []leafDef
	for _, c := range def.Components {
		ct := strings.ToUpper(strings.TrimSpace(c.DataType))
		if ct == "" {
			ct = "ST"
		}
		child, childOk := reg.Lookup(version, ct)
		if childOk && child != nil && child.IsComposite {
			leaves = append(leaves, flattenLeaves(ct, reg, version, visiting)...)
			continue
		}
		leaves = append(leaves, leafDef{DataType: ct, Length: c.Length})
	}
	return leaves
}

// validateLeaves checks a component's subcomponents against the scalars its composite datatype is made of.
func (v *fieldValidator) validateLeaves(leaves []leafDef, c Component, at position) {
	if len(leaves) == 0 {
		return
	}
	v.extraSubcomponents(c, len(leaves), at)
	for i := range min(len(leaves), len(c.Subcomponents)) {
		at.sub = i + 1
		v.validatePrimitive(leaves[i].DataType, c.Subcomponents[i].Value, at)
	}
}

func repetitionStringWithDelimiters(r Repetition, msg *Message) string {
	if len(r.Components) == 0 {
		return ""
	}
	if len(r.Components) == 1 {
		return componentStringWithDelimiters(r.Components[0], msg)
	}
	d := DefaultDelimiters()
	if msg != nil {
		d = msg.Delimiters
	}
	parts := make([]string, 0, len(r.Components))
	for _, c := range r.Components {
		parts = append(parts, componentStringWithDelimiters(c, msg))
	}
	return strings.Join(parts, string(d.Component))
}

func componentStringWithDelimiters(c Component, msg *Message) string {
	if len(c.Subcomponents) == 0 {
		return ""
	}
	if len(c.Subcomponents) == 1 {
		return c.Subcomponents[0].Value
	}
	d := DefaultDelimiters()
	if msg != nil {
		d = msg.Delimiters
	}
	parts := make([]string, 0, len(c.Subcomponents))
	for _, sc := range c.Subcomponents {
		parts = append(parts, sc.Value)
	}
	return strings.Join(parts, string(d.Subcomponent))
}

// ValidatePrimitiveType reports whether value conforms to the primitive HL7 datatype.
// Empty values and VARIES are treated as valid. Composite types skip leaf primitive checks.
func ValidatePrimitiveType(typeID string, value string, reg *datatypes.Registry, version string) bool {
	return primitive.ValidatePrimitiveType(typeID, value, reg, version)
}
