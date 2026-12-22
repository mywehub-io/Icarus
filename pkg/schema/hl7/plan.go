package hl7

import (
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/wehubfusion/Icarus/pkg/schema/hl7/datatypes"
)

// A schema is compiled once and then checked against every message of a feed, so what matching and
// validating need to know about a definition (its repeats, which segments can start a group, the
// number in a field's position) is worked out here, once, and not per message.

// segmentPlan is a segment definition made ready for matching and validating.
type segmentPlan struct {
	def      *HL7SegmentDef
	required bool
	maxRep   int

	// For a group: its definitions, and the segments that can start one of its repeats.
	nested   []segmentPlan
	canStart map[string]bool

	// For a segment: how many of a run of it to leave for later definitions, and its fields.
	reserve     int
	fields      []fieldPlan
	maxFieldNum int
}

// planSegments prepares schemaSegs, which stand at depth. Definitions deeper than maxMatchDepth are
// left out: matchSegments refuses to go there.
func planSegments(schemaSegs []HL7SegmentDef, depth int) []segmentPlan {
	if depth > maxMatchDepth {
		return nil
	}
	plans := make([]segmentPlan, len(schemaSegs))
	for i := range schemaSegs {
		def := &schemaSegs[i]
		p := &plans[i]
		p.def, p.required = def, isRequired(def.Usage)
		_, p.maxRep = segmentRep(def.Usage, def.Rpt)
		if def.IsGroup {
			nested := derefSegmentDefs(def.Segments)
			p.canStart = computeGroupStart(nested)
			p.nested = planSegments(nested, depth+1)
			continue
		}
		p.reserve = computeReserve(schemaSegs[i+1:], def.Name)
		p.fields, p.maxFieldNum = planFields(def.Fields)
	}
	return plans
}

// fieldPlan is a field definition made ready for validating.
type fieldPlan struct {
	def      *HL7FieldDef
	num      int
	required bool
	notUsed  bool // X or W
	maxRep   int  // 0 for no limit
	dataType string
}

// planFields prepares the fields whose position gives a number; max is the highest number.
func planFields(defs []HL7FieldDef) (plans []fieldPlan, max int) {
	plans = make([]fieldPlan, 0, len(defs))
	for i := range defs {
		def := &defs[i]
		num := parseFieldNumberFromPosition(def.Position)
		if num <= 0 {
			continue
		}
		if num > max {
			max = num
		}
		usage := strings.ToUpper(strings.TrimSpace(def.Usage))
		p := fieldPlan{
			def:      def,
			num:      num,
			required: usage == UsageRequired,
			notUsed:  usage == UsageNotUsed || usage == UsageWithdrawn,
			dataType: normalizeType(def.DataType),
		}
		if strings.TrimSpace(def.Rpt) != "" {
			p.maxRep = parseRptMax(def.Rpt)
		}
		// TODO(terminology): def.TableID carries the HL7 table identifier (e.g. "0076", "0085").
		// Value-set validation against these tables requires an external terminology service.
		// When that service is available, add a check to validateField:
		//   if def.TableID != nil && !terminology.IsInTable(*def.TableID, fieldRawValue) { … }
		if strings.ToUpper(def.DataType) == "VARIES" {
			// KNOWN LIMITATION: VARIES fields (e.g. OBX-5) carry a runtime type declared
			// in a sibling field (e.g. OBX-2). Resolving that at validation time requires
			// passing the live message into schema validation, which is not yet done.
			// Until then, VARIES is treated as ST (free-text string) so at least length
			// checks still apply. Use CEL validateAs('OBX-5', msg('OBX-2')) for
			// proper per-message type enforcement.
			p.dataType = "ST"
		}
		plans = append(plans, p)
	}
	return plans, max
}

// normalizeType is a datatype code as the registry and the primitive checks know it.
func normalizeType(typeID string) string {
	tid := strings.ToUpper(strings.TrimSpace(typeID))
	if tid == "" {
		return "ST"
	}
	return tid
}

// compositeType is a composite datatype of one HL7 version made ready for validating.
type compositeType struct {
	count      int // its components
	components []componentPlan
}

type componentPlan struct {
	num      int
	dataType string
	// composite is whether the component has a composite datatype; leaves are then the scalars its
	// subcomponents hold.
	composite bool
	leaves    []leafDef
}

func planComposite(def *datatypes.DataTypeDef, reg *datatypes.Registry, version string) *compositeType {
	c := &compositeType{count: len(def.Components)}
	for _, cdef := range def.Components {
		p := componentPlan{
			num:      parseComponentNumberFromPosition(cdef.Position),
			dataType: strings.ToUpper(strings.TrimSpace(cdef.DataType)),
		}
		if p.num <= 0 {
			continue
		}
		if child, ok := reg.Lookup(version, p.dataType); ok && child != nil && child.IsComposite {
			p.composite = true
			p.leaves = flattenLeaves(p.dataType, reg, version, map[string]bool{})
		}
		c.components = append(c.components, p)
	}
	return c
}

// typeTable gives the datatypes of one HL7 version.
type typeTable struct {
	reg     *datatypes.Registry
	version string
	// known holds the types looked up so far, nil for a primitive. Only types the registry has are
	// kept, so it is bounded. The map is never changed, only replaced by one with the new type in it.
	known atomic.Pointer[map[string]*compositeType]
	mu    sync.Mutex // held to replace known
}

// composite is the composite type tid, or nil when tid is a primitive or unknown.
func (t *typeTable) composite(tid string) *compositeType {
	if known := t.known.Load(); known != nil {
		if c, ok := (*known)[tid]; ok {
			return c
		}
	}
	def, ok := t.reg.Lookup(t.version, tid)
	if !ok || def == nil {
		return nil
	}
	var c *compositeType
	if def.IsComposite {
		c = planComposite(def, t.reg, t.version)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	next := map[string]*compositeType{tid: c}
	if known := t.known.Load(); known != nil {
		for k, v := range *known {
			next[k] = v
		}
	}
	t.known.Store(&next)
	return c
}

// sharedVersions are the versions whose tables are kept: the published ones. A message can name any
// version, and what a message holds must not be kept.
var sharedVersions = [...]string{"2.1", "2.2", "2.3", "2.3.1", "2.4", "2.5", "2.5.1", "2.6", "2.7", "2.7.1", "2.8", "2.8.1", "2.8.2", "2.9"}

var sharedTables = sync.OnceValue(func() []typeTable {
	reg, err := datatypes.GetRegistry()
	if err != nil {
		return nil
	}
	tables := make([]typeTable, len(sharedVersions))
	for i, v := range sharedVersions {
		tables[i].reg, tables[i].version = reg, v
	}
	return tables
})

// typesOf is the table for a message of the given version.
func typesOf(reg *datatypes.Registry, version string) *typeTable {
	if reg != nil {
		normal := datatypes.NormalizeVersion(version)
		tables := sharedTables()
		for i := range tables {
			if tables[i].version == normal && tables[i].reg == reg {
				return &tables[i]
			}
		}
	}
	return &typeTable{reg: reg, version: version}
}

// position is where a value is in a message. Its path is only written out for an error.
type position struct {
	segment  string
	instance int // which of the segments with this name, 0 when there is only one
	field    int
	rep      int // 0 when the field does not repeat
	comp     int // 0 for the whole field
	sub      int // 0 for the whole component
}

// String is the path issues carry: "PID-3", "DG1[2]-6(1).4.2".
func (p position) String() string {
	var few [64]byte
	b := append(few[:0], p.segment...)
	if p.instance > 0 {
		b = append(strconv.AppendInt(append(b, '['), int64(p.instance), 10), ']')
	}
	b = strconv.AppendInt(append(b, '-'), int64(p.field), 10)
	if p.rep > 0 {
		b = append(strconv.AppendInt(append(b, '('), int64(p.rep), 10), ')')
	}
	if p.comp > 0 {
		b = strconv.AppendInt(append(b, '.'), int64(p.comp), 10)
	}
	if p.sub > 0 {
		b = strconv.AppendInt(append(b, '.'), int64(p.sub), 10)
	}
	return string(b)
}
