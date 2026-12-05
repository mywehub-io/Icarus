package segment

// CapabilityVersion is the version of the Capability value.
const CapabilityVersion = 1

// Capability is the value an Elysium pod writes to the RUNNER_CAPABILITIES bucket at
// "<runnerToken>.<podId>" (§5.2, §5.3), so Zeus can tell whether a runner can run plan v3.
type Capability struct {
	Version           int      `json:"version"` // CapabilityVersion
	RunnerID          string   `json:"runnerId"`
	PodID             string   `json:"podId"`
	EngineVersion     string   `json:"engineVersion"` // the Elysium image tag, ELYSIUM_IMAGE_TAG
	IcarusVersion     string   `json:"icarusVersion"` // from runtime/debug.ReadBuildInfo
	PlanFormats       []int    `json:"planFormats"`   // [2], or [2, 3] once the segment engine covers every inline type
	ArchiveFormats    []int    `json:"archiveFormats"`
	CheckpointFormats []int    `json:"checkpointFormats"`
	InlinePluginTypes []string `json:"inlinePluginTypes"`
	ClassStreams      bool     `json:"classStreams"`     // its consumers on the three class streams are up
	V2OnClassStreams  bool     `json:"v2OnClassStreams"` // phase 8
	// NativeEngine is true when the pod runs segments on the native segment engine (phase 7b,
	// decision 47). Absent on an older image, which Zeus then never sends a native segment. The
	// version stays 1.
	NativeEngine bool `json:"nativeEngine,omitempty"`
	// InlineMemberTypes are the plugin types the pod's native engine runs as a non-entry member of a
	// segment (phase 9 step 2): the embedded node types and the pipeline plugins it runs inline.
	// InlinePluginTypes cannot say this: since phase 7c step 9 it also lists every type the pod runs
	// as a segment's entry node. Absent on an older image, whose inline members are the embedded node
	// types only (see RunsInline). The version stays 1.
	InlineMemberTypes []string `json:"inlineMemberTypes,omitempty"`
	// ConnectorStepInline is true when the pod's native engine completes a connector step whose end
	// node is an inline member of a segment (planner.connectorSteps "inline", R12, segments-and-arrays
	// phase 9 step 4). Absent on an older image, which Zeus then never sends such a plan. The end
	// node's type in InlinePluginTypes does not say this: every native pod lists it there as an entry
	// type. The version stays 1.
	ConnectorStepInline bool `json:"connectorStepInline,omitempty"`
	// TriggerEntry is true when the pod's native engine runs a segment entered at a trigger whose
	// other members are plan v2 units folded in after it (planner.triggerJoins true, R13,
	// segments-and-arrays phase 9 step 5). Absent on an older image, which Zeus then never sends a
	// plan with such a segment. A trigger's plugin type in InlinePluginTypes does not say this: a pod
	// lists every type its native engine runs there, entry types included. The version stays 1.
	TriggerEntry bool  `json:"triggerEntry,omitempty"`
	WrittenAtMs  int64 `json:"writtenAtMs"`
}

// HasPlanFormat reports whether the pod runs this plan format.
func (c *Capability) HasPlanFormat(f int) bool { return containsInt(c.PlanFormats, f) }

// HasArchiveFormat reports whether the pod reads and writes this archive format.
func (c *Capability) HasArchiveFormat(f int) bool { return containsInt(c.ArchiveFormats, f) }

// HasCheckpointFormat reports whether the pod writes and reads this checkpoint pointer format.
func (c *Capability) HasCheckpointFormat(f int) bool { return containsInt(c.CheckpointFormats, f) }

// CoversPluginTypes reports whether every given plugin type is in InlinePluginTypes, and returns the
// first that is not.
func (c *Capability) CoversPluginTypes(types []string) (string, bool) {
	have := make(map[string]bool, len(c.InlinePluginTypes))
	for _, t := range c.InlinePluginTypes {
		have[t] = true
	}
	for _, t := range types {
		if !have[t] {
			return t, false
		}
	}
	return "", true
}

// RunsInline reports whether the pod runs a plugin type as a non-entry member of a segment: the
// type is in InlinePluginTypes, and in InlineMemberTypes when the entry carries that list. An entry
// without it was written by an image before phase 9 step 2, whose native engine runs only the embedded
// node types inline: legacy says which those are.
func (c *Capability) RunsInline(pluginType string, legacy func(pluginType string) bool) bool {
	if _, ok := c.CoversPluginTypes([]string{pluginType}); !ok {
		return false
	}
	if c.InlineMemberTypes == nil {
		return legacy != nil && legacy(pluginType)
	}
	for _, t := range c.InlineMemberTypes {
		if t == pluginType {
			return true
		}
	}
	return false
}

func containsInt(xs []int, x int) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}
