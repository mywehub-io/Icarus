package segment

// CapabilityVersion is the version of the Capability value.
const CapabilityVersion = 1

// Capability is the value an Elysium pod writes to the RUNNER_CAPABILITIES bucket at
// "<runnerToken>.<podId>" (Olympus/docs/services/elysium/data-model.md "RUNNER_CAPABILITIES KV bucket"), so Zeus can tell whether a runner can run plan v3.
type Capability struct {
	Version           int      `json:"version"` // CapabilityVersion
	RunnerID          string   `json:"runnerId"`
	PodID             string   `json:"podId"`
	EngineVersion     string   `json:"engineVersion"` // the Elysium image tag, ELYSIUM_IMAGE_TAG
	IcarusVersion     string   `json:"icarusVersion"` // from runtime/debug.ReadBuildInfo
	PlanFormats       []int    `json:"planFormats"`   // the plan formats the pod runs: plan.FormatSegments
	ArchiveFormats    []int    `json:"archiveFormats"`
	CheckpointFormats []int    `json:"checkpointFormats"`
	InlinePluginTypes []string `json:"inlinePluginTypes"`
	ClassStreams      bool     `json:"classStreams"` // its consumers on the three class streams are up
	// NativeEngine is true when the pod runs segments on the native segment engine. An entry
	// without it is incapable. The version stays 1.
	NativeEngine bool `json:"nativeEngine,omitempty"`
	// InlineMemberTypes are the plugin types the pod's native engine runs as a non-entry member of a
	// segment. InlinePluginTypes cannot say this: it also lists every type the pod runs as a
	// segment's entry node. An entry without the list runs no type inline (RunsInline). The version
	// stays 1.
	InlineMemberTypes []string `json:"inlineMemberTypes,omitempty"`
	// ConnectorStepInline is true when the pod's native engine completes a connector step whose end
	// node is an inline member of a segment (rules planner.connectorSteps "inline"). The end node's
	// type in InlinePluginTypes does not say this: every native pod lists it there as an entry type.
	// The version stays 1.
	ConnectorStepInline bool `json:"connectorStepInline,omitempty"`
	// TriggerEntry is true when the pod's native engine runs a segment entered at a trigger whose
	// other members join it by the rules (rules planner.triggerJoins true). A trigger's plugin type
	// in InlinePluginTypes does not say this: a pod lists every type its native engine runs there,
	// entry types included. The version stays 1.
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
// type is in both InlinePluginTypes and InlineMemberTypes. An entry without InlineMemberTypes runs
// no type inline.
func (c *Capability) RunsInline(pluginType string) bool {
	if _, ok := c.CoversPluginTypes([]string{pluginType}); !ok {
		return false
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
