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
	NativeEngine bool  `json:"nativeEngine,omitempty"`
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

func containsInt(xs []int, x int) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}
