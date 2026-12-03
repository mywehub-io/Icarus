package rules

import (
	"fmt"
	"sort"
)

// Validate checks a parsed rule set (contract §4.3). knownPluginTypes is the set of plugin types
// the caller knows (Zeus: the keys of knownStreamBases plus the inline types with no stream); when
// it is nil the plugin type check is skipped. Every problem found is listed, not only the first.
// The error is an *InvalidError with Code CodeInvalid.
func (r RuleSet) Validate(knownPluginTypes map[string]bool) error {
	var d []string
	add := func(format string, a ...any) { d = append(d, fmt.Sprintf(format, a...)) }

	if r.Version == "" {
		add("version is empty")
	}
	oneOf(&d, "planner.inline", r.Planner.Inline, InlineEmbeddable, InlineTraits)
	oneOf(&d, "planner.fanIn", r.Planner.FanIn, FanInByUnit, FanInBySourceNode, FanInBySegment)
	oneOf(&d, "planner.connectorSteps", r.Planner.ConnectorSteps, ConnectorStepsOwnSegments, ConnectorStepsInline)
	oneOf(&d, "planner.parallelBranches", r.Planner.ParallelBranches, ParallelBranchesShareSegment)
	oneOf(&d, "planner.schedule", r.Planner.Schedule, ScheduleLevels, ScheduleReady)

	if r.Planner.Inline == InlineEmbeddable && len(r.Embeddable) == 0 {
		add("embeddable is empty while planner.inline is %q", InlineEmbeddable)
	}
	if r.Limits.MaxNodesPerSegment < 1 {
		add("limits.maxNodesPerSegment is %d; it must be at least 1", r.Limits.MaxNodesPerSegment)
	}
	positive(&d, "limits.maxSegmentTime", r.Limits.MaxSegmentTime)
	positive(&d, "limits.defaultNodeTimeout", r.Limits.DefaultNodeTimeout)
	keys := make([]string, 0, len(r.Limits.NodeTimeouts))
	for k := range r.Limits.NodeTimeouts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		positive(&d, "limits.nodeTimeouts."+k, r.Limits.NodeTimeouts[k])
	}
	if r.Limits.TimeoutRetries < 0 {
		add("limits.timeoutRetries is %d; it must not be negative", r.Limits.TimeoutRetries)
	}
	if r.Loops.ParallelItems < 0 {
		add("loops.parallelItems is %d; it must not be negative", r.Loops.ParallelItems)
	}
	if r.Loops.ChunkItems < 0 {
		add("loops.chunkItems is %d; it must not be negative", r.Loops.ChunkItems)
	}

	if knownPluginTypes != nil {
		check := func(where, p string) {
			if p == "" {
				add("%s has an entry with no plugin", where)
			} else if !knownPluginTypes[p] {
				add("%s names %q, which is not a known plugin type", where, p)
			}
		}
		for _, p := range r.Embeddable {
			check("embeddable", p)
		}
		for _, p := range r.Heavy {
			check("heavy", p.Plugin)
		}
		for _, p := range r.OwnSegment {
			check("ownSegment", p.Plugin)
		}
		for _, k := range keys {
			check("limits.nodeTimeouts", k)
		}
	}

	if len(d) > 0 {
		return &InvalidError{Code: CodeInvalid, Details: d}
	}
	return nil
}

func oneOf(d *[]string, key, v string, allowed ...string) {
	for _, a := range allowed {
		if v == a {
			return
		}
	}
	*d = append(*d, fmt.Sprintf("%s is %q; it must be one of %v", key, v, allowed))
}

func positive(d *[]string, key string, v Duration) {
	if v.Duration <= 0 {
		*d = append(*d, fmt.Sprintf("%s must be a positive duration", key))
	}
}
