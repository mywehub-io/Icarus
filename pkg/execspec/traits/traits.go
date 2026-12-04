// Package traits gives a node's traits from its plugin type, action and settings, and the rules
// file (workplans/segments-and-arrays contract §2.4). Zeus resolves them once at publish and writes
// them on plan.Node.Traits; Elysium reads them from the dispatch and never recomputes them.
package traits

import (
	"strings"

	"github.com/wehubfusion/Icarus/pkg/execspec/rules"
)

// Traits of one node.
type Traits struct {
	Inline     bool `json:"inline"`     // may run as a non-entry node of a segment
	Heavy      bool `json:"heavy"`      // always starts its own segment (rules file heavy)
	SideEffect bool `json:"sideEffect"` // changes something outside the run
}

// For returns a node's traits.
//
//   - Heavy comes only from the rules file's heavy list.
//   - Inline, with planner.inline "embeddable", is membership of the embeddable list (today's
//     embeddableTypes); with "traits", any node that is neither heavy nor ownSegment.
//   - SideEffect is the table below; it feeds the in-doubt count only, and moves no boundary (Q19).
func For(pluginType, action string, settings map[string]any, r rules.RuleSet) Traits {
	t := Traits{
		Heavy:      r.IsHeavy(pluginType, action),
		SideEffect: SideEffect(pluginType, action, settings),
	}
	switch r.Planner.Inline {
	case rules.InlineTraits:
		t.Inline = !t.Heavy && !r.IsOwnSegment(pluginType, action)
	default:
		t.Inline = r.IsEmbeddable(pluginType)
	}
	return t
}

// sideEffectPlugins change something outside the run with every action.
var sideEffectPlugins = map[string]bool{
	"plugin-email":         true,
	"plugin-ms-teams":      true,
	"plugin-http-response": true, // sends the caller's reply
	"plugin-stage-object":  true, // writes cross-run state
	"plugin-mllp-send":     true, // sends an HL7 message to a remote MLLP listener
}

// writeActions are the actions (node_schemas.ACTION, apollo/scripts/node-schemas) that change
// something outside the run, for plugins whose read actions do not.
var writeActions = map[string]map[string]bool{
	"plugin-sftp-client": {
		"SFTP Upload File": true, "SFTP Copy File": true, "SFTP Move File": true, "SFTP Delete File": true,
		"SFTP Create Folder": true, "SFTP Move Folder": true, "SFTP Delete Folder": true, "SFTP Append": true,
	},
	"plugin-azure-blob": {
		"Blob Upload": true, "Blob Delete": true, "Blob Copy": true, "Blob Move": true,
	},
	"plugin-redis": {
		"Create": true, "Update": true, "Delete": true, "Upsert": true,
	},
}

// SideEffect reports whether a node changes something outside the run: the plugins above for every
// action, SFTP, Azure Blob and Redis for their write actions, and HTTP Client for the methods POST,
// PUT, PATCH and DELETE (settings "method"; an HTTP Client whose method comes from its input counts
// as side-effecting, since it may be any of them).
func SideEffect(pluginType, action string, settings map[string]any) bool {
	if sideEffectPlugins[pluginType] {
		return true
	}
	if acts, ok := writeActions[pluginType]; ok {
		return acts[action]
	}
	if pluginType == "plugin-http-client" {
		m, _ := settings["method"].(string)
		switch strings.ToUpper(strings.TrimSpace(m)) {
		case "GET", "HEAD", "OPTIONS":
			return false
		default:
			return true
		}
	}
	return false
}
