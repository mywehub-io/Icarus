package traits

import (
	"testing"

	"github.com/wehubfusion/Icarus/pkg/execspec/rules"
)

func ruleSet(inline string) rules.RuleSet {
	return rules.RuleSet{
		Planner:    rules.Planner{Inline: inline},
		Embeddable: []string{"plugin-js", "plugin-http-client"},
		Heavy:      []rules.PluginRule{{Plugin: "plugin-sftp-client"}},
		OwnSegment: []rules.PluginRule{{Plugin: "plugin-stage-object"}},
	}
}

func TestFor(t *testing.T) {
	r := ruleSet(rules.InlineEmbeddable)
	cases := []struct {
		plugin, action string
		settings       map[string]any
		want           Traits
	}{
		{"plugin-js", "JS Runner", nil, Traits{Inline: true}},
		{"plugin-http-client", "HTTP Request", map[string]any{"method": "GET"}, Traits{Inline: true}},
		{"plugin-http-client", "HTTP Request", map[string]any{"method": "post"}, Traits{Inline: true, SideEffect: true}},
		{"plugin-http-client", "HTTP Request", map[string]any{}, Traits{Inline: true, SideEffect: true}},
		{"plugin-sftp-client", "SFTP Download File", nil, Traits{Heavy: true}},
		{"plugin-sftp-client", "SFTP Append", nil, Traits{Heavy: true, SideEffect: true}},
		{"plugin-redis", "Read", nil, Traits{}},
		{"plugin-redis", "Upsert", nil, Traits{SideEffect: true}},
		{"plugin-azure-blob", "Blob Delete", nil, Traits{SideEffect: true}},
		{"plugin-stage-object", "Stage Object", nil, Traits{SideEffect: true}},
		{"plugin-transform", "Transform", nil, Traits{}},
	}
	for _, c := range cases {
		if got := For(c.plugin, c.action, c.settings, r); got != c.want {
			t.Errorf("For(%s, %s, %v) = %+v, want %+v", c.plugin, c.action, c.settings, got, c.want)
		}
	}
}

func TestForTraitsMode(t *testing.T) {
	r := ruleSet(rules.InlineTraits)
	if !For("plugin-transform", "", nil, r).Inline {
		t.Error("traits mode: a node that is neither heavy nor ownSegment is inline")
	}
	if For("plugin-sftp-client", "", nil, r).Inline || For("plugin-stage-object", "", nil, r).Inline {
		t.Error("traits mode: heavy and ownSegment nodes are not inline")
	}
}
