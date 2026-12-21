package cel

import (
	"testing"

	celgo "github.com/google/cel-go/cel"
	celtypes "github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
)

func here(value *string) []celgo.EnvOption {
	return []celgo.EnvOption{celgo.Function("here", celgo.Overload("here_string", []*celgo.Type{celgo.StringType}, celgo.StringType,
		celgo.UnaryBinding(func(ref.Val) ref.Val { return celtypes.String(*value) })))}
}

// listIter runs each rule once for each of its values, which here(”) gives.
type listIter struct {
	values []string
	bound  int // bindings made for a single instance
}

func (l *listIter) IterationCount(InputRule) int { return len(l.values) }
func (l *listIter) EnvOptionsAt(_ InputRule, i int) []celgo.EnvOption {
	l.bound++
	return here(&l.values[i])
}
func (l *listIter) ErrorPath(_ InputRule, i int) string { return l.values[i] }

type reusableIter struct {
	listIter
	made []*listBinding
}

func (l *reusableIter) NewBinding() Binding {
	b := &listBinding{}
	l.made = append(l.made, b)
	return b
}

type listBinding struct{ value string }

func (b *listBinding) EnvOptions() []celgo.EnvOption { return here(&b.value) }
func (b *listBinding) Clear()                        { b.value = "" }
func (b *listBinding) Point(iter ScopeIterator, _ InputRule, i int) bool {
	l, ok := iter.(*reusableIter)
	if ok {
		b.value = l.values[i]
	}
	return ok
}

func TestEvaluateRulesKeepsPrograms(t *testing.T) {
	e, err := NewEngine(celgo.StdLib(), celgo.Function("here", celgo.Overload("here_string", []*celgo.Type{celgo.StringType}, celgo.StringType, celgo.LateFunctionBinding())))
	if err != nil {
		t.Fatal(err)
	}
	rules, err := e.Compile([]InputRule{
		{ID: "a", Assert: "here('') != 'bad'"},
		{ID: "b", When: "here('') != 'skip'", Assert: "1 / size(here('')) >= 0"},
	})
	if err != nil {
		t.Fatal(err)
	}
	check := func(name string, iter ScopeIterator, rules []CompiledRule) {
		t.Helper()
		violations, errs := e.EvaluateRules(rules, iter)
		if len(violations) != 1 || violations[0].RuleID != "a" || violations[0].Path != "bad" {
			t.Errorf("%s: violations %+v", name, violations)
		}
		if len(errs) != 1 || errs[0].RuleID != "b" || errs[0].Expr != "assert" || errs[0].Path != "" {
			t.Errorf("%s: errors %+v", name, errs)
		}
	}
	values := []string{"ok", "bad", "", "skip"}
	reusable := &reusableIter{listIter: listIter{values: values}}
	check("reusable", reusable, rules)
	if reusable.bound != 0 || len(reusable.made) != 1 || reusable.made[0].value != "" {
		t.Errorf("want one cleared binding, got %d (%d single)", len(reusable.made), reusable.bound)
	}
	// The kept programs belong to reusableIter's binding, which must not serve another iterator.
	plain := &listIter{values: values}
	check("plain", plain, rules)
	if plain.bound != 2*len(values) {
		t.Errorf("plain iterator bound %d times", plain.bound)
	}
	byHand := []CompiledRule{{Rule: rules[0].Rule, WhenAst: rules[0].WhenAst, AssertAst: rules[0].AssertAst}, rules[1]}
	check("built by hand", &reusableIter{listIter: listIter{values: values}}, byHand)
}
