package cel

import (
	"fmt"
	"strings"

	celgo "github.com/google/cel-go/cel"
)

// Engine wraps a CEL environment for compile-once / evaluate-many usage.
type Engine struct {
	env *celgo.Env
}

// NewEnv returns the underlying cel.Env (for advanced use).
func (e *Engine) Env() *celgo.Env { return e.env }

// NewEngine builds an engine from cel environment options (function declarations, stdlib, etc.).
func NewEngine(opts ...celgo.EnvOption) (*Engine, error) {
	env, err := celgo.NewEnv(opts...)
	if err != nil {
		return nil, err
	}
	return &Engine{env: env}, nil
}

// Compile parses and type-checks all rules. Call once per schema load.
func (e *Engine) Compile(rules []InputRule) ([]CompiledRule, error) {
	var out []CompiledRule
	pool := &programPool{engine: e, rules: len(rules)}
	for i, r := range rules {
		if strings.TrimSpace(r.Assert) == "" {
			return nil, fmt.Errorf("rule %s: assert expression is required", r.ID)
		}
		whenAst, err := e.compileExpr(r.When)
		if err != nil {
			return nil, fmt.Errorf("rule %s when: %w", r.ID, err)
		}
		assertAst, err := e.compileExpr(r.Assert)
		if err != nil {
			return nil, fmt.Errorf("rule %s assert: %w", r.ID, err)
		}
		if assertAst == nil {
			return nil, fmt.Errorf("rule %s: assert compiled to nil", r.ID)
		}
		if !assertAst.OutputType().IsAssignableType(celgo.BoolType) {
			return nil, fmt.Errorf("rule %s: assert must return bool, got %s", r.ID, assertAst.OutputType())
		}
		if whenAst != nil && !whenAst.OutputType().IsAssignableType(celgo.BoolType) {
			return nil, fmt.Errorf("rule %s: when must return bool, got %s", r.ID, whenAst.OutputType())
		}
		out = append(out, CompiledRule{Rule: r, WhenAst: whenAst, AssertAst: assertAst, pool: pool, at: i})
	}
	return out, nil
}

func (e *Engine) compileExpr(expr string) (*celgo.Ast, error) {
	if strings.TrimSpace(expr) == "" {
		return nil, nil
	}
	ast, iss := e.env.Parse(expr)
	if iss != nil && iss.Err() != nil {
		return nil, iss.Err()
	}
	checked, iss := e.env.Check(ast)
	if iss != nil && iss.Err() != nil {
		return nil, iss.Err()
	}
	return checked, nil
}

// EvaluateRules runs compiled rules against the iterator (typically one message).
func (e *Engine) EvaluateRules(rules []CompiledRule, iter ScopeIterator) ([]Violation, []EvalError) {
	var violations []Violation
	var evalErrs []EvalError
	reusable, _ := iter.(ReusableIterator)
	var kept *programs
	defer func() { kept.release() }()
	for ri := range rules {
		cr := &rules[ri]
		n := iter.IterationCount(cr.Rule)
		if n == 0 {
			continue
		}
		if reusable != nil && cr.pool != nil && cr.pool.engine == e && (kept == nil || kept.pool != cr.pool) {
			kept.release()
			kept = cr.pool.get(reusable)
		}
		for i := 0; i < n; i++ {
			var prgs *rulePrograms
			if kept != nil && kept.pool == cr.pool && kept.binding.Point(iter, cr.Rule, i) {
				prgs = kept.of(cr)
			} else {
				// Extend the base env with per-instance runtime bindings (e.g. live HL7 message
				// context). This replaces the deprecated celgo.Functions() ProgramOption.
				boundEnv, err := e.env.Extend(iter.EnvOptionsAt(cr.Rule, i)...)
				if err != nil {
					evalErrs = append(evalErrs, EvalError{RuleID: cr.Rule.ID, RuleName: cr.Rule.Name, Expr: "bind", Err: err, Path: iter.ErrorPath(cr.Rule, i), RuleSeverity: cr.Rule.Severity})
					continue
				}
				prgs = &rulePrograms{env: boundEnv}
			}
			if cr.WhenAst != nil {
				whenPrg, err := prgs.when.program(prgs.env, cr.WhenAst)
				if err != nil {
					evalErrs = append(evalErrs, EvalError{RuleID: cr.Rule.ID, RuleName: cr.Rule.Name, Expr: "when", Err: err, Path: iter.ErrorPath(cr.Rule, i), RuleSeverity: cr.Rule.Severity})
					continue
				}
				ok, err := e.evalBool(whenPrg)
				if err != nil {
					evalErrs = append(evalErrs, EvalError{RuleID: cr.Rule.ID, RuleName: cr.Rule.Name, Expr: "when", Err: err, Path: iter.ErrorPath(cr.Rule, i), RuleSeverity: cr.Rule.Severity})
					continue
				}
				if !ok {
					continue
				}
			}
			assertPrg, err := prgs.assert.program(prgs.env, cr.AssertAst)
			if err != nil {
				evalErrs = append(evalErrs, EvalError{RuleID: cr.Rule.ID, RuleName: cr.Rule.Name, Expr: "assert", Err: err, Path: iter.ErrorPath(cr.Rule, i), RuleSeverity: cr.Rule.Severity})
				continue
			}
			ok, err := e.evalBool(assertPrg)
			if err != nil {
				evalErrs = append(evalErrs, EvalError{RuleID: cr.Rule.ID, RuleName: cr.Rule.Name, Expr: "assert", Err: err, Path: iter.ErrorPath(cr.Rule, i), RuleSeverity: cr.Rule.Severity})
				continue
			}
			if ok {
				continue
			}
			path := iter.ErrorPath(cr.Rule, i)
			msg := strings.TrimSpace(cr.Rule.Message)
			if msg == "" {
				msg = defaultAssertionFailureMessage(cr.Rule, path)
			}
			sev := strings.TrimSpace(cr.Rule.Severity)
			if sev == "" {
				sev = "ERROR"
			}
			violations = append(violations, Violation{
				RuleID:   cr.Rule.ID,
				RuleName: cr.Rule.Name,
				Path:     path,
				Message:  msg,
				Severity: sev,
			})
		}
	}
	return violations, evalErrs
}

// defaultAssertionFailureMessage builds a clear default when the rule omits "message".
// It includes the rule display name, id, and optional HL7/error path.
func defaultAssertionFailureMessage(rule InputRule, path string) string {
	name := strings.TrimSpace(rule.Name)
	id := strings.TrimSpace(rule.ID)
	path = strings.TrimSpace(path)

	var b strings.Builder
	b.WriteString("Assertion failed for validation rule ")
	switch {
	case name != "":
		fmt.Fprintf(&b, "%q", name)
		if id != "" {
			fmt.Fprintf(&b, " (id: %s)", id)
		}
	case id != "":
		fmt.Fprintf(&b, "(id: %s)", id)
	default:
		b.WriteString("(unknown rule)")
	}
	if path != "" {
		fmt.Fprintf(&b, " at %s", path)
	}
	b.WriteByte('.')
	return b.String()
}

func (e *Engine) evalBool(prg celgo.Program) (bool, error) {
	out, _, err := prg.Eval(celgo.NoVars())
	if err != nil {
		return false, err
	}
	if b, ok := out.Value().(bool); ok {
		return b, nil
	}
	return false, fmt.Errorf("expected bool result, got %v (%T)", out.Value(), out.Value())
}
