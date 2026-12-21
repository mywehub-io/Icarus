package cel

import (
	"sync"

	celgo "github.com/google/cel-go/cel"
)

// programPool keeps the programs of rules compiled together. Extending the environment and making a
// program cost far more than running it, so they are made once for each evaluation running at the
// same time, and not for every instance of every message.
type programPool struct {
	engine *Engine
	rules  int
	free   sync.Pool // *programs
}

// programs are the rules' programs, all calling the functions of one binding.
type programs struct {
	pool    *programPool
	binding Binding
	rules   []rulePrograms
}

type rulePrograms struct {
	env          *celgo.Env
	when, assert lazyProgram
}

// lazyProgram is a program made when it is first needed.
type lazyProgram struct {
	ast *celgo.Ast
	prg celgo.Program
}

func (l *lazyProgram) program(env *celgo.Env, ast *celgo.Ast) (celgo.Program, error) {
	if l.prg != nil && l.ast == ast {
		return l.prg, nil
	}
	prg, err := env.Program(ast)
	if err != nil {
		return nil, err
	}
	l.ast, l.prg = ast, prg
	return prg, nil
}

// get returns programs that no other evaluation is using, or nil when iter's functions cannot be
// bound; the caller then binds each instance on its own and reports the error.
func (p *programPool) get(iter ReusableIterator) *programs {
	if ps, ok := p.free.Get().(*programs); ok {
		return ps
	}
	ps := &programs{pool: p, binding: iter.NewBinding(), rules: make([]rulePrograms, p.rules)}
	env, err := p.engine.env.Extend(ps.binding.EnvOptions()...)
	if err != nil {
		return nil
	}
	for i := range ps.rules {
		ps.rules[i].env = env
	}
	return ps
}

func (ps *programs) of(cr *CompiledRule) *rulePrograms { return &ps.rules[cr.at] }

// release gives the programs back. ps may be nil.
func (ps *programs) release() {
	if ps == nil {
		return
	}
	ps.binding.Clear()
	ps.pool.free.Put(ps)
}
