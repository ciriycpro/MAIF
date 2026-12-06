// Package opa — адаптер rules.Engine к Open Policy Agent (встраиваемая
// библиотека github.com/open-policy-agent/opa/v1/rego). Политика — модули
// Rego; решение — объект правила с полями allow (bool) и reasons/deny
// (набор строк), либо булево значение.
package opa

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/open-policy-agent/opa/v1/rego"

	"github.com/ciriycpro/maif/rules"
)

// Engine — rules.Engine на OPA.
type Engine struct {
	modules map[string]string
	mu      sync.Mutex
	cache   map[string]rego.PreparedEvalQuery
}

// New — модули Rego (имя файла → исходник).
func New(modules map[string]string) *Engine {
	return &Engine{modules: modules, cache: map[string]rego.PreparedEvalQuery{}}
}

func (e *Engine) prepare(ctx context.Context, query string) (rego.PreparedEvalQuery, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if q, ok := e.cache[query]; ok {
		return q, nil
	}
	opts := []func(*rego.Rego){rego.Query(query)}
	for name, src := range e.modules {
		opts = append(opts, rego.Module(name, src))
	}
	q, err := rego.New(opts...).PrepareForEval(ctx)
	if err != nil {
		return q, err
	}
	e.cache[query] = q
	return q, nil
}

// Evaluate — rules.Engine (query — например "data.maif.setpoint").
func (e *Engine) Evaluate(ctx context.Context, query string, input map[string]any) (*rules.Decision, error) {
	q, err := e.prepare(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("opa: prepare %s: %w", query, err)
	}
	rs, err := q.Eval(ctx, rego.EvalInput(input))
	if err != nil {
		return nil, fmt.Errorf("opa: eval: %w", err)
	}
	d := &rules.Decision{}
	if len(rs) == 0 || len(rs[0].Expressions) == 0 {
		return d, nil // неопределено = запрещено
	}
	switch v := rs[0].Expressions[0].Value.(type) {
	case bool:
		d.Allow = v
	case map[string]any:
		d.Result = v
		d.Allow, _ = v["allow"].(bool)
		for _, k := range []string{"reasons", "deny"} {
			switch rr := v[k].(type) {
			case []any:
				for _, r := range rr {
					d.Reasons = append(d.Reasons, fmt.Sprint(r))
				}
			}
		}
		sort.Strings(d.Reasons)
	default:
		return nil, fmt.Errorf("opa: unexpected result type %T", v)
	}
	return d, nil
}

var _ rules.Engine = (*Engine)(nil)
