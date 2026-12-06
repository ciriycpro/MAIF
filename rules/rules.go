// Package rules — порт правил МАИФ (новый интерфейс рамки): решения по
// политикам/правилам для агентов (допуск действия, ограничения уставок и т.п.).
// Адаптеры: rules/opa (Open Policy Agent, встраиваемый rego),
// rules/drools (Drools через KIE Server REST).
package rules

import "context"

// Decision — результат вычисления правила.
type Decision struct {
	Allow   bool           `json:"allow"`
	Reasons []string       `json:"reasons,omitempty"`
	Result  map[string]any `json:"result,omitempty"` // полный результат движка
}

// Engine — порт правил.
type Engine interface {
	// Evaluate вычисляет правило/политику query над input.
	// query — для OPA путь правила (data.maif.setpoint), для Drools — имя
	// контейнера KIE / набора правил.
	Evaluate(ctx context.Context, query string, input map[string]any) (*Decision, error)
}
