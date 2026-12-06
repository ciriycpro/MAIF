package opa

import (
	"context"
	"testing"
)

// Реальная политика: допуск изменения уставки насоса.
const policy = `package maif.setpoint

default allow := false

reasons contains "pressure above limit" if input.pressure_bar > data_limits.max_pressure
reasons contains "operator role required" if input.role != "operator"
reasons contains "change too large" if abs(input.new - input.current) > 15

data_limits := {"max_pressure": 16}

allow if count(reasons) == 0

decision := {"allow": allow, "reasons": reasons}
`

func TestOPA_Policy(t *testing.T) {
	e := New(map[string]string{"setpoint.rego": policy})
	ctx := context.Background()
	ok, err := e.Evaluate(ctx, "data.maif.setpoint.decision", map[string]any{"pressure_bar": 12.0, "role": "operator", "current": 40.0, "new": 50.0})
	if err != nil || !ok.Allow || len(ok.Reasons) != 0 {
		t.Fatalf("%+v %v", ok, err)
	}
	no, err := e.Evaluate(ctx, "data.maif.setpoint.decision", map[string]any{"pressure_bar": 18.0, "role": "viewer", "current": 40.0, "new": 70.0})
	if err != nil || no.Allow || len(no.Reasons) != 3 {
		t.Fatalf("%+v %v", no, err)
	}
	b, err := e.Evaluate(ctx, "data.maif.setpoint.allow", map[string]any{"pressure_bar": 1.0, "role": "operator", "current": 1.0, "new": 2.0})
	if err != nil || !b.Allow {
		t.Fatalf("bool rule %+v %v", b, err)
	}
	if _, err := New(map[string]string{"bad.rego": "package x\nallow := "}).Evaluate(ctx, "data.x.allow", nil); err == nil {
		t.Fatal("broken policy compiled")
	}
}
