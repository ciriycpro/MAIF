package drools

// Интеграция с реальным KIE Server (Drools 7.61): контейнер "setpoint"
// из kjar rules/drools/kjar (Fact + setpoint.drl).
//
//	MAIF_KIE_URL=http://127.0.0.1:8080/kie-server MAIF_KIE_USER=kieserver MAIF_KIE_PASSWORD='kieserver1!' \
//	go test -run KIEReal -v ./rules/drools/

import (
	"context"
	"os"
	"testing"
)

func TestKIEReal_Setpoint(t *testing.T) {
	url := os.Getenv("MAIF_KIE_URL")
	if url == "" {
		t.Skip("MAIF_KIE_URL not set")
	}
	e := New(Config{BaseURL: url, User: os.Getenv("MAIF_KIE_USER"), Pass: os.Getenv("MAIF_KIE_PASSWORD")})
	ctx := context.Background()
	ok, err := e.Evaluate(ctx, "setpoint", map[string]any{"pressure_bar": 12.5})
	if err != nil {
		t.Fatal(err)
	}
	if !ok.Allow || len(ok.Reasons) != 0 {
		t.Fatalf("12.5 bar: %+v", ok)
	}
	no, err := e.Evaluate(ctx, "setpoint", map[string]any{"pressure_bar": 18.0})
	if err != nil {
		t.Fatal(err)
	}
	if no.Allow || len(no.Reasons) != 1 || no.Reasons[0] != "pressure above limit" {
		t.Fatalf("18 bar: %+v", no)
	}
	t.Logf("KIE Server: 12.5 bar → allow=%v; 18 bar → allow=%v reasons=%v; fired=%v", ok.Allow, no.Allow, no.Reasons, no.Result["fired"])
	if _, err := e.Evaluate(ctx, "no-such-container", map[string]any{}); err == nil {
		t.Fatal("unknown container accepted")
	}
}
