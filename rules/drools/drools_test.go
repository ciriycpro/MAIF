package drools

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Мок KIE Server: проверяет формат batch-execution и применяет «правило»
// pressure ≤ 16 → allow.
func kieMock(t *testing.T) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !strings.HasPrefix(r.URL.Path, "/kie-server/services/rest/server/containers/instances/") {
			http.Error(w, "not found", 404)
			return
		}
		u, p, _ := r.BasicAuth()
		if u != "kie" || p != "secret" || r.Header.Get("X-KIE-ContentType") != "JSON" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var body struct {
			Commands []map[string]map[string]any `json:"commands"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Commands) != 2 {
			http.Error(w, "bad batch", 400)
			return
		}
		obj := body.Commands[0]["insert"]["object"].(map[string]any)["com.ciriycpro.maif.Fact"].(map[string]any)
		allow := obj["pressure_bar"].(float64) <= 16
		obj["allow"] = allow
		if !allow {
			obj["reasons"] = []string{"pressure above limit"}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "SUCCESS", "msg": "Container setpoint successfully called.",
			"result": map[string]any{"execution-results": map[string]any{"results": []map[string]any{
				{"key": "fired", "value": 1},
				{"key": "fact", "value": map[string]any{"com.ciriycpro.maif.Fact": obj}},
			}}},
		})
	}))
}

func TestDrools_KIEMock(t *testing.T) {
	srv := kieMock(t)
	defer srv.Close()
	e := New(Config{BaseURL: srv.URL + "/kie-server", User: "kie", Pass: "secret"})
	d, err := e.Evaluate(context.Background(), "setpoint", map[string]any{"pressure_bar": 12.0})
	if err != nil || !d.Allow {
		t.Fatalf("%+v %v", d, err)
	}
	d, err = e.Evaluate(context.Background(), "setpoint", map[string]any{"pressure_bar": 20.0})
	if err != nil || d.Allow || len(d.Reasons) != 1 {
		t.Fatalf("%+v %v", d, err)
	}
	bad := New(Config{BaseURL: srv.URL + "/kie-server", User: "kie", Pass: "wrong"})
	if _, err := bad.Evaluate(context.Background(), "setpoint", map[string]any{}); err == nil {
		t.Fatal("401 not reported")
	}
}
