package otel

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func collector(t *testing.T, path string) (*httptest.Server, *int32) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == path {
			atomic.AddInt32(&hits, 1)
		}
		if path == "/api/v2/spans" {
			w.WriteHeader(http.StatusAccepted) // Zipkin отвечает 202
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func exportOne(t *testing.T, cfg TracerConfig) {
	t.Helper()
	tr, err := NewTracer(cfg)
	if err != nil {
		t.Fatalf("NewTracer: %v", err)
	}
	_, span := tr.StartAgentSpan(context.Background(), "a1", "planner", "auction")
	span.End()
	if err := tr.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

// Спаны доходят до коллектора через созданный экспортёр.
func TestRegression09_ExporterIsNoop_OTLPHTTP(t *testing.T) {
	srv, hits := collector(t, "/v1/traces")
	exportOne(t, TracerConfig{ServiceName: "maif", Exporter: ExporterConfig{Type: "otlp-http", Endpoint: srv.URL}})
	if atomic.LoadInt32(hits) == 0 {
		t.Fatal("no spans reached the OTLP/HTTP collector")
	}
}

func TestRegression09_ExporterIsNoop_Zipkin(t *testing.T) {
	srv, hits := collector(t, "/api/v2/spans")
	exportOne(t, TracerConfig{ServiceName: "maif", Exporter: ExporterConfig{Type: "zipkin", Endpoint: srv.URL + "/api/v2/spans"}})
	if atomic.LoadInt32(hits) == 0 {
		t.Fatal("no spans reached the Zipkin collector")
	}
}

func TestRegression09_UnknownExporterAccepted(t *testing.T) {
	if _, err := NewTracer(TracerConfig{ServiceName: "maif", Exporter: ExporterConfig{Type: "carrier-pigeon"}}); err == nil {
		t.Fatal("unknown exporter type accepted silently")
	}
}
