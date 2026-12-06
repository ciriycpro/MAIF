package otel

// Интеграция с реальными коллекторами трассировки: Jaeger v2 (OTLP/gRPC),
// Grafana Tempo (OTLP/HTTP), Zipkin (Zipkin v2 JSON). Трасса ищется по
// trace ID через query API коллектора.
//
//	MAIF_JAEGER_OTLP=127.0.0.1:4317 MAIF_JAEGER_QUERY=http://127.0.0.1:16686 \
//	MAIF_TEMPO_OTLP_HTTP=http://127.0.0.1:14318 MAIF_TEMPO_QUERY=http://127.0.0.1:3200 \
//	MAIF_ZIPKIN_URL=http://127.0.0.1:9412 go test -run Collector -v ./otel/

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func emit(t *testing.T, cfg TracerConfig) (traceID string) {
	t.Helper()
	tr, err := NewTracer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, root := tr.StartAgentSpan(context.Background(), "planner-1", "planner", "tender")
	_, child := tr.StartSpan(ctx, "auction.coordinate")
	child.End()
	root.End()
	traceID = root.SpanContext().TraceID().String()
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := tr.Shutdown(sctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return traceID
}

func poll(t *testing.T, url string, contains ...string) string {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	var last string
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			last = fmt.Sprintf("HTTP %d: %.300s", resp.StatusCode, b)
			ok := resp.StatusCode == 200
			for _, c := range contains {
				ok = ok && strings.Contains(string(b), c)
			}
			if ok {
				return string(b)
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("trace not found at %s; last: %s", url, last)
	return ""
}

func TestCollector_Jaeger(t *testing.T) {
	otlp, q := os.Getenv("MAIF_JAEGER_OTLP"), os.Getenv("MAIF_JAEGER_QUERY")
	if otlp == "" || q == "" {
		t.Skip("MAIF_JAEGER_OTLP / MAIF_JAEGER_QUERY not set")
	}
	svc := fmt.Sprintf("maif-it-jaeger-%d", time.Now().UnixNano())
	id := emit(t, TracerConfig{ServiceName: svc, ServiceVersion: "0.3.0", Environment: "test",
		Exporter: ExporterConfig{Type: "jaeger", Endpoint: otlp}, Sampling: SamplingConfig{Strategy: "always"}})
	poll(t, q+"/api/v3/traces/"+id, "agent.planner.tender", "auction.coordinate", svc)
	t.Logf("Jaeger: trace %s found (2 spans, service %s)", id, svc)
}

func TestCollector_Tempo(t *testing.T) {
	otlp, q := os.Getenv("MAIF_TEMPO_OTLP_HTTP"), os.Getenv("MAIF_TEMPO_QUERY")
	if otlp == "" || q == "" {
		t.Skip("MAIF_TEMPO_OTLP_HTTP / MAIF_TEMPO_QUERY not set")
	}
	svc := fmt.Sprintf("maif-it-tempo-%d", time.Now().UnixNano())
	id := emit(t, TracerConfig{ServiceName: svc, ServiceVersion: "0.3.0", Environment: "test",
		Exporter: ExporterConfig{Type: "otlp-http", Endpoint: otlp}, Sampling: SamplingConfig{Strategy: "always"}})
	poll(t, q+"/api/v2/traces/"+id, "agent.planner.tender", "auction.coordinate")
	t.Logf("Tempo: trace %s found", id)
}

func TestCollector_Zipkin(t *testing.T) {
	z := os.Getenv("MAIF_ZIPKIN_URL")
	if z == "" {
		t.Skip("MAIF_ZIPKIN_URL not set")
	}
	svc := fmt.Sprintf("maif-it-zipkin-%d", time.Now().UnixNano())
	id := emit(t, TracerConfig{ServiceName: svc, ServiceVersion: "0.3.0", Environment: "test",
		Exporter: ExporterConfig{Type: "zipkin", Endpoint: z + "/api/v2/spans"}, Sampling: SamplingConfig{Strategy: "always"}})
	poll(t, z+"/api/v2/trace/"+id, "agent.planner.tender", "auction.coordinate", svc)
	t.Logf("Zipkin: trace %s found", id)
}
