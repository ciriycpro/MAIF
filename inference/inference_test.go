package inference

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ciriycpro/maif/resilience"
)

func TestOpenAI_Mock(t *testing.T) {
	m := NewMockServer()
	defer m.Close()
	e := NewOpenAI(Config{BaseURL: m.URL, APIKey: "test-key", Model: "mock-llm", Backoff: time.Millisecond})
	ctx := context.Background()

	r, err := e.Complete(ctx, &Request{Messages: []Message{{Role: "user", Content: "hello"}}})
	if err != nil || r.Text != "mock: hello" || r.Usage.TotalTokens == 0 || r.Attempts != 1 {
		t.Fatalf("%+v %v", r, err)
	}
	if m.LastAuth != "Bearer test-key" {
		t.Fatal("auth header not sent")
	}
	// VLM: изображения уходят частями image_url
	if r, err := e.Complete(ctx, &Request{Messages: []Message{{Role: "user", Content: "what", Images: []string{"data:image/png;base64,AA=="}}}}); err != nil || !strings.Contains(r.Text, "image_url") {
		t.Fatalf("vlm %+v %v", r, err)
	}
	// эмбеддинги (CLIP-подобные)
	if er, err := e.Embed(ctx, &EmbedRequest{Input: []string{"a", "bb"}}); err != nil || len(er.Vectors) != 2 || er.Vectors[1][0] != 2 {
		t.Fatalf("embed %+v %v", er, err)
	}
	if ms, err := e.Models(ctx); err != nil || len(ms) != 3 {
		t.Fatalf("models %v %v", ms, err)
	}
	// повтор после 503
	m.FailNext = 2
	if r, err := e.Complete(ctx, &Request{Messages: []Message{{Role: "user", Content: "x"}}}); err != nil || r.Attempts != 3 {
		t.Fatalf("retry %+v %v", r, err)
	}
	// 401 не повторяется
	m.SetStatus(401)
	before := m.Calls.Load()
	if _, err := e.Complete(ctx, &Request{Messages: []Message{{Role: "user", Content: "x"}}}); !errors.Is(err, ErrUnauthorized) || m.Calls.Load()-before != 1 {
		t.Fatalf("401: %v calls=%d", err, m.Calls.Load()-before)
	}
	m.SetStatus(0)
}

func TestOpenAI_TimeoutAndBreaker(t *testing.T) {
	m := NewMockServer()
	defer m.Close()
	m.SetDelay(300 * time.Millisecond)
	cb := resilience.NewCircuitBreaker("llm", resilience.CircuitBreakerConfig{MaxFailures: 2, ResetTimeout: time.Minute, Timeout: 5 * time.Second})
	e := NewOpenAI(Config{BaseURL: m.URL, Model: "mock", Timeout: 50 * time.Millisecond, Retries: -1, Breaker: cb})
	for i := 0; i < 2; i++ {
		start := time.Now()
		if _, err := e.Complete(context.Background(), &Request{Messages: []Message{{Role: "user", Content: "x"}}}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("want timeout, got %v", err)
		}
		if el := time.Since(start); el > 200*time.Millisecond {
			t.Fatalf("timeout took %v", el)
		}
	}
	if cb.GetState() != resilience.StateOpen {
		t.Fatalf("breaker %s", cb.GetState())
	}
	if _, err := e.Complete(context.Background(), &Request{Messages: []Message{{Role: "user", Content: "x"}}}); !errors.Is(err, resilience.ErrCircuitOpen) {
		t.Fatalf("want open circuit, got %v", err)
	}
}

func TestFromEnv(t *testing.T) {
	t.Setenv("MAIF_LLM_BASE_URL", "http://x")
	t.Setenv("MAIF_LLM_MODEL", "m")
	t.Setenv("MAIF_LLM_API_KEY", "k")
	c, ok := FromEnv()
	if !ok || c.APIKey != "k" {
		t.Fatal(c)
	}
}
