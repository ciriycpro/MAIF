package mcp

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	maifa2a "github.com/ciriycpro/maif/a2a"
	"github.com/ciriycpro/maif/agent"
	"github.com/ciriycpro/maif/inference"
)

func setup(t testing.TB) (*Server, *httptest.Server, *inference.MockServer) {
	t.Helper()
	reg := maifa2a.NewDirectory(nil)
	for _, c := range []*agent.AgentCard{
		{ID: "pump-1", Name: "Pump agent", Type: "executor", Endpoints: []agent.A2AEndpoint{{Protocol: "jsonrpc", Address: "127.0.0.1"}},
			Capabilities: []agent.A2ACapability{{ID: "pump", Name: "pump"}}},
		{ID: "gas-1", Name: "Gas agent", Type: "executor", Endpoints: []agent.A2AEndpoint{{Protocol: "jsonrpc", Address: "127.0.0.1"}},
			Capabilities: []agent.A2ACapability{{ID: "gas", Name: "gas"}}},
	} {
		if err := reg.Register(c); err != nil {
			t.Fatal(err)
		}
	}
	llm := inference.NewMockServer()
	t.Cleanup(llm.Close)
	s := NewServer(ServerConfig{Registry: reg, Inference: inference.NewOpenAI(inference.Config{BaseURL: llm.URL, Model: "mock-llm"})})
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)
	return s, hs, llm
}

func TestClientServer_ToolsListAndCall(t *testing.T) {
	_, hs, _ := setup(t)
	ctx := context.Background()
	c, err := Dial(ctx, hs.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	t.Logf("negotiated MCP protocol version %s", c.ProtocolVersion())
	tools, err := c.ListTools(ctx)
	if err != nil || len(tools) != 4 {
		t.Fatalf("tools %v %v", tools, err)
	}
	for _, tl := range tools {
		if tl.InputSchema == nil {
			t.Fatalf("%s has no input schema", tl.Name)
		}
	}
	var found FindOutput
	if _, err := c.Call(ctx, ToolRegistryFind, FindInput{Capabilities: []string{"pump"}}, "", &found); err != nil || len(found.Agents) != 1 || found.Agents[0].ID != "pump-1" {
		t.Fatalf("find %+v %v", found, err)
	}
	var card map[string]any
	if _, err := c.Call(ctx, ToolAgentCard, CardInput{ID: "gas-1"}, "", &card); err != nil || card["id"] != "gas-1" {
		t.Fatalf("card %v %v", card, err)
	}
	var inf InferOutput
	if _, err := c.Call(ctx, ToolInference, InferInput{Prompt: "hi"}, "", &inf); err != nil || inf.Text != "mock: hi" {
		t.Fatalf("inference %+v %v", inf, err)
	}
	var bid BidOutput
	if _, err := c.Call(ctx, ToolBidEstimate, BidInput{TaskID: "T", Load: 2, BaseCost: 10}, "", &bid); err != nil || bid.Amount != 12 {
		t.Fatalf("bid %+v %v", bid, err)
	}
}

func TestIdempotencyMeta(t *testing.T) {
	s, hs, llm := setup(t)
	ctx := context.Background()
	c, err := Dial(ctx, hs.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var a, b InferOutput
	if _, err := c.Call(ctx, ToolInference, InferInput{Prompt: "once"}, "key-1", &a); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Call(ctx, ToolInference, InferInput{Prompt: "once"}, "key-1", &b); err != nil {
		t.Fatal(err)
	}
	if s.Executions(ToolInference) != 1 || llm.Calls.Load() != 1 || a != b {
		t.Fatalf("repeated key re-executed: exec=%d llm=%d", s.Executions(ToolInference), llm.Calls.Load())
	}
	// параллельно 20 вызовов с одним ключом — одно исполнение
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.Call(ctx, ToolBidEstimate, BidInput{TaskID: "T"}, "key-par", nil); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if n := s.Executions(ToolBidEstimate); n != 1 {
		t.Fatalf("concurrent same key executed %d times", n)
	}
	// без ключа — каждый раз исполняется
	for i := 0; i < 3; i++ {
		_, _ = c.Call(ctx, ToolBidEstimate, BidInput{TaskID: fmt.Sprint(i)}, "", nil)
	}
	if n := s.Executions(ToolBidEstimate); n != 4 {
		t.Fatalf("no-key calls: %d", n)
	}
}

func TestErrorsAndTimeouts(t *testing.T) {
	_, hs, llm := setup(t)
	ctx := context.Background()
	c, err := Dial(ctx, hs.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// ошибка инструмента → isError
	var te *ToolError
	if _, err := c.Call(ctx, ToolAgentCard, CardInput{ID: "nope"}, "", nil); !errors.As(err, &te) {
		t.Fatalf("want tool error, got %v", err)
	}
	// неизвестный инструмент → ошибка протокола
	if _, err := c.Call(ctx, "no.such.tool", map[string]any{}, "", nil); err == nil {
		t.Fatal("unknown tool accepted")
	}
	// неверные аргументы (валидация по inputSchema)
	if _, err := c.Call(ctx, ToolBidEstimate, map[string]any{"load": "many"}, "", nil); err == nil {
		t.Fatal("invalid arguments accepted")
	}
	// таймаут: инференс дольше дедлайна вызова
	llm.SetDelay(500 * time.Millisecond)
	tctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = c.Call(tctx, ToolInference, InferInput{Prompt: "slow"}, "", nil)
	if err == nil || time.Since(start) > 300*time.Millisecond {
		t.Fatalf("timeout not honoured: %v after %v", err, time.Since(start))
	}
	llm.SetDelay(0)
	// сессия жива после таймаута
	if _, err := c.Call(ctx, ToolBidEstimate, BidInput{TaskID: "after"}, "", nil); err != nil {
		t.Fatalf("session broken after timeout: %v", err)
	}
	// недоступный сервер
	if _, err := Dial(ctx, "http://127.0.0.1:1/mcp", &http.Client{Timeout: time.Second}); err == nil {
		t.Fatal("dial to closed port succeeded")
	}
}

var _ = sdk.Meta{}
