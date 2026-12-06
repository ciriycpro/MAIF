package mcp

// Проверка сервера МАИФ сторонним MCP-клиентом: github.com/mark3labs/mcp-go —
// независимая от официального SDK реализация протокола на Go.

import (
	"context"
	"encoding/json"
	"testing"

	tpclient "github.com/mark3labs/mcp-go/client"
	tp "github.com/mark3labs/mcp-go/mcp"
)

func TestThirdPartyClient_mcpgo(t *testing.T) {
	s, hs, _ := setup(t)
	ctx := context.Background()
	c, err := tpclient.NewStreamableHttpClient(hs.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	init := tp.InitializeRequest{}
	init.Params.ProtocolVersion = tp.LATEST_PROTOCOL_VERSION
	init.Params.ClientInfo = tp.Implementation{Name: "mcp-go-client", Version: "1.6.0"}
	ir, err := c.Initialize(ctx, init)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("third-party client: requested %s, server negotiated %s, server %s %s",
		tp.LATEST_PROTOCOL_VERSION, ir.ProtocolVersion, ir.ServerInfo.Name, ir.ServerInfo.Version)
	lt, err := c.ListTools(ctx, tp.ListToolsRequest{})
	if err != nil || len(lt.Tools) != 4 {
		t.Fatalf("tools/list: %v %v", lt, err)
	}
	call := func(key string) *tp.CallToolResult {
		req := tp.CallToolRequest{}
		req.Params.Name = ToolBidEstimate
		req.Params.Arguments = map[string]any{"task_id": "T-9", "load": 1, "base_cost": 20}
		if key != "" {
			req.Params.Meta = &tp.Meta{AdditionalFields: map[string]any{IdempotencyMetaKey: key}}
		}
		r, err := c.CallTool(ctx, req)
		if err != nil || r.IsError {
			t.Fatalf("tools/call: %+v %v", r, err)
		}
		return r
	}
	r := call("tp-key")
	b, _ := json.Marshal(r.StructuredContent)
	var out BidOutput
	_ = json.Unmarshal(b, &out)
	if out.Amount != 22 {
		t.Fatalf("structured content %s", b)
	}
	call("tp-key")
	if n := s.Executions(ToolBidEstimate); n != 1 {
		t.Fatalf("idempotency key from third-party client ignored: %d executions", n)
	}
}
