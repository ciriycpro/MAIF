// Command maif-mcp — MCP-сервер инструментов ядра МАИФ (Streamable HTTP).
//
//	maif-mcp -addr 127.0.0.1:8765          # инференс — мок
//	MAIF_LLM_BASE_URL=… MAIF_LLM_MODEL=… maif-mcp   # инференс — OpenAI-совместимый API
package main

import (
	"flag"
	"log"
	"net/http"

	maifa2a "github.com/ciriycpro/maif/a2a"
	"github.com/ciriycpro/maif/agent"
	"github.com/ciriycpro/maif/inference"
	"github.com/ciriycpro/maif/mcp"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8765", "listen address")
	flag.Parse()
	reg := maifa2a.NewDirectory(nil)
	_ = reg.Register(&agent.AgentCard{ID: "planner-1", Name: "Planner", Type: "planner",
		Endpoints: []agent.A2AEndpoint{{Protocol: "jsonrpc", Address: "127.0.0.1"}},
		Capabilities: []agent.A2ACapability{{ID: "plan", Name: "plan"}}})
	cfg, ok := inference.FromEnv()
	if !ok {
		m := inference.NewMockServer()
		defer m.Close()
		cfg = inference.Config{BaseURL: m.URL, Model: "mock-llm"}
		log.Printf("inference: mock")
	}
	s := mcp.NewServer(mcp.ServerConfig{Registry: reg, Inference: inference.NewOpenAI(cfg)})
	log.Printf("МАИФ MCP server on http://%s/mcp", *addr)
	mux := http.NewServeMux()
	mux.Handle("/mcp", s.Handler())
	log.Fatal(http.ListenAndServe(*addr, mux))
}
