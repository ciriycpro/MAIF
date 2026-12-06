// Package mcp — биндинг МАИФ на Model Context Protocol поверх официального
// Go SDK github.com/modelcontextprotocol/go-sdk (v1.8.0; версия протокола
// по умолчанию — 2026-07-28), транспорт Streamable HTTP.
//
// Сервер инструментов ядра:
//
//	maif.registry.find   — поиск агентов в реестре (agent.A2ARegistry)
//	maif.agent.card      — карточка агента по ID
//	maif.inference.complete — генерация через порт inference.Engine
//	maif.bid.estimate    — оценка ставки для аукциона (детерминированная)
//
// Идемпотентность: ключ в _meta запроса tools/call (IdempotencyMetaKey);
// повтор с тем же ключом возвращает сохранённый результат без повторного
// исполнения, параллельные вызовы с одним ключом исполняются один раз.
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ciriycpro/maif/agent"
	"github.com/ciriycpro/maif/inference"
)

// IdempotencyMetaKey — ключ идемпотентности в _meta (префикс по правилам
// именования _meta спецификации MCP).
const IdempotencyMetaKey = "ciriycpro.org/idempotency-key"

// Имена инструментов.
const (
	ToolRegistryFind = "maif.registry.find"
	ToolAgentCard    = "maif.agent.card"
	ToolInference    = "maif.inference.complete"
	ToolBidEstimate  = "maif.bid.estimate"
)

// ServerConfig — зависимости сервера инструментов.
type ServerConfig struct {
	Registry  agent.A2ARegistry
	Inference inference.Engine
	// IdempotencyTTL — сколько хранить результаты по ключу (по умолчанию 10 мин).
	IdempotencyTTL time.Duration
}

// Server — MCP-сервер инструментов ядра МАИФ.
type Server struct {
	srv   *sdk.Server
	idem  *idemStore
	Calls sync.Map // имя инструмента → *int64 (число фактических исполнений)
}

// FindInput / FindOutput — maif.registry.find.
type FindInput struct {
	Type         string   `json:"type,omitempty" jsonschema:"agent type filter"`
	Capabilities []string `json:"capabilities,omitempty" jsonschema:"required capabilities"`
}

// AgentInfo — краткие данные агента.
type AgentInfo struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	Type         string   `json:"type"`
	Capabilities []string `json:"capabilities"`
	Status       string   `json:"status,omitempty"`
}

// FindOutput — результат поиска.
type FindOutput struct {
	Agents []AgentInfo `json:"agents"`
}

// CardInput — maif.agent.card.
type CardInput struct {
	ID string `json:"id" jsonschema:"agent id"`
}

// InferInput / InferOutput — maif.inference.complete.
type InferInput struct {
	Prompt    string `json:"prompt"`
	Model     string `json:"model,omitempty"`
	MaxTokens int    `json:"max_tokens,omitempty"`
}

// InferOutput — ответ модели.
type InferOutput struct {
	Text      string  `json:"text"`
	Model     string  `json:"model"`
	LatencyMs float64 `json:"latency_ms"`
}

// BidInput / BidOutput — maif.bid.estimate.
type BidInput struct {
	TaskID      string  `json:"task_id" jsonschema:"auction task id"`
	AgentID     string  `json:"agent_id,omitempty"`
	Load        int     `json:"load,omitempty"`
	BaseCost    float64 `json:"base_cost,omitempty"`
	Description string  `json:"description,omitempty"`
}

// BidOutput — оценка.
type BidOutput struct {
	Amount     float64 `json:"amount"`
	DurationMs int64   `json:"duration_ms"`
	Quality    float64 `json:"quality"`
}

// NewServer создаёт сервер и регистрирует инструменты.
func NewServer(cfg ServerConfig) *Server {
	if cfg.IdempotencyTTL <= 0 {
		cfg.IdempotencyTTL = 10 * time.Minute
	}
	s := &Server{
		srv:  sdk.NewServer(&sdk.Implementation{Name: "maif-core-tools", Title: "МАИФ: инструменты ядра", Version: "0.3.0"}, nil),
		idem: newIdemStore(cfg.IdempotencyTTL),
	}
	sdk.AddTool(s.srv, &sdk.Tool{Name: ToolRegistryFind, Description: "Find МАИФ agents by type and capabilities"},
		wrap(s, ToolRegistryFind, func(ctx context.Context, in FindInput) (FindOutput, error) {
			if cfg.Registry == nil {
				return FindOutput{}, errors.New("registry not configured")
			}
			crit := map[string]interface{}{}
			if in.Type != "" {
				crit["type"] = in.Type
			}
			if len(in.Capabilities) > 0 {
				crit["capabilities"] = in.Capabilities
			}
			cards, err := cfg.Registry.Find(crit)
			if err != nil {
				return FindOutput{}, err
			}
			out := FindOutput{Agents: []AgentInfo{}}
			for _, c := range cards {
				ai := AgentInfo{ID: c.ID, Name: c.Name, Type: c.Type, Status: c.Status.State, Capabilities: []string{}}
				for _, cp := range c.Capabilities {
					ai.Capabilities = append(ai.Capabilities, cp.Name)
				}
				out.Agents = append(out.Agents, ai)
			}
			return out, nil
		}))
	sdk.AddTool(s.srv, &sdk.Tool{Name: ToolAgentCard, Description: "Get МАИФ AgentCard by agent id"},
		wrap(s, ToolAgentCard, func(ctx context.Context, in CardInput) (map[string]any, error) {
			if cfg.Registry == nil {
				return nil, errors.New("registry not configured")
			}
			c, err := cfg.Registry.Get(in.ID)
			if err != nil {
				return nil, err
			}
			b, _ := json.Marshal(c)
			var m map[string]any
			_ = json.Unmarshal(b, &m)
			return m, nil
		}))
	sdk.AddTool(s.srv, &sdk.Tool{Name: ToolInference, Description: "Text generation via МАИФ inference port"},
		wrap(s, ToolInference, func(ctx context.Context, in InferInput) (InferOutput, error) {
			if cfg.Inference == nil {
				return InferOutput{}, errors.New("inference not configured")
			}
			r, err := cfg.Inference.Complete(ctx, &inference.Request{Model: in.Model, MaxTokens: in.MaxTokens,
				Messages: []inference.Message{{Role: "user", Content: in.Prompt}}})
			if err != nil {
				return InferOutput{}, err
			}
			return InferOutput{Text: r.Text, Model: r.Model, LatencyMs: float64(r.Latency.Microseconds()) / 1000}, nil
		}))
	sdk.AddTool(s.srv, &sdk.Tool{Name: ToolBidEstimate, Description: "Deterministic bid estimate for МАИФ auction"},
		wrap(s, ToolBidEstimate, func(ctx context.Context, in BidInput) (BidOutput, error) {
			base := in.BaseCost
			if base <= 0 {
				base = 10
			}
			return BidOutput{Amount: base * (1 + 0.1*float64(in.Load)), DurationMs: int64(60000 * (1 + in.Load)), Quality: 0.9}, nil
		}))
	return s
}

// SDK — сервер SDK (для добавления своих инструментов).
func (s *Server) SDK() *sdk.Server { return s.srv }

// Handler — http.Handler транспорта Streamable HTTP.
func (s *Server) Handler() http.Handler {
	// Stateless: в SDK v1.8.0 версия протокола 2026-07-28 (SEP-2575,
	// server/discover) обслуживается только stateless-транспортом;
	// клиенты старых версий (2025-11-25 и ниже) поддерживаются тоже.
	return sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return s.srv }, &sdk.StreamableHTTPOptions{Stateless: true})
}

// StatefulHandler — Streamable HTTP с сессиями (протокол до 2025-11-25
// включительно; 2026-07-28 в SDK v1.8.0 — только stateless).
func (s *Server) StatefulHandler() http.Handler {
	return sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return s.srv }, nil)
}

// Executions — сколько раз фактически исполнялся инструмент.
func (s *Server) Executions(tool string) int64 {
	v, ok := s.Calls.Load(tool)
	if !ok {
		return 0
	}
	return atomic.LoadInt64(v.(*int64))
}

func (s *Server) count(tool string) {
	v, _ := s.Calls.LoadOrStore(tool, new(int64))
	atomic.AddInt64(v.(*int64), 1)
}

// wrap — типизированный обработчик + идемпотентность по _meta.
func wrap[In, Out any](s *Server, name string, fn func(context.Context, In) (Out, error)) sdk.ToolHandlerFor[In, Out] {
	return func(ctx context.Context, req *sdk.CallToolRequest, in In) (*sdk.CallToolResult, Out, error) {
		key := ""
		if req != nil && req.Params != nil {
			if k, ok := req.Params.Meta[IdempotencyMetaKey].(string); ok {
				key = name + "\x00" + k
			}
		}
		exec := func() (any, error) {
			s.count(name)
			return fn(ctx, in)
		}
		var v any
		var err error
		if key == "" {
			v, err = exec()
		} else {
			v, err = s.idem.do(key, exec)
		}
		var zero Out
		if err != nil {
			return nil, zero, err
		}
		return nil, v.(Out), nil
	}
}

type idemEntry struct {
	done chan struct{}
	val  any
	err  error
	at   time.Time
}

type idemStore struct {
	mu  sync.Mutex
	m   map[string]*idemEntry
	ttl time.Duration
}

func newIdemStore(ttl time.Duration) *idemStore {
	return &idemStore{m: map[string]*idemEntry{}, ttl: ttl}
}

// do исполняет fn один раз на ключ (в пределах TTL); ошибки не кешируются.
func (st *idemStore) do(key string, fn func() (any, error)) (any, error) {
	st.mu.Lock()
	now := time.Now()
	for k, e := range st.m { // ленивая очистка
		select {
		case <-e.done:
			if now.Sub(e.at) > st.ttl {
				delete(st.m, k)
			}
		default:
		}
	}
	if e, ok := st.m[key]; ok {
		st.mu.Unlock()
		<-e.done
		if e.err == nil {
			return e.val, nil
		}
		return st.do(key, fn)
	}
	e := &idemEntry{done: make(chan struct{})}
	st.m[key] = e
	st.mu.Unlock()
	e.val, e.err = fn()
	e.at = time.Now()
	if e.err != nil {
		st.mu.Lock()
		delete(st.m, key)
		st.mu.Unlock()
	}
	close(e.done)
	return e.val, e.err
}

// Client — MCP-клиент для агентов МАИФ (Streamable HTTP).
type Client struct {
	session *sdk.ClientSession
}

// Dial подключается к MCP-серверу по URL Streamable HTTP.
func Dial(ctx context.Context, endpoint string, hc *http.Client) (*Client, error) {
	c := sdk.NewClient(&sdk.Implementation{Name: "maif-agent", Version: "0.3.0"}, nil)
	sess, err := c.Connect(ctx, &sdk.StreamableClientTransport{Endpoint: endpoint, HTTPClient: hc, DisableStandaloneSSE: true}, nil)
	if err != nil {
		return nil, fmt.Errorf("mcp: connect %s: %w", endpoint, err)
	}
	return &Client{session: sess}, nil
}

// ProtocolVersion — согласованная версия протокола MCP.
func (c *Client) ProtocolVersion() string { return c.session.InitializeResult().ProtocolVersion }

// ListTools — tools/list.
func (c *Client) ListTools(ctx context.Context) ([]*sdk.Tool, error) {
	r, err := c.session.ListTools(ctx, nil)
	if err != nil {
		return nil, err
	}
	return r.Tools, nil
}

// ToolError — инструмент вернул isError=true.
type ToolError struct{ Text string }

func (e *ToolError) Error() string { return "mcp tool error: " + e.Text }

// Call — tools/call; idemKey (может быть пустым) уходит в _meta;
// структурированный результат декодируется в out (может быть nil).
func (c *Client) Call(ctx context.Context, tool string, args any, idemKey string, out any) (*sdk.CallToolResult, error) {
	p := &sdk.CallToolParams{Name: tool, Arguments: args}
	if idemKey != "" {
		p.Meta = sdk.Meta{IdempotencyMetaKey: idemKey}
	}
	r, err := c.session.CallTool(ctx, p)
	if err != nil {
		return nil, err
	}
	if r.IsError {
		txt := ""
		for _, ct := range r.Content {
			if tc, ok := ct.(*sdk.TextContent); ok {
				txt += tc.Text
			}
		}
		return r, &ToolError{Text: txt}
	}
	if out != nil && r.StructuredContent != nil {
		b, err := json.Marshal(r.StructuredContent)
		if err != nil {
			return r, err
		}
		if err := json.Unmarshal(b, out); err != nil {
			return r, err
		}
	}
	return r, nil
}

// Close закрывает сессию.
func (c *Client) Close() error { return c.session.Close() }
