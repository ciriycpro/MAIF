// Package inference — порт инференса МАИФ (новый интерфейс рамки) и адаптер
// к OpenAI-совместимому HTTP API (/chat/completions, /embeddings, /models):
// подходит для облачных API, локальных vLLM и Ollama (LLM, SLM, VLM вроде
// Qwen-VL через image_url, CLIP-подобные модели через /embeddings).
package inference

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/ciriycpro/maif/resilience"
)

// Engine — порт инференса.
type Engine interface {
	// Complete — генерация ответа (чат).
	Complete(ctx context.Context, req *Request) (*Response, error)
	// Embed — векторные представления (текст/изображения, CLIP-подобные модели).
	Embed(ctx context.Context, req *EmbedRequest) (*EmbedResponse, error)
	// Models — доступные модели.
	Models(ctx context.Context) ([]string, error)
}

// Message — реплика диалога. Images — URL или data:URI изображений (VLM).
type Message struct {
	Role    string   `json:"role"`
	Content string   `json:"content"`
	Images  []string `json:"images,omitempty"`
}

// Request — запрос генерации.
type Request struct {
	Model       string    `json:"model,omitempty"`
	Messages    []Message `json:"messages"`
	MaxTokens   int       `json:"max_tokens,omitempty"`
	Temperature *float64  `json:"temperature,omitempty"`
	// JSON — просить ответ JSON-объектом (response_format json_object).
	JSON bool `json:"json,omitempty"`
}

// Usage — расход токенов.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// Response — ответ генерации.
type Response struct {
	Model        string        `json:"model"`
	Text         string        `json:"text"`
	FinishReason string        `json:"finish_reason"`
	Usage        Usage         `json:"usage"`
	Latency      time.Duration `json:"latency"`
	Attempts     int           `json:"attempts"`
}

// EmbedRequest / EmbedResponse — эмбеддинги.
type EmbedRequest struct {
	Model string   `json:"model,omitempty"`
	Input []string `json:"input"`
}

// EmbedResponse — векторы по порядку входа.
type EmbedResponse struct {
	Model   string      `json:"model"`
	Vectors [][]float64 `json:"vectors"`
	Usage   Usage       `json:"usage"`
}

// Ошибки.
var (
	ErrUnauthorized = errors.New("inference: unauthorized")
	ErrRateLimited  = errors.New("inference: rate limited")
	ErrServer       = errors.New("inference: server error")
	ErrBadRequest   = errors.New("inference: bad request")
)

// Config — OpenAI-совместимый адаптер.
type Config struct {
	BaseURL string // напр. https://api.openai.com/v1, http://localhost:11434/v1, https://api.deepseek.com
	APIKey  string // только из окружения/секрета; в логи не пишется
	Model   string
	Timeout time.Duration // на одну попытку (по умолчанию 30 с)
	// Retries — повторы при 429/5xx/сетевой ошибке (по умолчанию 2), пауза Backoff·2^n.
	Retries int
	Backoff time.Duration
	// Breaker — необязательный circuit breaker вокруг вызова.
	Breaker    *resilience.CircuitBreaker
	HTTPClient *http.Client
}

// FromEnv — конфигурация из MAIF_LLM_BASE_URL, MAIF_LLM_API_KEY, MAIF_LLM_MODEL.
func FromEnv() (Config, bool) {
	c := Config{BaseURL: os.Getenv("MAIF_LLM_BASE_URL"), APIKey: os.Getenv("MAIF_LLM_API_KEY"), Model: os.Getenv("MAIF_LLM_MODEL")}
	return c, c.BaseURL != "" && c.Model != ""
}

// OpenAI — адаптер Engine к OpenAI-совместимому API.
type OpenAI struct{ cfg Config }

// NewOpenAI создаёт адаптер.
func NewOpenAI(cfg Config) *OpenAI {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.Retries < 0 {
		cfg.Retries = 0
	} else if cfg.Retries == 0 {
		cfg.Retries = 2
	}
	if cfg.Backoff <= 0 {
		cfg.Backoff = 200 * time.Millisecond
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{}
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	return &OpenAI{cfg: cfg}
}

type chatMsg struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

type chatReq struct {
	Model          string            `json:"model"`
	Messages       []chatMsg         `json:"messages"`
	MaxTokens      int               `json:"max_tokens,omitempty"`
	Temperature    *float64          `json:"temperature,omitempty"`
	ResponseFormat map[string]string `json:"response_format,omitempty"`
	Stream         bool              `json:"stream"`
}

type chatResp struct {
	Model   string `json:"model"`
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage Usage `json:"usage"`
}

// Complete — POST /chat/completions.
func (o *OpenAI) Complete(ctx context.Context, req *Request) (*Response, error) {
	cr := chatReq{Model: req.Model, MaxTokens: req.MaxTokens, Temperature: req.Temperature}
	if cr.Model == "" {
		cr.Model = o.cfg.Model
	}
	if req.JSON {
		cr.ResponseFormat = map[string]string{"type": "json_object"}
	}
	for _, m := range req.Messages {
		if len(m.Images) == 0 {
			cr.Messages = append(cr.Messages, chatMsg{Role: m.Role, Content: m.Content})
			continue
		}
		parts := []map[string]any{{"type": "text", "text": m.Content}}
		for _, img := range m.Images {
			parts = append(parts, map[string]any{"type": "image_url", "image_url": map[string]string{"url": img}})
		}
		cr.Messages = append(cr.Messages, chatMsg{Role: m.Role, Content: parts})
	}
	var out chatResp
	start := time.Now()
	attempts, err := o.do(ctx, "/chat/completions", cr, &out)
	if err != nil {
		return nil, err
	}
	if len(out.Choices) == 0 {
		return nil, fmt.Errorf("%w: no choices", ErrServer)
	}
	return &Response{
		Model: out.Model, Text: out.Choices[0].Message.Content, FinishReason: out.Choices[0].FinishReason,
		Usage: out.Usage, Latency: time.Since(start), Attempts: attempts,
	}, nil
}

// Embed — POST /embeddings.
func (o *OpenAI) Embed(ctx context.Context, req *EmbedRequest) (*EmbedResponse, error) {
	model := req.Model
	if model == "" {
		model = o.cfg.Model
	}
	var out struct {
		Model string `json:"model"`
		Data  []struct {
			Embedding []float64 `json:"embedding"`
			Index     int       `json:"index"`
		} `json:"data"`
		Usage Usage `json:"usage"`
	}
	if _, err := o.do(ctx, "/embeddings", map[string]any{"model": model, "input": req.Input}, &out); err != nil {
		return nil, err
	}
	vec := make([][]float64, len(out.Data))
	for _, d := range out.Data {
		if d.Index >= 0 && d.Index < len(vec) {
			vec[d.Index] = d.Embedding
		}
	}
	return &EmbedResponse{Model: out.Model, Vectors: vec, Usage: out.Usage}, nil
}

// Models — GET /models.
func (o *OpenAI) Models(ctx context.Context) ([]string, error) {
	var out struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if _, err := o.do(ctx, "/models", nil, &out); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(out.Data))
	for _, d := range out.Data {
		ids = append(ids, d.ID)
	}
	return ids, nil
}

// do — запрос с таймаутом на попытку, повторами и circuit breaker.
func (o *OpenAI) do(ctx context.Context, path string, body, out any) (int, error) {
	call := func(ctx context.Context) (interface{}, error) {
		var last error
		for attempt := 0; attempt <= o.cfg.Retries; attempt++ {
			if attempt > 0 {
				select {
				case <-time.After(o.cfg.Backoff << (attempt - 1)):
				case <-ctx.Done():
					return attempt, ctx.Err()
				}
			}
			err := o.once(ctx, path, body, out)
			if err == nil {
				return attempt + 1, nil
			}
			last = err
			if !(errors.Is(err, ErrRateLimited) || errors.Is(err, ErrServer) || isNetErr(err)) || ctx.Err() != nil {
				return attempt + 1, err
			}
		}
		return o.cfg.Retries + 1, last
	}
	if o.cfg.Breaker != nil {
		r, err := o.cfg.Breaker.Execute(ctx, call)
		n, _ := r.(int)
		return n, err
	}
	r, err := call(ctx)
	return r.(int), err
}

type netErr struct{ error }

func isNetErr(err error) bool { var n netErr; return errors.As(err, &n) }

func (o *OpenAI) once(ctx context.Context, path string, body, out any) error {
	ctx, cancel := context.WithTimeout(ctx, o.cfg.Timeout)
	defer cancel()
	method, rd := http.MethodGet, io.Reader(nil)
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		method, rd = http.MethodPost, bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, o.cfg.BaseURL+path, rd)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if o.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+o.cfg.APIKey)
	}
	resp, err := o.cfg.HTTPClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return netErr{err}
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	switch {
	case resp.StatusCode == 401 || resp.StatusCode == 403:
		return fmt.Errorf("%w: HTTP %d", ErrUnauthorized, resp.StatusCode)
	case resp.StatusCode == 429:
		return fmt.Errorf("%w: HTTP 429", ErrRateLimited)
	case resp.StatusCode >= 500:
		return fmt.Errorf("%w: HTTP %d", ErrServer, resp.StatusCode)
	case resp.StatusCode >= 400:
		return fmt.Errorf("%w: HTTP %d: %s", ErrBadRequest, resp.StatusCode, truncate(data, 300))
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("%w: decode: %v", ErrServer, err)
	}
	return nil
}

func truncate(b []byte, n int) string {
	if len(b) > n {
		return string(b[:n]) + "…"
	}
	return string(b)
}

var _ Engine = (*OpenAI)(nil)
