package inference

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// MockServer — мок OpenAI-совместимого API (для тестов и стенда без модели).
// Ответ — эхо последней реплики (или JSON {"amount":…} при response_format).
type MockServer struct {
	*httptest.Server
	Delay    time.Duration // задержка ответа
	FailNext int32         // столько следующих запросов вернут 503
	Status   int           // если ≠0 — всегда этот код
	Calls    atomic.Int64
	mu       sync.Mutex
	LastAuth string
}

// NewMockServer запускает мок.
func NewMockServer() *MockServer {
	m := &MockServer{}
	mux := http.NewServeMux()
	mux.HandleFunc("/chat/completions", m.chat)
	mux.HandleFunc("/v1/chat/completions", m.chat)
	mux.HandleFunc("/embeddings", m.embed)
	mux.HandleFunc("/v1/embeddings", m.embed)
	mux.HandleFunc("/models", m.models)
	mux.HandleFunc("/v1/models", m.models)
	m.Server = httptest.NewServer(mux)
	return m
}

func (m *MockServer) pre(w http.ResponseWriter, r *http.Request) bool {
	m.Calls.Add(1)
	m.mu.Lock()
	m.LastAuth = r.Header.Get("Authorization")
	d, st := m.Delay, m.Status
	m.mu.Unlock()
	if d > 0 {
		select {
		case <-time.After(d):
		case <-r.Context().Done():
			return false
		}
	}
	if st != 0 {
		http.Error(w, `{"error":"mock"}`, st)
		return false
	}
	if atomic.AddInt32(&m.FailNext, -1) >= 0 {
		http.Error(w, `{"error":"mock unavailable"}`, http.StatusServiceUnavailable)
		return false
	}
	atomic.StoreInt32(&m.FailNext, 0)
	return true
}

// SetDelay меняет задержку.
func (m *MockServer) SetDelay(d time.Duration) { m.mu.Lock(); m.Delay = d; m.mu.Unlock() }

// SetStatus задаёт постоянный код ответа (0 — норма).
func (m *MockServer) SetStatus(code int) { m.mu.Lock(); m.Status = code; m.mu.Unlock() }

func (m *MockServer) chat(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Model    string `json:"model"`
		Messages []struct {
			Content any `json:"content"`
		} `json:"messages"`
		ResponseFormat map[string]string `json:"response_format"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if !m.pre(w, r) {
		return
	}
	last := ""
	if n := len(req.Messages); n > 0 {
		switch c := req.Messages[n-1].Content.(type) {
		case string:
			last = c
		default:
			b, _ := json.Marshal(c)
			last = string(b)
		}
	}
	text := "mock: " + last
	if req.ResponseFormat["type"] == "json_object" {
		text = fmt.Sprintf(`{"amount": %d, "reason": "mock"}`, 10+len(last)%7)
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id": "mock", "object": "chat.completion", "model": req.Model,
		"choices": []map[string]any{{"index": 0, "message": map[string]string{"role": "assistant", "content": text}, "finish_reason": "stop"}},
		"usage":   map[string]int{"prompt_tokens": len(strings.Fields(last)), "completion_tokens": 3, "total_tokens": 3 + len(strings.Fields(last))},
	})
}

func (m *MockServer) embed(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Model string   `json:"model"`
		Input []string `json:"input"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if !m.pre(w, r) {
		return
	}
	data := []map[string]any{}
	for i, s := range req.Input {
		data = append(data, map[string]any{"index": i, "embedding": []float64{float64(len(s)), float64(i), 1}})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"model": req.Model, "data": data, "usage": map[string]int{"prompt_tokens": len(req.Input), "total_tokens": len(req.Input)}})
}

func (m *MockServer) models(w http.ResponseWriter, r *http.Request) {
	if !m.pre(w, r) {
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"id": "mock-llm"}, {"id": "mock-vl"}, {"id": "mock-clip"}}})
}
