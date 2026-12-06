//go:build llm

// Тесты порта inference.Engine на реальной модели.
// Запуск:
//
//	MAIF_LLM_BASE_URL=… MAIF_LLM_MODEL=… MAIF_LLM_API_KEY=… go test -tags llm -run LLM -v ./inference/
//
// Ключ берётся только из окружения и нигде не печатается.
package inference

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ciriycpro/maif/coordination"
	"github.com/ciriycpro/maif/resilience"
)

func llmConfig(t *testing.T) Config {
	cfg, ok := FromEnv()
	if !ok {
		t.Skip("MAIF_LLM_BASE_URL / MAIF_LLM_MODEL not set")
	}
	return cfg
}

type result struct {
	Name   string  `json:"name"`
	N      int     `json:"n"`
	P50ms  float64 `json:"p50_ms"`
	P95ms  float64 `json:"p95_ms"`
	P99ms  float64 `json:"p99_ms"`
	MaxMs  float64 `json:"max_ms"`
	MinMs  float64 `json:"min_ms"`
	Errors int     `json:"errors"`
	Note   string  `json:"note,omitempty"`
}

var results []result

func record(t *testing.T, name string, lat []time.Duration, errs int, note string) result {
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	r := result{Name: name, N: len(lat), Errors: errs, Note: note}
	if len(lat) > 0 {
		r.P50ms, r.P95ms, r.P99ms = ms(coordination.Percentile(lat, .5)), ms(coordination.Percentile(lat, .95)), ms(coordination.Percentile(lat, .99))
		r.MaxMs, r.MinMs = ms(lat[len(lat)-1]), ms(lat[0])
	}
	results = append(results, r)
	t.Logf("%s: n=%d p50=%.1f p95=%.1f p99=%.1f min=%.1f max=%.1f ms errors=%d %s", name, r.N, r.P50ms, r.P95ms, r.P99ms, r.MinMs, r.MaxMs, errs, note)
	if out := os.Getenv("MAIF_LLM_OUT"); out != "" {
		b, _ := json.MarshalIndent(map[string]any{"model": os.Getenv("MAIF_LLM_MODEL"), "base_url": os.Getenv("MAIF_LLM_BASE_URL"), "results": results}, "", "  ")
		_ = os.WriteFile(out, b, 0o644)
	}
	return r
}

func ask(prompt string, maxTokens int) *Request {
	t0 := 0.0
	return &Request{Messages: []Message{{Role: "user", Content: prompt}}, MaxTokens: maxTokens, Temperature: &t0}
}

// Запрос → ответ; список моделей.
func TestLLM_Complete(t *testing.T) {
	e := NewOpenAI(llmConfig(t))
	ctx := context.Background()
	r, err := e.Complete(ctx, ask("Reply with exactly one word: ok", 5))
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(r.Text) == "" || r.Usage.TotalTokens == 0 {
		t.Fatalf("empty answer %+v", r)
	}
	t.Logf("model=%s answer=%q tokens=%d latency=%v", r.Model, r.Text, r.Usage.TotalTokens, r.Latency)
	if ms, err := e.Models(ctx); err == nil {
		t.Logf("models: %v", ms)
	} else {
		t.Logf("models endpoint: %v", err)
	}
}

// Латентность самого вызова LLM: 40 последовательных коротких запросов.
func TestLLM_CallLatency(t *testing.T) {
	e := NewOpenAI(llmConfig(t))
	var lat []time.Duration
	errs := 0
	for i := 0; i < 40; i++ {
		start := time.Now()
		_, err := e.Complete(context.Background(), ask(fmt.Sprintf("Say %d", i), 5))
		if err != nil {
			errs++
			continue
		}
		lat = append(lat, time.Since(start))
	}
	r := record(t, "llm_call_short_prompt", lat, errs, "max_tokens=5, temperature=0, sequential")
	if r.N < 30 {
		t.Fatalf("too many errors: %d", errs)
	}
}

// Таймаут попытки соблюдается.
func TestLLM_Timeout(t *testing.T) {
	cfg := llmConfig(t)
	cfg.Timeout, cfg.Retries = 20*time.Millisecond, -1
	start := time.Now()
	_, err := NewOpenAI(cfg).Complete(context.Background(), ask("Write a long story", 200))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want deadline exceeded, got %v", err)
	}
	if el := time.Since(start); el > 500*time.Millisecond {
		t.Fatalf("timeout took %v", el)
	}
}

// Ошибка API: несуществующая модель → ошибка запроса без повторов.
func TestLLM_BadRequestNotRetried(t *testing.T) {
	cfg := llmConfig(t)
	cfg.Model = "maif-no-such-model"
	var calls atomic.Int32
	cfg.HTTPClient = &http.Client{Transport: countRT{&calls, http.DefaultTransport}}
	_, err := NewOpenAI(cfg).Complete(context.Background(), ask("x", 1))
	if err == nil || errors.Is(err, ErrServer) {
		t.Fatalf("want client error, got %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("bad request retried: %d calls", calls.Load())
	}
	t.Logf("bad model → %v", err)
}

type countRT struct {
	n  *atomic.Int32
	rt http.RoundTripper
}

func (c countRT) RoundTrip(r *http.Request) (*http.Response, error) { c.n.Add(1); return c.rt.RoundTrip(r) }

// Повтор: первая попытка — сетевая ошибка (инъекция), вторая — реальный ответ.
type flakyRT struct {
	n  *atomic.Int32
	rt http.RoundTripper
}

func (f flakyRT) RoundTrip(r *http.Request) (*http.Response, error) {
	if f.n.Add(1) == 1 {
		return nil, errors.New("injected connection reset")
	}
	return f.rt.RoundTrip(r)
}

func TestLLM_Retry(t *testing.T) {
	cfg := llmConfig(t)
	var n atomic.Int32
	cfg.HTTPClient = &http.Client{Transport: flakyRT{&n, http.DefaultTransport}}
	cfg.Backoff = 10 * time.Millisecond
	r, err := NewOpenAI(cfg).Complete(context.Background(), ask("Reply: ok", 3))
	if err != nil || r.Attempts != 2 {
		t.Fatalf("attempts=%v err=%v", r, err)
	}
}

// Circuit breaker: после серии таймаутов цепь открыта, вызовы не уходят в сеть.
func TestLLM_CircuitBreaker(t *testing.T) {
	cfg := llmConfig(t)
	var calls atomic.Int32
	cfg.HTTPClient = &http.Client{Transport: countRT{&calls, http.DefaultTransport}}
	cfg.Timeout, cfg.Retries = 5*time.Millisecond, -1
	cfg.Breaker = resilience.NewCircuitBreaker("llm", resilience.CircuitBreakerConfig{MaxFailures: 3, ResetTimeout: time.Minute, Timeout: 5 * time.Second})
	e := NewOpenAI(cfg)
	for i := 0; i < 3; i++ {
		_, _ = e.Complete(context.Background(), ask("x", 1))
	}
	before := calls.Load()
	_, err := e.Complete(context.Background(), ask("x", 1))
	if !errors.Is(err, resilience.ErrCircuitOpen) || calls.Load() != before {
		t.Fatalf("breaker: err=%v calls %d→%d", err, before, calls.Load())
	}
	if cfg.Breaker.GetState() != resilience.StateOpen {
		t.Fatal(cfg.Breaker.GetState())
	}
}

// llmBidder — участник аукциона, считающий ставку через LLM.
var latMu sync.Mutex

func llmBidder(e Engine, callLat *[]time.Duration, answered *atomic.Int32, done *sync.WaitGroup) coordination.BidHandler {
	return func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
		done.Add(1)
		defer done.Done()
		start := time.Now()
		r, err := e.Complete(ctx, &Request{JSON: true, MaxTokens: 30, Messages: []Message{
			{Role: "system", Content: `You are a pump-control agent bidding in an auction. Reply only with JSON {"amount": <number 1..100>}.`},
			{Role: "user", Content: "Task " + req.Task.ID + ": switch pump P-3 to mode 2. Your current load is 40%."}}})
		latMu.Lock()
		*callLat = append(*callLat, time.Since(start))
		latMu.Unlock()
		if err != nil {
			return nil, err
		}
		var b struct {
			Amount json.Number `json:"amount"`
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(r.Text)), &b); err != nil {
			return nil, fmt.Errorf("llm bid not JSON: %q", r.Text)
		}
		amt, err := strconv.ParseFloat(b.Amount.String(), 64)
		if err != nil {
			return nil, err
		}
		answered.Add(1)
		return &coordination.Proposal{ID: "llm", Bid: coordination.Bid{Amount: amt}}, nil
	}
}

// Участник со ставкой через LLM при дедлайне ставки 100 мс становится
// молчащим, тендер не ломается; при дедлайне 10 с — отвечает.
func TestLLM_AuctionBidder(t *testing.T) {
	e := NewOpenAI(llmConfig(t))
	run := func(name string, bid, tender time.Duration, n int) (silent, llmWins int, tl []time.Duration, callLat []time.Duration) {
		var answered atomic.Int32
		var calls sync.WaitGroup
		defer calls.Wait() // дождаться отменённых вызовов LLM до чтения callLat
		tr := coordination.NewInProcTransport()
		tr.Register("llm-agent", llmBidder(e, &callLat, &answered, &calls))
		tr.Register("fast-1", func(ctx context.Context, r *coordination.BidRequest) (*coordination.Proposal, error) {
			return &coordination.Proposal{ID: "f1", Bid: coordination.Bid{Amount: 500}}, nil
		})
		tr.Register("fast-2", func(ctx context.Context, r *coordination.BidRequest) (*coordination.Proposal, error) {
			return &coordination.Proposal{ID: "f2", Bid: coordination.Bid{Amount: 600}}, nil
		})
		sa := coordination.NewSealedBidAuctioneer(tr, coordination.AuctionConfig{BidTimeout: bid, TenderTimeout: tender})
		m := coordination.NewAuctionBasedMechanism(sa, coordination.AgentDescriptor{ID: "llm-agent"}, coordination.AgentDescriptor{ID: "fast-1"}, coordination.AgentDescriptor{ID: "fast-2"})
		for i := 0; i < n; i++ {
			res, err := m.Coordinate(context.Background(), &coordination.Task{ID: fmt.Sprint("T-", i)})
			if err != nil || res.Status != "awarded" {
				t.Fatalf("%s: tender broken: %+v %v", name, res, err)
			}
			tl = append(tl, res.Metrics.Duration)
			rep, _ := sa.Report(res.Message)
			silent += len(rep.Silent)
			if res.Agreements[0].Participants[0] == "llm-agent" {
				llmWins++
			}
		}
		return
	}
	silent, wins, tl, callLat := run("deadline 100ms", 100*time.Millisecond, 150*time.Millisecond, 20)
	record(t, "tender_with_llm_bidder_bid100ms", tl, 0, fmt.Sprintf("LLM bidder silent in %d/20 tenders, llm wins %d", silent, wins))
	record(t, "llm_bidder_call_until_cancel_bid100ms", callLat, 0, "LLM call is cancelled at the bid deadline")
	if silent != 20 || wins != 0 {
		t.Fatalf("LLM bidder must be silent at 100 ms: silent=%d wins=%d", silent, wins)
	}
	silent2, wins2, tl2, callLat2 := run("deadline 10s", 10*time.Second, 11*time.Second, 10)
	record(t, "tender_with_llm_bidder_bid10s", tl2, 0, fmt.Sprintf("LLM bidder silent in %d/10 tenders, llm wins %d", silent2, wins2))
	record(t, "llm_bidder_call_bid10s", callLat2, 0, "full LLM call (JSON bid, max_tokens=30)")
	if silent2 > 2 || wins2 < 8 {
		t.Fatalf("with 10 s deadline the LLM bidder must answer: silent=%d wins=%d", silent2, wins2)
	}
}
