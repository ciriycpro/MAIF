package orchestration

// Регрессионные тесты оркестрации.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func endNode() *Node { return &Node{ID: "end", Type: EndNode} }

// MaxRetries ограничивает число повторов узла.
func TestRegression04_RetryIgnoresMaxRetries(t *testing.T) {
	var calls int32
	g := NewStateGraph("g", "g")
	_ = g.AddNode(&Node{ID: "n", Type: AgentNode, Retryable: true, MaxRetries: 2, Timeout: time.Second,
		Handler: func(ctx context.Context, s GraphState) (GraphState, error) {
			atomic.AddInt32(&calls, 1)
			return s, errors.New("always fails")
		}})
	_ = g.AddNode(endNode())
	_ = g.AddEdge(&Edge{From: "n", To: "end"})
	_ = g.SetEntryPoint("n")
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	err := g.Execute(ctx, map[string]interface{}{})
	if n := atomic.LoadInt32(&calls); n != 3 {
		t.Fatalf("handler called %d times, want 3 (1 + MaxRetries=2); err=%v", n, err)
	}
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want node error, got %v", err)
	}
}

// Timeout == 0 — узел выполняется без собственного дедлайна.
func TestRegression05_ZeroTimeoutImmediateDeadline(t *testing.T) {
	g := NewStateGraph("g", "g")
	_ = g.AddNode(&Node{ID: "n", Type: AgentNode, // Timeout не задан
		Handler: func(ctx context.Context, s GraphState) (GraphState, error) {
			if err := ctx.Err(); err != nil {
				return s, fmt.Errorf("node ctx already done: %w", err)
			}
			return s, nil
		}})
	_ = g.AddNode(endNode())
	_ = g.AddEdge(&Edge{From: "n", To: "end"})
	_ = g.SetEntryPoint("n")
	if err := g.Execute(context.Background(), map[string]interface{}{}); err != nil {
		t.Fatalf("node without Timeout got an expired context: %v", err)
	}
}

func newHITL(cfg HITLConfig) *HumanInTheLoop {
	h := NewHumanInTheLoop("h", cfg)
	_ = h.RegisterApprover(&Approver{ID: "a1", MaxConcurrent: 10})
	return h
}

// Истёкший по таймауту запрос получает статус Expired.
func TestRegression06_ExpiredBecomesRejected(t *testing.T) {
	h := newHITL(HITLConfig{DefaultTimeout: 50 * time.Millisecond, AutoRejectOnTimeout: true})
	req := NewApprovalBuilder("r1", "x").RequireApprovals(1).Build()
	if err := h.RequestApproval(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	st, err := h.GetApprovalStatus("r1")
	if err != nil {
		t.Fatal(err)
	}
	h.Metrics.mu.RLock()
	rej, exp := h.Metrics.RequestsRejected, h.Metrics.RequestsExpired
	h.Metrics.mu.RUnlock()
	if st != StatusApprovalExpired || rej != 0 || exp != 1 {
		t.Fatalf("status=%s rejected=%d expired=%d, want expired/0/1", st, rej, exp)
	}
}

// Отменённый запрос получает статус Canceled.
func TestRegression06b_CanceledBecomesRejected(t *testing.T) {
	h := newHITL(HITLConfig{DefaultTimeout: time.Minute})
	_ = h.RequestApproval(context.Background(), NewApprovalBuilder("r1", "x").RequireApprovals(1).Build())
	_ = h.CancelApproval(context.Background(), "r1")
	if st, _ := h.GetApprovalStatus("r1"); st != StatusApprovalCanceled {
		t.Fatalf("status=%s, want canceled", st)
	}
}

type recNotifier struct {
	mu  sync.Mutex
	got []string
}

func (r *recNotifier) Notify(ctx context.Context, a *Approver, req *ApprovalRequest) error {
	r.mu.Lock()
	r.got = append(r.got, a.ID)
	r.mu.Unlock()
	return nil
}

// EscalationEnabled: при таймауте запрос эскалируется.
func TestRegression06c_EscalationIsEmpty(t *testing.T) {
	n := &recNotifier{}
	h := newHITL(HITLConfig{DefaultTimeout: 50 * time.Millisecond, EscalationEnabled: true, EscalationDelay: time.Minute})
	_ = h.RegisterApprover(&Approver{ID: "boss", MaxConcurrent: 10})
	h.Notifier = n
	_ = h.RequestApproval(context.Background(), NewApprovalBuilder("r1", "x").WithApprovers("a1").RequireApprovals(1).Build())
	time.Sleep(200 * time.Millisecond)
	n.mu.Lock()
	got := append([]string(nil), n.got...)
	n.mu.Unlock()
	escalatedToBoss := false
	for _, id := range got {
		if id == "boss" {
			escalatedToBoss = true
		}
	}
	if !escalatedToBoss {
		t.Fatalf("no escalation on timeout; notifications=%v", got)
	}
	// после эскалации эскалированный утверждающий может ответить
	if err := h.SubmitResponse(context.Background(), &ApprovalResponse{ApprovalID: "r1", ApproverID: "boss", Decision: DecisionApprove}); err != nil {
		t.Fatalf("escalated approver cannot respond: %v", err)
	}
	if st, _ := h.GetApprovalStatus("r1"); st != StatusApprovalApproved {
		t.Fatalf("status=%s", st)
	}
}

// WaitForApproval безопасен при параллельных ответах (-race).
func TestRegression07_WaitForApprovalRace(t *testing.T) {
	h := newHITL(HITLConfig{DefaultTimeout: time.Minute})
	ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // фоновые запросы, пополняющие историю
		defer wg.Done()
		for i := 0; ctx.Err() == nil; i++ {
			id := fmt.Sprint("bg", i)
			_ = h.RequestApproval(ctx, NewApprovalBuilder(id, "x").WithApprovers("a1").RequireApprovals(1).Build())
			_ = h.SubmitResponse(ctx, &ApprovalResponse{ApprovalID: id, ApproverID: "a1", Decision: DecisionApprove})
			time.Sleep(100 * time.Microsecond)
		}
	}()
	_ = h.RequestApproval(ctx, NewApprovalBuilder("main", "x").WithApprovers("a1").RequireApprovals(1).Build())
	time.AfterFunc(1200*time.Millisecond, func() {
		_ = h.SubmitResponse(ctx, &ApprovalResponse{ApprovalID: "main", ApproverID: "a1", Decision: DecisionApprove})
	})
	start := time.Now()
	req, err := h.WaitForApproval(ctx, "main")
	if err != nil || req.Status != StatusApprovalApproved {
		t.Fatalf("err=%v", err)
	}
	t.Logf("WaitForApproval returned %v after approval", time.Since(start)-1200*time.Millisecond)
	cancel()
	wg.Wait()
}
