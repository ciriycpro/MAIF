// Package example demonstrates complete usage of the МАИФ (MAIF) framework.
//
// МАИФ: пример собран на пакетах ядра с сохранением экспортируемого API
// депонированной выборки: DemoApplication, NewDemoApplication,
// Run(ctx, query), Shutdown, Main, ResearchAgent, AnalysisAgent,
// ReportAgent, CoordinatorAgent.
//
// Сценарий:
//
//	start → auction (исследователь, аналитик и составитель отчёта торгуются
//	за задачу; под circuit breaker) → approval (координатор запрашивает
//	утверждение человека, HITL) → end.
//
// В примере не используются: Kafka-шина (нужен брокер; аукцион идёт через
// in-process транспорт), state.MultiBackend, inference.Engine и реестр
// агентов — их показывает сквозной сценарий cmd/maif-e2e.
// Запуск: go run ./cmd/maif-example
package example

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/ciriycpro/maif/agent"
	"github.com/ciriycpro/maif/coordination"
	"github.com/ciriycpro/maif/messaging"
	"github.com/ciriycpro/maif/orchestration"
	"github.com/ciriycpro/maif/otel"
	"github.com/ciriycpro/maif/resilience"
)

// DemoApplication demonstrates a complete multi-agent workflow using МАИФ.
type DemoApplication struct {
	// Framework components
	transport    *coordination.InProcTransport
	auctioneer   *coordination.SealedBidAuctioneer
	mechanism    *coordination.AuctionBasedMechanism
	orchestrator *orchestration.StateGraph
	tracer       *otel.Tracer
	breaker      *resilience.CircuitBreaker

	// Application agents
	researchAgent    *ResearchAgent
	analysisAgent    *AnalysisAgent
	reportAgent      *ReportAgent
	coordinatorAgent *CoordinatorAgent

	out io.Writer
}

// ResearchAgent performs document research and data collection.
type ResearchAgent struct {
	*agent.BaseAgent
	cost float64
}

// AnalysisAgent analyzes collected data and extracts insights.
// МАИФ: поле inferenceEngine (inference.Engine) убрано — пакета нет.
type AnalysisAgent struct {
	*agent.BaseAgent
	cost float64
}

// ReportAgent generates final reports from analysis results.
// МАИФ: поле documentGenerator (*document.Parser) убрано — пакета нет.
// В тендере на исследовательскую задачу отвечает пустой ставкой.
type ReportAgent struct {
	*agent.BaseAgent
}

// CoordinatorAgent orchestrates the multi-agent workflow.
type CoordinatorAgent struct {
	*agent.BaseAgent
	humanInLoop *orchestration.HumanInTheLoop
}

func bidder(id string, cost float64) coordination.BidHandler {
	return func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
		if cost < 0 {
			return nil, nil // пустая ставка
		}
		return &coordination.Proposal{
			ID:                id + "/" + req.AuctionID,
			Bid:               coordination.Bid{Amount: cost, Currency: "units"},
			EstimatedDuration: time.Duration(cost) * time.Minute,
			QualityEstimate:   0.9,
		}, nil
	}
}

func newBase(id, typ string, caps ...string) (*agent.BaseAgent, error) {
	var cs []agent.Capability
	for _, c := range caps {
		cs = append(cs, agent.Capability{Name: c})
	}
	a, err := agent.NewBaseAgentWithOptions(agent.AgentConfig{ID: id, Type: typ}, agent.WithCapabilities(cs...))
	if err != nil {
		return nil, err
	}
	return a, a.Initialize(context.Background())
}

// NewDemoApplication creates and configures the complete system.
func NewDemoApplication() (*DemoApplication, error) {
	app := &DemoApplication{out: os.Stdout}

	// 1. Трассировка: Type "none" (для Jaeger/Tempo — "otlp", Endpoint "host:4317").
	tracer, err := otel.NewTracer(otel.TracerConfig{
		ServiceName: "maif-example", ServiceVersion: "0.1.0", Environment: "dev",
		Exporter: otel.ExporterConfig{Type: "none"},
		Sampling: otel.SamplingConfig{Strategy: "always"},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create tracer: %w", err)
	}
	app.tracer = tracer

	// 2. Агенты.
	base, err := newBase("researcher-1", "researcher", "research")
	if err != nil {
		return nil, err
	}
	app.researchAgent = &ResearchAgent{BaseAgent: base, cost: 25}
	if base, err = newBase("analyzer-1", "analyzer", "research"); err != nil {
		return nil, err
	}
	app.analysisAgent = &AnalysisAgent{BaseAgent: base, cost: 17}
	if base, err = newBase("reporter-1", "reporter", "research"); err != nil {
		return nil, err
	}
	app.reportAgent = &ReportAgent{BaseAgent: base}
	if base, err = newBase("coordinator-1", "coordinator"); err != nil {
		return nil, err
	}
	hitl := orchestration.NewHumanInTheLoop("demo-hitl", orchestration.HITLConfig{
		DefaultTimeout: 5 * time.Second, AutoRejectOnTimeout: true, MinimumApprovers: 1,
	})
	_ = hitl.RegisterApprover(&orchestration.Approver{ID: "operator", Name: "Оператор", MaxConcurrent: 5})
	app.coordinatorAgent = &CoordinatorAgent{BaseAgent: base, humanInLoop: hitl}

	// 3. Аукцион (in-process транспорт).
	app.transport = coordination.NewInProcTransport()
	app.transport.Register(app.researchAgent.ID(), bidder(app.researchAgent.ID(), app.researchAgent.cost))
	app.transport.Register(app.analysisAgent.ID(), bidder(app.analysisAgent.ID(), app.analysisAgent.cost))
	app.transport.Register(app.reportAgent.ID(), bidder(app.reportAgent.ID(), -1))
	var participants []coordination.AgentDescriptor
	for _, a := range []*agent.BaseAgent{app.researchAgent.BaseAgent, app.analysisAgent.BaseAgent, app.reportAgent.BaseAgent} {
		var caps []string
		for _, c := range a.Capabilities() {
			caps = append(caps, c.Name)
		}
		participants = append(participants, coordination.AgentDescriptor{ID: a.ID(), Type: a.Type(), Capabilities: caps})
	}
	app.auctioneer = coordination.NewSealedBidAuctioneer(app.transport, coordination.AuctionConfig{})
	app.mechanism = coordination.NewAuctionBasedMechanism(app.auctioneer, participants...)
	if err := app.mechanism.Initialize(context.Background(), coordination.MechanismConfig{
		Type: "auction", Timeout: 150 * time.Millisecond,
		Parameters: map[string]interface{}{"bid_timeout": "100ms"},
	}); err != nil {
		return nil, err
	}

	// 4. Circuit breaker вокруг координации.
	app.breaker = resilience.NewCircuitBreaker("demo-breaker", resilience.CircuitBreakerConfig{
		MaxFailures: 5, ResetTimeout: 30 * time.Second, FailureThreshold: 0.5, Timeout: 10 * time.Second,
	})

	// 5. Граф.
	graph, err := app.buildOrchestrationGraph()
	if err != nil {
		return nil, err
	}
	app.orchestrator = graph
	return app, nil
}

func (app *DemoApplication) buildOrchestrationGraph() (*orchestration.StateGraph, error) {
	g := orchestration.NewGraphBuilder("research-workflow", "Research Analysis Workflow").
		WithNode(&orchestration.Node{ID: "start", Type: orchestration.AgentNode,
			Handler: func(ctx context.Context, s orchestration.GraphState) (orchestration.GraphState, error) {
				s.Data["task"] = &coordination.Task{
					ID: "T-001", Type: "research", Description: fmt.Sprint(s.Data["query"]),
					Requirements: coordination.TaskRequirements{Capabilities: []string{"research"}},
				}
				return s, nil
			}}).
		WithNode(&orchestration.Node{ID: "auction", Type: orchestration.AgentNode, Timeout: time.Second,
			Retryable: true, MaxRetries: 2, Handler: app.handleAuctionPhase}).
		WithNode(&orchestration.Node{ID: "approval", Type: orchestration.HumanApprovalNode, Timeout: 10 * time.Second,
			Handler: app.handleApprovalPhase}).
		WithNode(&orchestration.Node{ID: "end", Type: orchestration.EndNode}).
		WithEdge("start", "auction", nil).
		WithEdge("auction", "approval", nil).
		WithEdge("approval", "end", func(ctx context.Context, s orchestration.GraphState) (bool, error) {
			ok, _ := s.Data["approved"].(bool)
			return ok, nil
		}).
		WithEntryPoint("start")
	return g.BuildE()
}

func (app *DemoApplication) handleAuctionPhase(ctx context.Context, s orchestration.GraphState) (orchestration.GraphState, error) {
	ctx, span := app.tracer.StartAgentSpan(ctx, app.coordinatorAgent.ID(), "coordinator", "auction")
	defer span.End()
	r, err := app.breaker.Execute(ctx, func(ctx context.Context) (interface{}, error) {
		return app.mechanism.Coordinate(ctx, s.Data["task"].(*coordination.Task))
	})
	if err != nil {
		app.tracer.RecordError(ctx, err)
		return s, err
	}
	res := r.(*coordination.CoordinationResult)
	if res.Status != "awarded" {
		return s, fmt.Errorf("auction: %s", res.Status)
	}
	s.Data["result"] = res
	return s, nil
}

func (app *DemoApplication) handleApprovalPhase(ctx context.Context, s orchestration.GraphState) (orchestration.GraphState, error) {
	res := s.Data["result"].(*coordination.CoordinationResult)
	hitl := app.coordinatorAgent.humanInLoop
	req := orchestration.NewApprovalBuilder("approve-"+res.TaskID, "Утвердить назначение").
		WithType(orchestration.ApprovalTypeDecision).WithApprovers("operator").RequireApprovals(1).Build()
	if err := hitl.RequestApproval(ctx, req); err != nil {
		return s, err
	}
	// имитация оператора
	go func() {
		time.Sleep(20 * time.Millisecond)
		_ = hitl.SubmitResponse(context.Background(), &orchestration.ApprovalResponse{
			ApprovalID: req.ID, ApproverID: "operator", Decision: orchestration.DecisionApprove,
		})
	}()
	done, err := hitl.WaitForApproval(ctx, req.ID)
	if err != nil {
		return s, err
	}
	s.Data["approved"] = done.Status == orchestration.StatusApprovalApproved
	return s, nil
}

// Run executes the complete workflow.
func (app *DemoApplication) Run(ctx context.Context, query string) error {
	if err := app.orchestrator.Execute(ctx, map[string]interface{}{"query": query, "started_at": time.Now()}); err != nil {
		return fmt.Errorf("workflow execution failed: %w", err)
	}
	res := app.orchestrator.State.Data["result"].(*coordination.CoordinationResult)
	ag := res.Agreements[0]

	// A2A-конверт с назначением победителю.
	env, err := messaging.NewA2AEnvelope(
		messaging.A2AAgent{ID: app.coordinatorAgent.ID(), Type: "coordinator"},
		messaging.A2AAgent{ID: ag.Participants[0]},
		"task_award", map[string]interface{}{"task_id": ag.TaskID, "amount": ag.WinningBid.Amount},
	)
	if err != nil {
		return err
	}
	raw, err := env.ToJSON()
	if err != nil {
		return err
	}
	rep, _ := app.auctioneer.Report(res.Message)
	fmt.Fprintf(app.out, "task %s (%q) -> %s (amount %.0f), auction %v, bids=%v empty=%v silent=%v\n",
		ag.TaskID, query, ag.Participants[0], ag.WinningBid.Amount, res.Metrics.Duration.Round(time.Microsecond),
		rep.Bids, rep.EmptyBids, rep.Silent)
	fmt.Fprintf(app.out, "approved by operator; A2A envelope %d bytes\n", len(raw))
	return nil
}

// Shutdown gracefully shuts down the application.
func (app *DemoApplication) Shutdown(ctx context.Context) error {
	for _, a := range []*agent.BaseAgent{app.researchAgent.BaseAgent, app.analysisAgent.BaseAgent,
		app.reportAgent.BaseAgent, app.coordinatorAgent.BaseAgent} {
		if err := a.Stop(ctx); err != nil {
			return err
		}
	}
	return app.tracer.Shutdown(ctx)
}

// Main demonstrates running the application.
func Main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	app, err := NewDemoApplication()
	if err != nil {
		panic(err)
	}
	defer app.Shutdown(ctx)

	if err := app.Run(ctx, "AI multi-agent systems research"); err != nil {
		panic(err)
	}
}
