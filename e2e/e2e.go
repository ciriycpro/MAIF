// Package e2e — сквозной сценарий МАИФ: один тендер
// Планировщика от обнаружения агентов до утверждения оператором.
//
//  1. Агенты-исполнители поднимают A2A-серверы и публикуют AgentCard;
//     Планировщик обнаруживает их по /.well-known/agent-card.json (реестр
//     a2a.Directory = agent.A2ARegistry).
//  2. Правило OPA: допуск изменения уставки до объявления тендера.
//  3. Аукцион по A2A (транспорт C): исполнители считают ставку через
//     MCP-инструмент maif.bid.estimate и обоснование через порт инференса
//     (maif.inference.complete, мок OpenAI-совместимого API).
//  4. HITL: запрос утверждения оператору — A2A-задача input-required →
//     ответ оператора → completed.
//  5. События (результат тендера, решение оператора) — в Kafka одной
//     транзакцией; проверка read_committed-потребителем.
//  6. Состояние задачи и контракта — MultiBackendManager: PostgreSQL
//     (Primary) + Redis (Cache, write-through).
//  7. Трассировка OTel (stdout-экспортёр в буфер) и метрики Prometheus.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	spec "github.com/a2aproject/a2a-go/v2/a2a"

	maifa2a "github.com/ciriycpro/maif/a2a"
	"github.com/ciriycpro/maif/agent"
	"github.com/ciriycpro/maif/coordination"
	"github.com/ciriycpro/maif/inference"
	"github.com/ciriycpro/maif/mcp"
	"github.com/ciriycpro/maif/messaging"
	"github.com/ciriycpro/maif/metrics"
	"github.com/ciriycpro/maif/orchestration"
	"github.com/ciriycpro/maif/otel"
	"github.com/ciriycpro/maif/rules/opa"
	"github.com/ciriycpro/maif/state"
	mongostate "github.com/ciriycpro/maif/state/mongo"
	neo4jstate "github.com/ciriycpro/maif/state/neo4j"
	pgstate "github.com/ciriycpro/maif/state/postgres"
	redisstate "github.com/ciriycpro/maif/state/redis"
)

// Config — адреса реальных сервисов.
type Config struct {
	KafkaBrokers []string
	PostgresDSN  string
	RedisAddr    string
	// Необязательно: реальные Graph() и Document() бэкенды (иначе — state.Memory).
	Neo4jURI, Neo4jUser, Neo4jPassword string
	MongoURI                           string
}

// Report — что проверено.
type Report struct {
	DiscoveredAgents []string          `json:"discovered_agents"`
	PolicyAllowed    bool              `json:"policy_allowed"`
	Winner           string            `json:"winner"`
	WinningAmount    float64           `json:"winning_amount"`
	Bids             []string          `json:"bids"`
	TenderMs         float64           `json:"tender_ms"`
	MCPCalls         map[string]int64  `json:"mcp_calls"`
	InferenceCalls   int64             `json:"inference_calls"`
	HITLStates       []string          `json:"hitl_states"`
	KafkaEvents      []string          `json:"kafka_events_read_committed"`
	// Тела сообщений (v3.7): что именно ушло и что осталось в записи.
	HITLRequestBody   json.RawMessage   `json:"hitl_request_envelope"`
	HITLTaskStatusMsg json.RawMessage   `json:"hitl_input_required_message"`
	HITLDecisionBody  map[string]any    `json:"hitl_decision_datapart"`
	HITLStoredRecords []json.RawMessage `json:"hitl_stored_records"`
	KafkaEventBodies  []json.RawMessage `json:"kafka_event_bodies"`
	StatePrimary     map[string]any    `json:"state_primary"`
	StateCache       map[string]any    `json:"state_cache"`
	GraphBackend     string            `json:"graph_backend"`
	GraphRelation    string            `json:"graph_relation"`
	DocumentBackend  string            `json:"document_backend"`
	Document         map[string]any    `json:"document"`
	Spans            []string          `json:"spans"`
	Metrics          map[string]string `json:"metrics"`
	TotalMs          float64           `json:"total_ms"`
}

const policy = `package maif.setpoint

default allow := false

reasons contains "pressure above limit" if input.pressure_bar > 16
reasons contains "change too large" if abs(input.new - input.current) > 15

allow if count(reasons) == 0

decision := {"allow": allow, "reasons": reasons}
`

// Run выполняет сценарий.
func Run(ctx context.Context, cfg Config) (*Report, error) {
	start := time.Now()
	rep := &Report{MCPCalls: map[string]int64{}, Metrics: map[string]string{}}
	var closers []func()
	defer func() {
		for i := len(closers) - 1; i >= 0; i-- {
			closers[i]()
		}
	}()

	// трассировка и метрики
	var spans bytes.Buffer
	var spansMu sync.Mutex
	tracer, err := otel.NewTracer(otel.TracerConfig{ServiceName: "maif-e2e", ServiceVersion: "0.3.0", Environment: "test",
		Exporter: otel.ExporterConfig{Type: "stdout", Writer: lockedWriter{&spans, &spansMu}}, Sampling: otel.SamplingConfig{Strategy: "always"}})
	if err != nil {
		return nil, err
	}
	reg := metrics.New()

	// порт инференса — мок OpenAI-совместимого API; MCP-сервер инструментов
	llm := inference.NewMockServer()
	closers = append(closers, llm.Close)
	dir := maifa2a.NewDirectory(nil)
	tools := mcp.NewServer(mcp.ServerConfig{Registry: dir, Inference: inference.NewOpenAI(inference.Config{BaseURL: llm.URL, Model: "mock-llm"})})
	mcpSrv := httptest.NewServer(tools.Handler())
	closers = append(closers, mcpSrv.Close)

	// 1. исполнители: A2A-серверы, ставка через MCP + инференс
	execs := map[string]float64{"pump-agent-1": 14, "pump-agent-2": 11, "pump-agent-3": 12}
	var urls []string
	for _, id := range []string{"pump-agent-1", "pump-agent-2", "pump-agent-3"} {
		mc, err := mcp.Dial(ctx, mcpSrv.URL, nil)
		if err != nil {
			return nil, err
		}
		closers = append(closers, func() { _ = mc.Close() })
		agentID, base := id, execs[id]
		bidder := func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
			var est mcp.BidOutput
			if _, err := mc.Call(ctx, mcp.ToolBidEstimate, mcp.BidInput{TaskID: req.Task.ID, AgentID: agentID, BaseCost: base}, req.AuctionID+"/"+agentID, &est); err != nil {
				return nil, err
			}
			var why mcp.InferOutput
			if _, err := mc.Call(ctx, mcp.ToolInference, mcp.InferInput{Prompt: "justify bid for " + req.Task.ID}, "", &why); err != nil {
				return nil, err
			}
			return &coordination.Proposal{ID: agentID, Bid: coordination.Bid{Amount: est.Amount, Currency: "units"},
				EstimatedDuration: time.Duration(est.DurationMs) * time.Millisecond, QualityEstimate: est.Quality,
				Conditions: map[string]interface{}{"justification": why.Text}}, nil
		}
		srv, err := maifa2a.NewServer(maifa2a.ServerConfig{Executor: maifa2a.NewBidderExecutor(bidder), Card: &agent.AgentCard{
			ID: id, Name: "Pump executor " + id, Type: "executor", Version: "0.3.0",
			Capabilities: []agent.A2ACapability{{ID: "pump_control", Name: "pump_control"}}}})
		if err != nil {
			return nil, err
		}
		closers = append(closers, func() { _ = srv.Close() })
		urls = append(urls, srv.BaseURL)
	}
	// оператор: HITL за A2A
	hitl := orchestration.NewHumanInTheLoop("operator", orchestration.HITLConfig{DefaultTimeout: time.Minute})
	_ = hitl.RegisterApprover(&orchestration.Approver{ID: "operator-1", MaxConcurrent: 5})
	opSrv, err := maifa2a.NewServer(maifa2a.ServerConfig{Executor: maifa2a.NewHITLExecutor(maifa2a.HITLConfig{HITL: hitl, Approvers: []string{"operator-1"}, Required: 1}),
		Card: &agent.AgentCard{ID: "operator-desk", Name: "Operator desk", Type: "hitl", Version: "0.3.0",
			Capabilities: []agent.A2ACapability{{ID: "approval", Name: "approval"}}}})
	if err != nil {
		return nil, err
	}
	closers = append(closers, func() { _ = opSrv.Close() })
	urls = append(urls, opSrv.BaseURL)

	// Планировщик: обнаружение по AgentCard
	ctx, root := tracer.StartAgentSpan(ctx, "planner-1", "planner", "tender")
	defer root.End()
	dctx, sp := tracer.StartSpan(ctx, "a2a.discover")
	for _, u := range urls {
		c, err := dir.Discover(dctx, u)
		if err != nil {
			return nil, err
		}
		rep.DiscoveredAgents = append(rep.DiscoveredAgents, c.ID)
	}
	sp.End()

	// 2. правило OPA
	pctx, sp := tracer.StartSpan(ctx, "rules.opa.setpoint")
	d, err := opa.New(map[string]string{"setpoint.rego": policy}).Evaluate(pctx, "data.maif.setpoint.decision",
		map[string]any{"pressure_bar": 12.0, "current": 40.0, "new": 50.0})
	sp.End()
	if err != nil {
		return nil, err
	}
	rep.PolicyAllowed = d.Allow
	if !d.Allow {
		return rep, fmt.Errorf("policy denied: %v", d.Reasons)
	}

	// 3. аукцион по A2A среди исполнителей из реестра
	executors, _ := dir.Find(map[string]interface{}{"type": "executor", "capabilities": []string{"pump_control"}})
	tr := maifa2a.NewAuctionTransport()
	closers = append(closers, func() { _ = tr.Close() })
	var parts []coordination.AgentDescriptor
	for _, c := range executors {
		sc, _ := dir.SpecCard(c.ID)
		cl, err := maifa2a.NewClientFromCard(ctx, sc, maifa2a.ClientOptions{})
		if err != nil {
			return nil, err
		}
		tr.AddClient(c.ID, cl)
		parts = append(parts, coordination.AgentDescriptor{ID: c.ID, Type: c.Type, Capabilities: []string{"pump_control"}})
	}
	// v3.2: полный цикл — победитель получает задачу по A2A и подтверждает приём
	sa := coordination.NewSealedBidAuctioneer(tr, coordination.AuctionConfig{AckTimeout: coordination.DefaultAckTimeout})
	mech := coordination.NewAuctionBasedMechanism(sa, parts...)
	task := &coordination.Task{ID: "T-E2E-1", Type: "setpoint", Description: "P-3 → mode 2",
		Requirements: coordination.TaskRequirements{Capabilities: []string{"pump_control"}}}
	actx, sp := tracer.StartSpan(ctx, "auction.coordinate")
	res, err := mech.Coordinate(actx, task)
	sp.End()
	if err != nil {
		return nil, err
	}
	if res.Status != "awarded" {
		return rep, fmt.Errorf("auction: %s", res.Status)
	}
	ag := res.Agreements[0]
	rep.Winner, rep.WinningAmount = ag.Participants[0], ag.WinningBid.Amount
	rep.TenderMs = float64(res.Metrics.Duration.Microseconds()) / 1000
	ar, _ := sa.Report(res.Message)
	rep.Bids = ar.Bids
	reg.ObserveTender(res, ar)
	for _, tl := range []string{mcp.ToolBidEstimate, mcp.ToolInference} {
		rep.MCPCalls[tl] = tools.Executions(tl)
	}
	rep.InferenceCalls = llm.Calls.Load()

	// 4. HITL по A2A: input-required → решение оператора
	hctx, sp := tracer.StartSpan(ctx, "a2a.hitl.approval")
	opCard, _ := dir.SpecCard("operator-desk")
	opc, err := maifa2a.NewClientFromCard(hctx, opCard, maifa2a.ClientOptions{})
	if err != nil {
		return nil, err
	}
	closers = append(closers, func() { _ = opc.Close() })
	env, _ := messaging.NewA2AEnvelope(messaging.A2AAgent{ID: "planner-1", Type: "planner"}, messaging.A2AAgent{ID: "operator-desk"},
		"approval_request", map[string]any{"task_id": task.ID, "winner": rep.Winner, "amount": rep.WinningAmount})
	env.Header.Subject = "Утвердить назначение " + task.ID
	_, t1, err := opc.SendEnvelope(hctx, env)
	if err != nil || t1 == nil {
		return nil, fmt.Errorf("hitl request: %v", err)
	}
	rep.HITLStates = append(rep.HITLStates, string(t1.Status.State))
	rep.HITLRequestBody, _ = json.Marshal(env)
	rep.HITLTaskStatusMsg, _ = json.Marshal(t1.Status.Message)
	rep.HITLDecisionBody = map[string]any{"approver": "operator-1", "decision": "approve",
		"comments": "Согласовано: насос P-3 в режим 2, смена 2"}
	dm := spec.NewMessageForTask(spec.MessageRoleUser, t1, spec.NewDataPart(rep.HITLDecisionBody))
	r2, err := opc.Send(hctx, dm)
	if err != nil {
		return nil, err
	}
	t2 := r2.(*spec.Task)
	rep.HITLStates = append(rep.HITLStates, string(t2.Status.State))
	sp.End()
	for _, rec := range hitl.ApprovalHistory { // запись, которая осталась у HITL (в памяти процесса)
		b, _ := json.Marshal(rec)
		rep.HITLStoredRecords = append(rep.HITLStoredRecords, b)
	}
	if t2.Status.State != spec.TaskStateCompleted {
		return rep, fmt.Errorf("hitl final state %s", t2.Status.State)
	}

	// 5. события в Kafka одной транзакцией
	topic := fmt.Sprintf("maif-e2e-%d", time.Now().UnixNano())
	kctx, sp := tracer.StartSpan(ctx, "kafka.transaction")
	bcfg := messaging.BusConfig{Backend: "kafka", Brokers: cfg.KafkaBrokers, ClientID: "maif-e2e",
		ProducerConfig: messaging.ProducerConfig{TransactionalID: "maif-e2e-" + topic},
		ConsumerConfig: messaging.ConsumerConfig{OffsetReset: "earliest", IsolationLevel: "read_committed"}}
	bus, err := messaging.NewKafkaBus(bcfg)
	if err != nil {
		return nil, err
	}
	if err := bus.Connect(kctx); err != nil {
		return nil, err
	}
	closers = append(closers, func() { _ = bus.Disconnect(context.Background()) })
	if err := bus.CreateTopic(kctx, topic, messaging.TopicConfig{Partitions: 1, ReplicationFactor: 1}); err != nil {
		return nil, err
	}
	awardEv, _ := json.Marshal(map[string]any{"event": "tender_awarded", "task_id": task.ID, "winner": rep.Winner, "amount": rep.WinningAmount})
	apprEv, _ := json.Marshal(map[string]any{"event": "assignment_approved", "task_id": task.ID, "by": "operator-1", "a2a_task": string(t2.ID)})
	if err := bus.Transact(kctx, func(tx *messaging.KafkaTx) error {
		if err := tx.Publish(topic, &messaging.Message{Key: task.ID, Value: awardEv, Partition: -1}); err != nil {
			return err
		}
		return tx.Publish(topic, &messaging.Message{Key: task.ID, Value: apprEv, Partition: -1})
	}); err != nil {
		return nil, err
	}
	sp.End()

	// 6. состояние: PostgreSQL + Redis (write-through)
	sctx, sp := tracer.StartSpan(ctx, "state.save")
	pg, err := pgstate.New(sctx, cfg.PostgresDSN, "maif_e2e_state")
	if err != nil {
		return nil, err
	}
	rc, err := redisstate.New(sctx, redisstate.Config{Addr: cfg.RedisAddr, Prefix: "maif:e2e:"})
	if err != nil {
		return nil, err
	}
	var graph, docs state.StateManager = state.NewMemory("neo4j-mock"), state.NewMemory("mongo-mock")
	rep.GraphBackend, rep.DocumentBackend = "memory-mock", "memory-mock"
	var neo *neo4jstate.Store
	if cfg.Neo4jURI != "" {
		if neo, err = neo4jstate.New(sctx, cfg.Neo4jURI, cfg.Neo4jUser, cfg.Neo4jPassword, "neo4j"); err != nil {
			return nil, err
		}
		graph, rep.GraphBackend = neo, "neo4j"
	}
	if cfg.MongoURI != "" {
		ms, err := mongostate.New(sctx, cfg.MongoURI, "maif_e2e", "documents")
		if err != nil {
			return nil, err
		}
		docs, rep.DocumentBackend = ms, "mongodb"
	}
	mb, err := state.NewMultiBackendManager(state.MultiBackendConfig{Primary: pg, Cache: rc, Strategy: state.StrategyWriteThrough,
		Graph: graph, Document: docs})
	if err != nil {
		return nil, err
	}
	closers = append(closers, func() { _ = mb.Close(context.Background()) })
	key := "task:" + task.ID
	if err := mb.Save(sctx, key, map[string]any{"status": "approved", "winner": rep.Winner, "amount": rep.WinningAmount, "agreement": ag.ID}); err != nil {
		return nil, err
	}
	// граф: исполнитель —[ASSIGNED]→ задача; документ: контракт целиком
	_ = mb.Graph().Save(sctx, "agent:"+rep.Winner, map[string]any{"type": "executor"})
	_ = mb.Graph().Save(sctx, key, map[string]any{"status": "approved"})
	if neo != nil {
		if err := neo.Relate(sctx, "agent:"+rep.Winner, "ASSIGNED", key); err != nil {
			return nil, err
		}
		rep.GraphRelation = "(agent:" + rep.Winner + ")-[:ASSIGNED]->(" + key + ")"
	}
	agDoc, _ := json.Marshal(ag)
	var agMap map[string]any
	_ = json.Unmarshal(agDoc, &agMap)
	if err := mb.Document().Save(sctx, "agreement:"+ag.ID, agMap); err != nil {
		return nil, err
	}
	if d, err := mb.Document().Load(sctx, "agreement:"+ag.ID); err == nil {
		rep.Document = d.(map[string]any)
	}
	sp.End()
	pv, err := pg.Load(ctx, key)
	if err != nil {
		return nil, err
	}
	cv, err := rc.Load(ctx, key)
	if err != nil {
		return nil, err
	}
	rep.StatePrimary, rep.StateCache = pv.(map[string]any), cv.(map[string]any)

	// проверка: события Kafka читает read_committed-потребитель
	rd, _ := messaging.NewKafkaBus(bcfg)
	if err := rd.Connect(ctx); err != nil {
		return nil, err
	}
	closers = append(closers, func() { _ = rd.Disconnect(context.Background()) })
	ch, err := rd.Subscribe(ctx, topic, "e2e-verify")
	if err != nil {
		return nil, err
	}
	for len(rep.KafkaEvents) < 2 {
		select {
		case m := <-ch:
			var ev map[string]any
			_ = json.Unmarshal(m.Value, &ev)
			rep.KafkaEvents = append(rep.KafkaEvents, fmt.Sprint(ev["event"]))
			rep.KafkaEventBodies = append(rep.KafkaEventBodies, json.RawMessage(append([]byte(nil), m.Value...)))
		case <-time.After(20 * time.Second):
			return rep, fmt.Errorf("kafka events: got %v", rep.KafkaEvents)
		}
	}
	root.End()
	if err := tracer.Shutdown(context.Background()); err != nil {
		return nil, err
	}
	spansMu.Lock()
	for _, line := range strings.Split(spans.String(), "\n") {
		var s struct{ Name string }
		if json.Unmarshal([]byte(line), &s) == nil && s.Name != "" {
			rep.Spans = append(rep.Spans, s.Name)
		}
	}
	spansMu.Unlock()
	mt := httptest.NewServer(reg.Handler())
	closers = append(closers, mt.Close)
	if resp, err := mt.Client().Get(mt.URL); err == nil {
		var b bytes.Buffer
		_, _ = b.ReadFrom(resp.Body)
		resp.Body.Close()
		for _, l := range strings.Split(b.String(), "\n") {
			if strings.HasPrefix(l, "maif_auction_tenders_total") || strings.HasPrefix(l, "maif_auction_tender_duration_seconds_count") {
				f := strings.Fields(l)
				rep.Metrics[f[0]] = f[len(f)-1]
			}
		}
	}
	rep.TotalMs = float64(time.Since(start).Microseconds()) / 1000
	return rep, nil
}

type lockedWriter struct {
	b  *bytes.Buffer
	mu *sync.Mutex
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}
