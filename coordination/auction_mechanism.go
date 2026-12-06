package coordination

// МАИФ: реализация Mechanism для AuctionBasedMechanism.

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"
)

// NewAuctionBasedMechanism создаёт механизм аукциона поверх аукциониста.
func NewAuctionBasedMechanism(auctioneer Auctioneer, participants ...AgentDescriptor) *AuctionBasedMechanism {
	return &AuctionBasedMechanism{
		config:       MechanismConfig{Type: "auction"},
		metrics:      &MechanismMetrics{},
		auctioneer:   auctioneer,
		participants: append([]AgentDescriptor(nil), participants...),
		latencies:    newLatencyRing(4096),
	}
}

// SetParticipants задаёт участников для Coordinate.
func (m *AuctionBasedMechanism) SetParticipants(participants []AgentDescriptor) {
	m.mu.Lock()
	m.participants = append([]AgentDescriptor(nil), participants...)
	m.mu.Unlock()
}

// Initialize применяет конфигурацию. Для SealedBidAuctioneer:
//   - config.Timeout → сквозной дедлайн тендера;
//   - Parameters["bid_timeout"] (time.Duration | строка "100ms" | число мс);
//   - Parameters["criterion"] или Preferences.OptimizeFor
//     ("cost" | "quality" | "speed").
func (m *AuctionBasedMechanism) Initialize(ctx context.Context, config MechanismConfig) error {
	if config.Type != "" && config.Type != "auction" {
		return fmt.Errorf("auction mechanism: unexpected config type %q", config.Type)
	}
	if m.auctioneer == nil {
		return fmt.Errorf("auction mechanism: auctioneer is nil")
	}
	if sa, ok := m.auctioneer.(*SealedBidAuctioneer); ok {
		cfg := sa.Config()
		if config.Timeout > 0 {
			cfg.TenderTimeout = config.Timeout
		}
		if v, ok := config.Parameters["bid_timeout"]; ok {
			d, err := toDuration(v)
			if err != nil {
				return fmt.Errorf("bid_timeout: %w", err)
			}
			cfg.BidTimeout = d
		}
		name, _ := config.Parameters["criterion"].(string)
		if name == "" {
			name = config.Preferences.OptimizeFor
		}
		if name != "" {
			c, err := CriterionByName(name)
			if err != nil {
				return err
			}
			cfg.Criterion = c
		}
		sa.SetConfig(cfg)
	}
	m.mu.Lock()
	if config.Type == "" {
		config.Type = "auction"
	}
	m.config = config
	m.mu.Unlock()
	return ctx.Err()
}

func toDuration(v interface{}) (time.Duration, error) {
	switch x := v.(type) {
	case time.Duration:
		return x, nil
	case string:
		if d, err := time.ParseDuration(x); err == nil {
			return d, nil
		}
		ms, err := strconv.ParseFloat(x, 64)
		return time.Duration(ms * float64(time.Millisecond)), err
	case int:
		return time.Duration(x) * time.Millisecond, nil
	case int64:
		return time.Duration(x) * time.Millisecond, nil
	case float64:
		return time.Duration(x * float64(time.Millisecond)), nil
	}
	return 0, fmt.Errorf("unsupported type %T", v)
}

// Coordinate проводит тендер по задаче среди подходящих участников:
// объявление → сбор ставок → выбор → контракт.
// Тендер без ставок — корректный исход: Status "no_winner", err == nil.
func (m *AuctionBasedMechanism) Coordinate(ctx context.Context, task *Task) (*CoordinationResult, error) {
	m.mu.RLock()
	participants := m.participants
	m.mu.RUnlock()
	return m.runAuction(ctx, task, m.live(eligible(task, participants, nil)))
}

func (m *AuctionBasedMechanism) runAuction(ctx context.Context, task *Task, agents []AgentDescriptor) (*CoordinationResult, error) {
	start := time.Now()
	res := &CoordinationResult{Assignments: map[string][]string{}}
	if task != nil {
		res.TaskID = task.ID
	}
	finish := func(status, msg string, err error) (*CoordinationResult, error) {
		res.Status, res.Message = status, msg
		res.Metrics.Duration = time.Since(start)
		m.record(res, err)
		return res, err
	}
	if len(agents) == 0 {
		return finish("no_winner", ErrNoParticipants.Error(), nil)
	}

	id, err := m.auctioneer.StartAuction(ctx, task, agents)
	if err != nil {
		return finish("failed", err.Error(), err)
	}
	bids, err := m.auctioneer.CollectBids(ctx, id)
	if err != nil {
		return finish("failed", err.Error(), err)
	}
	for _, b := range bids {
		if !b.Empty {
			res.Metrics.ProposalsReceived++
		}
	}
	winner, err := m.auctioneer.EvaluateBids(ctx, bids)
	if errors.Is(err, ErrNoBids) {
		_, _ = m.auctioneer.AwardContract(ctx, id, nil) // закрыть тендер
		return finish("no_winner", ErrNoBids.Error(), nil)
	}
	if err != nil {
		return finish("failed", err.Error(), err)
	}
	ag, err := m.auctioneer.AwardContract(ctx, id, winner)
	if err != nil {
		return finish("failed", err.Error(), err)
	}
	// v3.2: полный цикл — победитель получает задачу и подтверждает приём
	if sa, ok := m.auctioneer.(*SealedBidAuctioneer); ok && sa.Config().AckTimeout > 0 {
		if n, ok := sa.transport.(AwardNotifier); ok {
			ag, err = confirmAward(ctx, sa, n, id, task, ag)
			if errors.Is(err, ErrAwardNotAcked) {
				return finish("no_winner", id, nil) // Message — id тендера (протокол: Report)
			}
			if err != nil {
				return finish("failed", err.Error(), err)
			}
			winner = proposalOf(ag, winner)
		}
	}
	res.Assignments[winner.AgentID] = []string{task.ID}
	res.Agreements = []*Agreement{ag}
	res.Metrics.AgreementsFormed = 1
	res.Metrics.TotalCost = winner.Bid.Amount
	res.Metrics.AverageQuality = winner.QualityEstimate
	return finish("awarded", id, nil)
}

func (m *AuctionBasedMechanism) record(res *CoordinationResult, err error) {
	m.latencies.add(res.Metrics.Duration)
	m.mu.Lock()
	defer m.mu.Unlock()
	mm := m.metrics
	mm.TotalCoordinations++
	if err != nil {
		mm.FailedCoordinations++
	} else {
		mm.SuccessfulCoordinations++
	}
	if res.Metrics.AgreementsFormed > 0 {
		n := float64(mm.SuccessfulCoordinations)
		mm.AverageCost += (res.Metrics.TotalCost - mm.AverageCost) / n
		mm.AverageQuality += (res.Metrics.AverageQuality - mm.AverageQuality) / n
	}
	mm.LastUpdated = time.Now()
}

// proposalOf — заявка победителя по контракту (после переприсуждения).
func proposalOf(ag *Agreement, fallback *Proposal) *Proposal {
	if ag == nil || ag.WinningBid == nil || ag.Participants[0] == fallback.AgentID {
		return fallback
	}
	q, _ := ag.Terms["quality_estimate"].(float64)
	return &Proposal{AgentID: ag.Participants[0], Bid: *ag.WinningBid, QualityEstimate: q}
}

// SetLiveness задаёт фильтр «жив» (v3.2): в тендер зовутся только агенты,
// для которых alive(id) == true (например, свежий heartbeat в реестре —
// a2a.Directory.Alive). nil — без фильтра (поведение v3).
func (m *AuctionBasedMechanism) SetLiveness(alive func(agentID string) bool) {
	m.mu.Lock()
	m.alive = alive
	m.mu.Unlock()
}

func (m *AuctionBasedMechanism) live(agents []AgentDescriptor) []AgentDescriptor {
	m.mu.RLock()
	alive := m.alive
	m.mu.RUnlock()
	if alive == nil {
		return agents
	}
	out := agents[:0:0]
	for _, a := range agents {
		if alive(a.ID) {
			out = append(out, a)
		}
	}
	return out
}

// eligible — участники, подходящие под задачу: статус не offline,
// есть все требуемые возможности, не превышена MaxLoad (с учётом extra).
func eligible(task *Task, agents []AgentDescriptor, extraLoad map[string]int) []AgentDescriptor {
	var out []AgentDescriptor
	for _, a := range agents {
		if a.Status == "offline" || a.Status == "unavailable" {
			continue
		}
		if a.MaxLoad > 0 && a.CurrentLoad+extraLoad[a.ID] >= a.MaxLoad {
			continue
		}
		if task != nil && !hasAll(a.Capabilities, task.Requirements.Capabilities) {
			continue
		}
		out = append(out, a)
	}
	return out
}

func hasAll(have, need []string) bool {
	for _, n := range need {
		found := false
		for _, h := range have {
			if h == n {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// AllocateTasks распределяет задачи последовательными тендерами
// (в порядке Priority, затем Deadline), учитывая загрузку участников.
func (m *AuctionBasedMechanism) AllocateTasks(ctx context.Context, tasks []*Task, agents []AgentDescriptor) (*AllocationPlan, error) {
	start := time.Now()
	plan := &AllocationPlan{
		Allocations:   map[string]string{},
		Schedule:      map[string]time.Time{},
		LoadBalancing: map[string]int{},
	}
	ordered := append([]*Task(nil), tasks...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].Priority != ordered[j].Priority {
			return ordered[i].Priority < ordered[j].Priority
		}
		return ordered[i].Deadline.Before(ordered[j].Deadline)
	})
	var qualitySum float64
	for _, t := range ordered {
		if err := ctx.Err(); err != nil {
			return plan, err
		}
		res, err := m.runAuction(ctx, t, m.live(eligible(t, agents, plan.LoadBalancing)))
		if err != nil || res.Status != "awarded" {
			plan.Metrics.TasksUnallocated++
			continue
		}
		ag := res.Agreements[0]
		winner := ag.Participants[0]
		plan.Allocations[t.ID] = winner
		plan.Schedule[t.ID] = ag.StartTime
		plan.LoadBalancing[winner]++
		plan.TotalCost += res.Metrics.TotalCost
		qualitySum += res.Metrics.AverageQuality
		plan.Metrics.TasksAllocated++
	}
	if n := plan.Metrics.TasksAllocated; n > 0 {
		plan.ExpectedQuality = qualitySum / float64(n)
	}
	if len(agents) > 0 {
		var sum, sq float64
		for _, a := range agents {
			l := float64(plan.LoadBalancing[a.ID])
			sum += l
			sq += l * l
		}
		n := float64(len(agents))
		plan.Metrics.AverageLoad = sum / n
		plan.Metrics.LoadVariance = sq/n - (sum/n)*(sum/n)
	}
	plan.Metrics.PlanningTime = time.Since(start)
	return plan, nil
}

// Negotiate — не поддерживается аукционом.
func (m *AuctionBasedMechanism) Negotiate(ctx context.Context, proposal *Proposal) (*Agreement, error) {
	return nil, ErrNotSupported
}

// ResolveConflict — не поддерживается аукционом.
func (m *AuctionBasedMechanism) ResolveConflict(ctx context.Context, conflict *Conflict) (*Resolution, error) {
	return nil, ErrNotSupported
}

// Type returns "auction".
func (m *AuctionBasedMechanism) Type() string { return "auction" }

// Metrics возвращает копию метрик; задержки — по последним 4096 тендерам.
func (m *AuctionBasedMechanism) Metrics(ctx context.Context) (*MechanismMetrics, error) {
	avg, p95, p99 := m.latencies.percentiles()
	m.mu.RLock()
	out := *m.metrics
	m.mu.RUnlock()
	out.AverageLatency, out.P95Latency, out.P99Latency = avg, p95, p99
	return &out, nil
}

// Проверка соответствия интерфейсам на этапе компиляции.
var (
	_ Mechanism  = (*AuctionBasedMechanism)(nil)
	_ Auctioneer = (*SealedBidAuctioneer)(nil)
)
