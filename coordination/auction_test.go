package coordination

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- участники для тестов ----

func fixedBid(amount, quality float64) BidHandler {
	return func(ctx context.Context, req *BidRequest) (*Proposal, error) {
		return &Proposal{ID: "p-" + req.AgentID, Bid: Bid{Amount: amount, Currency: "u"}, QualityEstimate: quality}, nil
	}
}

func emptyBid() BidHandler {
	return func(ctx context.Context, req *BidRequest) (*Proposal, error) { return nil, nil }
}

func silent() BidHandler {
	return func(ctx context.Context, req *BidRequest) (*Proposal, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
}

func failing() BidHandler {
	return func(ctx context.Context, req *BidRequest) (*Proposal, error) { return nil, errors.New("boom") }
}

type fixture struct {
	tr   *InProcTransport
	sa   *SealedBidAuctioneer
	mech *AuctionBasedMechanism
}

func newFixture(cfg AuctionConfig, handlers map[string]BidHandler) *fixture {
	tr := NewInProcTransport()
	var agents []AgentDescriptor
	for _, id := range sortedKeys(handlers) {
		tr.Register(id, handlers[id])
		agents = append(agents, AgentDescriptor{ID: id, Capabilities: []string{"pump"}})
	}
	sa := NewSealedBidAuctioneer(tr, cfg)
	return &fixture{tr: tr, sa: sa, mech: NewAuctionBasedMechanism(sa, agents...)}
}

func sortedKeys(m map[string]BidHandler) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}

func task(id string) *Task {
	return &Task{ID: id, Requirements: TaskRequirements{Capabilities: []string{"pump"}}}
}

func winnerOf(t *testing.T, res *CoordinationResult) string {
	t.Helper()
	if res.Status != "awarded" || len(res.Agreements) != 1 {
		t.Fatalf("expected awarded, got status=%s msg=%s", res.Status, res.Message)
	}
	return res.Agreements[0].Participants[0]
}

// S1. Все отвечают — выигрывает минимальная ставка.
func TestAuction_AllRespond(t *testing.T) {
	f := newFixture(AuctionConfig{}, map[string]BidHandler{
		"a1": fixedBid(30, 0.9), "a2": fixedBid(10, 0.5), "a3": fixedBid(20, 0.7), "a4": fixedBid(40, 0.9),
	})
	res, err := f.mech.Coordinate(context.Background(), task("t1"))
	if err != nil {
		t.Fatal(err)
	}
	if w := winnerOf(t, res); w != "a2" {
		t.Fatalf("winner=%s, want a2", w)
	}
	if res.Metrics.ProposalsReceived != 4 || res.Metrics.TotalCost != 10 {
		t.Fatalf("metrics %+v", res.Metrics)
	}
	if res.Metrics.Duration > 50*time.Millisecond {
		t.Fatalf("all fast participants, but took %v", res.Metrics.Duration)
	}
}

// S2. Один молчит — тендер закрывается по дедлайну ставки с пришедшими ставками.
func TestAuction_OneSilent(t *testing.T) {
	f := newFixture(AuctionConfig{}, map[string]BidHandler{
		"a1": fixedBid(30, 0), "a2": silent(), "a3": fixedBid(20, 0), "a4": fixedBid(25, 0),
	})
	res, err := f.mech.Coordinate(context.Background(), task("t1"))
	if err != nil {
		t.Fatal(err)
	}
	if w := winnerOf(t, res); w != "a3" {
		t.Fatalf("winner=%s", w)
	}
	d := res.Metrics.Duration
	if d < DefaultBidTimeout || d > DefaultTenderTimeout {
		t.Fatalf("duration %v, want in [%v, %v]", d, DefaultBidTimeout, DefaultTenderTimeout)
	}
	rep, _ := f.sa.Report(res.Message)
	if len(rep.Silent) != 1 || rep.Silent[0] != "a2" || len(rep.Bids) != 3 {
		t.Fatalf("report %+v", rep)
	}
}

// S3. Все молчат — тендер без победителя, корректный исход (без ошибки).
func TestAuction_AllSilent(t *testing.T) {
	f := newFixture(AuctionConfig{}, map[string]BidHandler{"a1": silent(), "a2": silent(), "a3": silent(), "a4": silent()})
	start := time.Now()
	res, err := f.mech.Coordinate(context.Background(), task("t1"))
	if err != nil {
		t.Fatalf("all silent must not be an error: %v", err)
	}
	if res.Status != "no_winner" || len(res.Agreements) != 0 {
		t.Fatalf("status=%s", res.Status)
	}
	if el := time.Since(start); el > DefaultTenderTimeout {
		t.Fatalf("took %v > tender deadline", el)
	}
}

// S4. Пустые ставки: участник обязан ответить хотя бы пустой ставкой.
func TestAuction_EmptyBids(t *testing.T) {
	t.Run("all_empty", func(t *testing.T) {
		f := newFixture(AuctionConfig{}, map[string]BidHandler{"a1": emptyBid(), "a2": emptyBid(), "a3": emptyBid(), "a4": emptyBid()})
		res, err := f.mech.Coordinate(context.Background(), task("t1"))
		if err != nil || res.Status != "no_winner" {
			t.Fatalf("status=%s err=%v", res.Status, err)
		}
		// все ответили (пусто) — ждать дедлайн не нужно
		if res.Metrics.Duration > 50*time.Millisecond {
			t.Fatalf("empty bids are answers, should not wait for deadline: %v", res.Metrics.Duration)
		}
	})
	t.Run("mixed", func(t *testing.T) {
		f := newFixture(AuctionConfig{}, map[string]BidHandler{"a1": emptyBid(), "a2": fixedBid(50, 0), "a3": emptyBid(), "a4": emptyBid()})
		res, err := f.mech.Coordinate(context.Background(), task("t1"))
		if err != nil || winnerOf(t, res) != "a2" {
			t.Fatalf("err=%v", err)
		}
		rep, _ := f.sa.Report(res.Message)
		if len(rep.EmptyBids) != 3 || len(rep.Silent) != 0 {
			t.Fatalf("report %+v", rep)
		}
	})
}

// S5. Равные ставки — детерминированный выбор (качество, затем AgentID).
func TestAuction_EqualBids(t *testing.T) {
	f := newFixture(AuctionConfig{}, map[string]BidHandler{
		"a4": fixedBid(10, 0.5), "a3": fixedBid(10, 0.5), "a2": fixedBid(10, 0.5), "a1": fixedBid(10, 0.5),
	})
	for i := 0; i < 50; i++ {
		res, err := f.mech.Coordinate(context.Background(), task(fmt.Sprint("t", i)))
		if err != nil {
			t.Fatal(err)
		}
		if w := winnerOf(t, res); w != "a1" {
			t.Fatalf("iter %d: winner=%s, want a1", i, w)
		}
	}
	g := newFixture(AuctionConfig{}, map[string]BidHandler{"a1": fixedBid(10, 0.5), "a2": fixedBid(10, 0.9)})
	res, _ := g.mech.Coordinate(context.Background(), task("q"))
	if w := winnerOf(t, res); w != "a2" {
		t.Fatalf("equal amount: higher quality must win, got %s", w)
	}
}

// S6. Отмена контекста — быстрый выход с ошибкой, тендер отменён.
func TestAuction_ContextCancel(t *testing.T) {
	f := newFixture(AuctionConfig{}, map[string]BidHandler{"a1": silent(), "a2": silent()})
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(10*time.Millisecond, cancel)
	start := time.Now()
	res, err := f.mech.Coordinate(ctx, task("t1"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v", err)
	}
	if res.Status != "failed" {
		t.Fatalf("status=%s", res.Status)
	}
	if el := time.Since(start); el > 60*time.Millisecond {
		t.Fatalf("cancel took %v", el)
	}
	// отменённый до старта контекст
	if _, err := f.sa.StartAuction(ctx, task("t2"), []AgentDescriptor{{ID: "a1"}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("start with cancelled ctx: %v", err)
	}
}

// S7. Повторный AwardContract — ErrAlreadyAwarded, контракт не дублируется.
func TestAuction_RepeatedAward(t *testing.T) {
	var awards int32
	f := newFixture(AuctionConfig{OnAward: func(*Agreement) { atomic.AddInt32(&awards, 1) }},
		map[string]BidHandler{"a1": fixedBid(5, 0), "a2": fixedBid(7, 0)})
	ctx := context.Background()
	id, err := f.sa.StartAuction(ctx, task("t1"), []AgentDescriptor{{ID: "a1"}, {ID: "a2"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.sa.AwardContract(ctx, id, &Proposal{}); !errors.Is(err, ErrBidsNotCollected) {
		t.Fatalf("award before collect: %v", err)
	}
	bids, _ := f.sa.CollectBids(ctx, id)
	w, _ := f.sa.EvaluateBids(ctx, bids)
	if _, err := f.sa.AwardContract(ctx, id, w); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var dup int32
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := f.sa.AwardContract(ctx, id, w); errors.Is(err, ErrAlreadyAwarded) {
				atomic.AddInt32(&dup, 1)
			}
		}()
	}
	wg.Wait()
	if dup != 20 || atomic.LoadInt32(&awards) != 1 {
		t.Fatalf("dup=%d awards=%d", dup, awards)
	}
}

// S8. Гонка: параллельные тендеры (запускать с -race).
func TestAuction_ParallelTenders(t *testing.T) {
	f := newFixture(AuctionConfig{}, map[string]BidHandler{
		"a1": fixedBid(4, 0), "a2": fixedBid(3, 0), "a3": fixedBid(2, 0), "a4": fixedBid(1, 0),
	})
	const n = 200
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := f.mech.Coordinate(context.Background(), task(fmt.Sprint("t", i)))
			if err != nil {
				errs <- err
				return
			}
			if res.Status != "awarded" || res.Agreements[0].Participants[0] != "a4" || res.Agreements[0].TaskID != fmt.Sprint("t", i) {
				errs <- fmt.Errorf("tender %d: %+v", i, res)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	m, _ := f.mech.Metrics(context.Background())
	if m.TotalCoordinations != n || m.SuccessfulCoordinations != n || m.P99Latency == 0 {
		t.Fatalf("metrics %+v", m)
	}
}

// S9. Сквозной дедлайн тендера: контракт после дедлайна не заключается.
func TestAuction_TenderDeadline(t *testing.T) {
	f := newFixture(AuctionConfig{TenderTimeout: 30 * time.Millisecond, BidTimeout: 20 * time.Millisecond},
		map[string]BidHandler{"a1": fixedBid(1, 0)})
	ctx := context.Background()
	id, _ := f.sa.StartAuction(ctx, task("t1"), []AgentDescriptor{{ID: "a1"}})
	bids, _ := f.sa.CollectBids(ctx, id)
	w, _ := f.sa.EvaluateBids(ctx, bids)
	time.Sleep(40 * time.Millisecond)
	if _, err := f.sa.AwardContract(ctx, id, w); !errors.Is(err, ErrTenderDeadline) {
		t.Fatalf("err=%v", err)
	}
	if rep, _ := f.sa.Report(id); rep.Status != AuctionExpired {
		t.Fatalf("status=%s", rep.Status)
	}
	// дедлайн ставки не может быть позже дедлайна тендера
	g := newFixture(AuctionConfig{TenderTimeout: 40 * time.Millisecond, BidTimeout: time.Second}, map[string]BidHandler{"a1": silent()})
	start := time.Now()
	res, _ := g.mech.Coordinate(ctx, task("t2"))
	if el := time.Since(start); el > 80*time.Millisecond || res.Status != "no_winner" {
		t.Fatalf("bid deadline must be capped by tender deadline: %v %s", el, res.Status)
	}
}

// S10. Победитель не из этого тендера / пустая ставка — ErrInvalidWinner.
func TestAuction_InvalidWinner(t *testing.T) {
	f := newFixture(AuctionConfig{}, map[string]BidHandler{"a1": fixedBid(1, 0), "a2": emptyBid()})
	ctx := context.Background()
	id, _ := f.sa.StartAuction(ctx, task("t1"), []AgentDescriptor{{ID: "a1"}, {ID: "a2"}})
	_, _ = f.sa.CollectBids(ctx, id)
	if _, err := f.sa.AwardContract(ctx, id, &Proposal{ID: "x", AgentID: "zz"}); !errors.Is(err, ErrInvalidWinner) {
		t.Fatalf("err=%v", err)
	}
	if _, err := f.sa.AwardContract(ctx, "nope", nil); !errors.Is(err, ErrUnknownAuction) {
		t.Fatalf("err=%v", err)
	}
}

// S11. Ограничения задачи (MaxCost, MinQuality) отсекают ставки.
func TestAuction_TaskConstraints(t *testing.T) {
	f := newFixture(AuctionConfig{}, map[string]BidHandler{"a1": fixedBid(5, 0.2), "a2": fixedBid(50, 0.9), "a3": fixedBid(8, 0.8)})
	tk := task("t1")
	tk.Requirements.MaxCost = 10
	tk.Requirements.MinQuality = 0.5
	res, err := f.mech.Coordinate(context.Background(), tk)
	if err != nil || winnerOf(t, res) != "a3" {
		t.Fatalf("err=%v", err)
	}
	rep, _ := f.sa.Report(res.Message)
	if len(rep.Rejected) != 2 {
		t.Fatalf("rejected=%v", rep.Rejected)
	}
}

// S12. Отбор участников: возможности, статус offline, нет подходящих.
func TestAuction_Eligibility(t *testing.T) {
	tr := NewInProcTransport()
	tr.Register("a1", fixedBid(1, 0))
	tr.Register("a2", fixedBid(2, 0))
	tr.Register("a3", fixedBid(3, 0))
	sa := NewSealedBidAuctioneer(tr, AuctionConfig{})
	m := NewAuctionBasedMechanism(sa,
		AgentDescriptor{ID: "a1", Capabilities: []string{"pump"}, Status: "offline"},
		AgentDescriptor{ID: "a2", Capabilities: []string{"gas"}},
		AgentDescriptor{ID: "a3", Capabilities: []string{"pump", "gas"}},
	)
	res, err := m.Coordinate(context.Background(), task("t1"))
	if err != nil || winnerOf(t, res) != "a3" {
		t.Fatalf("err=%v", err)
	}
	tk := task("t2")
	tk.Requirements.Capabilities = []string{"compressor"}
	res, err = m.Coordinate(context.Background(), tk)
	if err != nil || res.Status != "no_winner" {
		t.Fatalf("no eligible: status=%s err=%v", res.Status, err)
	}
}

// S13. Участник ответил ошибкой — это не молчание; тендер решается без него.
func TestAuction_ParticipantError(t *testing.T) {
	f := newFixture(AuctionConfig{}, map[string]BidHandler{"a1": failing(), "a2": fixedBid(9, 0)})
	res, err := f.mech.Coordinate(context.Background(), task("t1"))
	if err != nil || winnerOf(t, res) != "a2" {
		t.Fatalf("err=%v", err)
	}
	if res.Metrics.Duration > 50*time.Millisecond {
		t.Fatalf("error is an answer, must not wait for deadline: %v", res.Metrics.Duration)
	}
	rep, _ := f.sa.Report(res.Message)
	if rep.Errors["a1"] == "" || len(rep.Silent) != 0 {
		t.Fatalf("report %+v", rep)
	}
}

// Ошибка, пришедшая в момент дедлайна ставки (таймаут на стороне участника),
// считается молчанием, а не ошибкой участника.
func TestAuction_ErrorAtDeadlineIsSilent(t *testing.T) {
	f := newFixture(AuctionConfig{TenderTimeout: 80 * time.Millisecond, BidTimeout: 30 * time.Millisecond},
		map[string]BidHandler{"a1": fixedBid(100, 0), "slow": func(ctx context.Context, req *BidRequest) (*Proposal, error) {
			time.Sleep(time.Until(req.Deadline))
			return nil, errors.New("remote: deadline exceeded")
		}})
	// Тест на реальных часах: если процесс простоял дольше дедлайнов (пауза
	// планировщика или ВМ), итерация не показательна и повторяется.
	stalls := 0
	for i := 0; i < 20; i++ {
		start := time.Now()
		res, err := f.mech.Coordinate(context.Background(), task(fmt.Sprintf("t%d-%d", i, stalls)))
		if time.Since(start) > 60*time.Millisecond && stalls < 5 {
			stalls++
			i--
			continue
		}
		if err != nil || winnerOf(t, res) != "a1" {
			t.Fatalf("err=%v", err)
		}
		rep, _ := f.sa.Report(res.Message)
		if len(rep.Errors) != 0 || len(rep.Silent) != 1 || rep.Silent[0] != "slow" {
			t.Fatalf("report %+v", rep)
		}
	}
}

// S14. Опоздавший ответ (после дедлайна ставки) не учитывается.
func TestAuction_LateBidIgnored(t *testing.T) {
	f := newFixture(AuctionConfig{TenderTimeout: 80 * time.Millisecond, BidTimeout: 30 * time.Millisecond},
		map[string]BidHandler{"a1": fixedBid(100, 0), "late": func(ctx context.Context, req *BidRequest) (*Proposal, error) {
			time.Sleep(50 * time.Millisecond) // игнорирует ctx и отвечает поздно
			return &Proposal{ID: "late", Bid: Bid{Amount: 1}}, nil
		}})
	res, err := f.mech.Coordinate(context.Background(), task("t1"))
	if err != nil || winnerOf(t, res) != "a1" {
		t.Fatalf("late bid won? err=%v", err)
	}
}

// S15. Настраиваемые дедлайны и критерий через Initialize.
func TestAuction_ConfigurableDeadlinesAndCriterion(t *testing.T) {
	f := newFixture(AuctionConfig{}, map[string]BidHandler{"a1": fixedBid(1, 0.1), "a2": fixedBid(9, 0.9), "s": silent()})
	err := f.mech.Initialize(context.Background(), MechanismConfig{
		Type:       "auction",
		Timeout:    300 * time.Millisecond,
		Parameters: map[string]interface{}{"bid_timeout": "40ms", "criterion": "max_quality"},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := f.sa.Config()
	if cfg.TenderTimeout != 300*time.Millisecond || cfg.BidTimeout != 40*time.Millisecond {
		t.Fatalf("cfg %+v", cfg)
	}
	res, err := f.mech.Coordinate(context.Background(), task("t1"))
	if err != nil || winnerOf(t, res) != "a2" {
		t.Fatalf("err=%v", err)
	}
	if d := res.Metrics.Duration; d < 40*time.Millisecond || d > 90*time.Millisecond {
		t.Fatalf("duration %v with bid_timeout 40ms", d)
	}
	if err := f.mech.Initialize(context.Background(), MechanismConfig{Parameters: map[string]interface{}{"criterion": "bogus"}}); err == nil {
		t.Fatal("bogus criterion accepted")
	}
	if err := f.mech.Initialize(context.Background(), MechanismConfig{Type: "voting"}); err == nil {
		t.Fatal("wrong type accepted")
	}
}

// Дополнительно: AllocateTasks с учётом MaxLoad.
func TestAuction_AllocateTasks(t *testing.T) {
	tr := NewInProcTransport()
	tr.Register("cheap", fixedBid(1, 0))
	tr.Register("dear", fixedBid(5, 0))
	sa := NewSealedBidAuctioneer(tr, AuctionConfig{})
	m := NewAuctionBasedMechanism(sa)
	agents := []AgentDescriptor{
		{ID: "cheap", Capabilities: []string{"pump"}, MaxLoad: 2},
		{ID: "dear", Capabilities: []string{"pump"}},
	}
	var tasks []*Task
	for i := 0; i < 4; i++ {
		tasks = append(tasks, task(fmt.Sprint("t", i)))
	}
	plan, err := m.AllocateTasks(context.Background(), tasks, agents)
	if err != nil {
		t.Fatal(err)
	}
	if plan.LoadBalancing["cheap"] != 2 || plan.LoadBalancing["dear"] != 2 || plan.Metrics.TasksAllocated != 4 || plan.TotalCost != 12 {
		t.Fatalf("plan %+v", plan)
	}
}

func TestAuction_NotSupportedAndType(t *testing.T) {
	m := NewAuctionBasedMechanism(NewSealedBidAuctioneer(NewInProcTransport(), AuctionConfig{}))
	if _, err := m.Negotiate(context.Background(), &Proposal{}); !errors.Is(err, ErrNotSupported) {
		t.Fatal(err)
	}
	if _, err := m.ResolveConflict(context.Background(), &Conflict{}); !errors.Is(err, ErrNotSupported) {
		t.Fatal(err)
	}
	if m.Type() != "auction" {
		t.Fatal(m.Type())
	}
}

func TestAuction_SweepClosed(t *testing.T) {
	f := newFixture(AuctionConfig{RetainClosed: 20 * time.Millisecond}, map[string]BidHandler{"a1": fixedBid(1, 0)})
	for i := 0; i < 10; i++ {
		_, _ = f.mech.Coordinate(context.Background(), task(fmt.Sprint(i)))
	}
	time.Sleep(30 * time.Millisecond)
	_, _ = f.mech.Coordinate(context.Background(), task("last"))
	if n := f.sa.Len(); n > 2 {
		t.Fatalf("closed auctions not swept: %d", n)
	}
}

// ---- транспорт B: gRPC loopback ----

func startGRPC(t testing.TB, handlers map[string]BidHandler) (*GRPCTransport, []AgentDescriptor, func()) {
	t.Helper()
	tr := NewGRPCTransport()
	var servers []*BidderServer
	var agents []AgentDescriptor
	for _, id := range sortedKeys(handlers) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := NewBidderServer()
		srv.Register(id, handlers[id])
		go func() { _ = srv.Serve(lis) }()
		servers = append(servers, srv)
		if err := tr.AddParticipant(id, lis.Addr().String()); err != nil {
			t.Fatal(err)
		}
		agents = append(agents, AgentDescriptor{ID: id, Capabilities: []string{"pump"}})
	}
	return tr, agents, func() {
		_ = tr.Close()
		for _, s := range servers {
			s.Stop()
		}
	}
}

func TestAuction_GRPC(t *testing.T) {
	tr, agents, stop := startGRPC(t, map[string]BidHandler{
		"a1": fixedBid(30, 0), "a2": silent(), "a3": fixedBid(20, 0), "a4": emptyBid(),
	})
	defer stop()
	sa := NewSealedBidAuctioneer(tr, AuctionConfig{})
	m := NewAuctionBasedMechanism(sa, agents...)
	// прогрев соединений
	_, _ = m.Coordinate(context.Background(), task("warm"))
	res, err := m.Coordinate(context.Background(), task("t1"))
	if err != nil || winnerOf(t, res) != "a3" {
		t.Fatalf("err=%v", err)
	}
	rep, _ := sa.Report(res.Message)
	if len(rep.Silent) != 1 || rep.Silent[0] != "a2" || len(rep.EmptyBids) != 1 || len(rep.Errors) != 0 {
		t.Fatalf("report %+v", rep)
	}
	if d := res.Metrics.Duration; d < DefaultBidTimeout || d > DefaultTenderTimeout {
		t.Fatalf("duration %v", d)
	}
	// все быстрые
	tr2, agents2, stop2 := startGRPC(t, map[string]BidHandler{"b1": fixedBid(3, 0), "b2": fixedBid(1, 0), "b3": fixedBid(2, 0), "b4": fixedBid(4, 0)})
	defer stop2()
	m2 := NewAuctionBasedMechanism(NewSealedBidAuctioneer(tr2, AuctionConfig{}), agents2...)
	_, _ = m2.Coordinate(context.Background(), task("warm"))
	res, err = m2.Coordinate(context.Background(), task("t2"))
	if err != nil || winnerOf(t, res) != "b2" || res.Metrics.Duration > 50*time.Millisecond {
		t.Fatalf("err=%v dur=%v", err, res.Metrics.Duration)
	}
}

// ---- go test -bench ----

func benchInProc(b *testing.B, handlers map[string]BidHandler) {
	f := newFixture(AuctionConfig{}, handlers)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := f.mech.Coordinate(context.Background(), task("t")); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAuctionInProc4Fast(b *testing.B) {
	benchInProc(b, map[string]BidHandler{"a1": fixedBid(4, 0), "a2": fixedBid(3, 0), "a3": fixedBid(2, 0), "a4": fixedBid(1, 0)})
}

func BenchmarkAuctionGRPC4Fast(b *testing.B) {
	tr, agents, stop := startGRPC(b, map[string]BidHandler{"a1": fixedBid(4, 0), "a2": fixedBid(3, 0), "a3": fixedBid(2, 0), "a4": fixedBid(1, 0)})
	defer stop()
	m := NewAuctionBasedMechanism(NewSealedBidAuctioneer(tr, AuctionConfig{}), agents...)
	_, _ = m.Coordinate(context.Background(), task("warm"))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := m.Coordinate(context.Background(), task("t")); err != nil {
			b.Fatal(err)
		}
	}
}
