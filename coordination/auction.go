package coordination

// МАИФ: реализация аукциона (интерфейс Auctioneer).
//
// Протокол (закрытый аукцион первой цены, одна ставка на участника):
//
//	StartAuction  — регистрирует тендер и рассылает запрос ставки всем
//	                участникам через BidTransport (параллельно, не блокируя);
//	CollectBids   — ждёт, пока ответят все участники, либо до дедлайна
//	                ставки, либо до сквозного дедлайна тендера — что раньше;
//	                молчащий участник тендер не блокирует;
//	EvaluateBids  — выбирает лучшую ставку по критерию (по умолчанию —
//	                минимальная Bid.Amount); пустые ставки не участвуют;
//	AwardContract — фиксирует победителя (Agreement); повторный вызов —
//	                ErrAlreadyAwarded; после сквозного дедлайна —
//	                ErrTenderDeadline.
//
// v3.2 — полный цикл (award.go): после AwardContract механизм отправляет
// победителю задачу (AwardNotifier транспорта) и ждёт подтверждения приёма
// не дольше AckTimeout и в пределах сквозного дедлайна FullCycleTimeout.
// Молчание победителя — присуждение следующему по ставке (AwardFallback).
//
// Правила тендера: участник обязан ответить, в том
// числе пустой ставкой (Proposal.Empty); тендер закрывается по сквозному
// дедлайну с теми ставками, что пришли; дедлайны настраиваемые, по
// умолчанию тендер 150 мс, ставка 100 мс.

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Значения по умолчанию.
const (
	DefaultTenderTimeout = 150 * time.Millisecond
	DefaultBidTimeout    = 100 * time.Millisecond
	DefaultRetainClosed  = time.Minute
)

// Ошибки координации.
var (
	ErrNotSupported       = errors.New("coordination: operation not supported by this mechanism")
	ErrUnknownAuction     = errors.New("coordination: unknown auction")
	ErrUnknownParticipant = errors.New("coordination: unknown participant")
	ErrNoParticipants     = errors.New("coordination: no eligible participants")
	ErrNoBids             = errors.New("coordination: no valid bids")
	ErrBidsNotCollected   = errors.New("coordination: bids not collected yet")
	ErrAlreadyAwarded     = errors.New("coordination: contract already awarded")
	ErrAuctionClosed      = errors.New("coordination: auction is closed")
	ErrInvalidWinner      = errors.New("coordination: winner is not a valid bid of this auction")
	ErrTenderDeadline     = errors.New("coordination: tender deadline exceeded")
)

// Статусы аукциона.
const (
	AuctionOpen      = "open"
	AuctionCollected = "collected"
	AuctionAwarded   = "awarded"
	AuctionNoWinner  = "no_winner"
	AuctionExpired   = "expired"
	AuctionCancelled = "cancelled"
	// AuctionUnconfirmed — победитель(и) не подтвердили приём задачи до
	// сквозного дедлайна полного цикла; тендер закрыт без исполнителя.
	AuctionUnconfirmed = "award_unconfirmed"
)

// BidRequest — запрос ставки (call for bids) одному участнику.
type BidRequest struct {
	AuctionID string
	AgentID   string    // адресат
	Task      *Task     // предмет тендера
	Deadline  time.Time // дедлайн ответа
}

// BidHandler — логика участника: вернуть предложение или nil
// (= пустая ставка). Ошибка считается ответом «ошибка», не молчанием.
type BidHandler func(ctx context.Context, req *BidRequest) (*Proposal, error)

// BidTransport доставляет запрос ставки участнику и возвращает ответ.
// Реализации: InProcTransport (каналы), GRPCTransport (gRPC unary).
type BidTransport interface {
	RequestBid(ctx context.Context, req *BidRequest) (*Proposal, error)
}

// BidCriterion — true, если a лучше b.
type BidCriterion func(a, b *Proposal) bool

// MinAmount — лучше меньшая Bid.Amount (критерий по умолчанию).
func MinAmount(a, b *Proposal) bool { return a.Bid.Amount < b.Bid.Amount }

// MaxQuality — лучше больший QualityEstimate.
func MaxQuality(a, b *Proposal) bool { return a.QualityEstimate > b.QualityEstimate }

// MinDuration — лучше меньший EstimatedDuration.
func MinDuration(a, b *Proposal) bool { return a.EstimatedDuration < b.EstimatedDuration }

// CriterionByName возвращает критерий по имени
// ("min_amount"|"cost", "max_quality"|"quality", "min_duration"|"speed").
func CriterionByName(name string) (BidCriterion, error) {
	switch name {
	case "", "min_amount", "cost":
		return MinAmount, nil
	case "max_quality", "quality":
		return MaxQuality, nil
	case "min_duration", "speed":
		return MinDuration, nil
	}
	return nil, fmt.Errorf("unknown bid criterion %q", name)
}

// AuctionConfig — параметры аукциониста.
type AuctionConfig struct {
	// TenderTimeout — сквозной дедлайн тендера (объявление → победитель).
	TenderTimeout time.Duration
	// BidTimeout — дедлайн ответа участника (от объявления).
	BidTimeout time.Duration
	// Criterion — критерий выбора (по умолчанию MinAmount).
	Criterion BidCriterion
	// RetainClosed — сколько хранить закрытые тендеры (для идемпотентности
	// AwardContract и отчётов).
	RetainClosed time.Duration
	// OnAward — необязательный обработчик заключённого контракта
	// (вызывается синхронно после фиксации, вне блокировок; при
	// переприсуждении — для каждого нового победителя).
	OnAward func(*Agreement)

	// v3.2 — полный цикл (см. award.go).
	// AckTimeout — дедлайн подтверждения приёма задачи победителем на одну
	// попытку. 0 — шаг уведомления не выполняется (поведение v3).
	AckTimeout time.Duration
	// FullCycleTimeout — сквозной дедлайн полного цикла «объявление →
	// победитель подтвердил приём». 0 при AckTimeout > 0 —
	// DefaultFullCycleTimeout.
	FullCycleTimeout time.Duration
	// AwardFallback — что делать, если победитель не подтвердил приём:
	// FallbackNextBest (по умолчанию) или FallbackNoWinner.
	AwardFallback string
}

func (c AuctionConfig) withDefaults() AuctionConfig {
	if c.TenderTimeout <= 0 {
		c.TenderTimeout = DefaultTenderTimeout
	}
	if c.BidTimeout <= 0 {
		c.BidTimeout = DefaultBidTimeout
	}
	if c.Criterion == nil {
		c.Criterion = MinAmount
	}
	if c.RetainClosed <= 0 {
		c.RetainClosed = DefaultRetainClosed
	}
	if c.AckTimeout > 0 && c.FullCycleTimeout <= 0 {
		c.FullCycleTimeout = DefaultFullCycleTimeout
	}
	if c.AwardFallback == "" {
		c.AwardFallback = FallbackNextBest
	}
	return c
}

// AuctionReport — итог тендера для протокола и тестов.
type AuctionReport struct {
	AuctionID    string
	TaskID       string
	Status       string
	Participants []string
	Bids         []string          // ответили ставкой (прошли ограничения)
	EmptyBids    []string          // ответили пустой ставкой
	Rejected     []string          // ставка отклонена ограничениями задачи
	Silent       []string          // не ответили до дедлайна
	Errors       map[string]string // ответили ошибкой
	Winner       string
	Agreement    *Agreement
	StartedAt    time.Time
	CollectedAt  time.Time
	ClosedAt     time.Time
	// v3.2 — полный цикл.
	FirstAwardAt time.Time // первый выбор победителя (точка окончания v3)
	AckedAt      time.Time // победитель подтвердил приём (полный цикл)
	Declined     []string  // победители, не подтвердившие приём (по порядку)
}

type auction struct {
	id             string
	task           *Task
	participants   []string
	startedAt      time.Time
	bidDeadline    time.Time
	tenderDeadline time.Time
	cancel         context.CancelFunc

	mu          sync.Mutex
	responses   map[string]*Proposal
	errs        map[string]error
	pending     int
	allDone     chan struct{}
	collected   bool
	collectedAt time.Time
	snapshot    []*Proposal
	rejected    []string
	status      string
	agreement   *Agreement
	closedAt    time.Time
	// v3.2
	firstAwardAt time.Time
	ackedAt      time.Time
	declined     []string
}

// SealedBidAuctioneer — реализация Auctioneer (закрытый аукцион).
type SealedBidAuctioneer struct {
	transport BidTransport

	cfgMu sync.RWMutex
	cfg   AuctionConfig

	mu        sync.RWMutex
	auctions  map[string]*auction
	lastSweep time.Time
}

// NewSealedBidAuctioneer создаёт аукциониста поверх транспорта.
func NewSealedBidAuctioneer(transport BidTransport, cfg AuctionConfig) *SealedBidAuctioneer {
	return &SealedBidAuctioneer{
		transport: transport,
		cfg:       cfg.withDefaults(),
		auctions:  make(map[string]*auction),
		lastSweep: time.Now(),
	}
}

// Config возвращает текущие параметры.
func (sa *SealedBidAuctioneer) Config() AuctionConfig {
	sa.cfgMu.RLock()
	defer sa.cfgMu.RUnlock()
	return sa.cfg
}

// SetConfig меняет параметры (для новых тендеров).
func (sa *SealedBidAuctioneer) SetConfig(cfg AuctionConfig) {
	sa.cfgMu.Lock()
	sa.cfg = cfg.withDefaults()
	sa.cfgMu.Unlock()
}

// StartAuction объявляет тендер и рассылает запросы ставок. Не блокирует.
func (sa *SealedBidAuctioneer) StartAuction(ctx context.Context, task *Task, agents []AgentDescriptor) (string, error) {
	if task == nil {
		return "", fmt.Errorf("coordination: nil task")
	}
	if len(agents) == 0 {
		return "", ErrNoParticipants
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	cfg := sa.Config()
	now := time.Now()
	a := &auction{
		id:             uuid.NewString(),
		task:           task,
		startedAt:      now,
		tenderDeadline: now.Add(cfg.TenderTimeout),
		bidDeadline:    now.Add(cfg.BidTimeout),
		responses:      make(map[string]*Proposal, len(agents)),
		errs:           make(map[string]error),
		allDone:        make(chan struct{}),
		status:         AuctionOpen,
	}
	if a.bidDeadline.After(a.tenderDeadline) {
		a.bidDeadline = a.tenderDeadline
	}
	seen := make(map[string]bool, len(agents))
	for _, ag := range agents {
		if ag.ID == "" || seen[ag.ID] {
			continue
		}
		seen[ag.ID] = true
		a.participants = append(a.participants, ag.ID)
	}
	if len(a.participants) == 0 {
		return "", ErrNoParticipants
	}
	a.pending = len(a.participants)

	bidCtx, cancel := context.WithDeadline(ctx, a.bidDeadline)
	a.cancel = cancel

	sa.mu.Lock()
	sa.auctions[a.id] = a
	sa.sweepLocked(now, cfg.RetainClosed)
	sa.mu.Unlock()

	for _, agentID := range a.participants {
		req := &BidRequest{AuctionID: a.id, AgentID: agentID, Task: task, Deadline: a.bidDeadline}
		go func(req *BidRequest) {
			p, err := sa.transport.RequestBid(bidCtx, req)
			a.record(req.AgentID, p, err)
		}(req)
	}
	return a.id, nil
}

// record фиксирует ответ участника (поздние ответы отбрасываются).
func (a *auction) record(agentID string, p *Proposal, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.collected {
		return // сбор закрыт — ответ опоздал
	}
	if _, dup := a.responses[agentID]; dup {
		return
	}
	if _, dup := a.errs[agentID]; dup {
		return
	}
	// Ответ после дедлайна ставки — молчание, даже если это ошибка: участник
	// или транспорт могли сообщить о своём таймауте в тот же момент.
	if !time.Now().Before(a.bidDeadline) {
		err = context.DeadlineExceeded
	}
	if err != nil {
		a.errs[agentID] = err
	} else {
		if p == nil {
			p = &Proposal{Empty: true}
		} else {
			cp := *p // участник мог вернуть общий объект — не мутируем его
			p = &cp
		}
		p.AgentID = agentID // адресат запроса, не то, что прислали
		if p.TaskID == "" {
			p.TaskID = a.task.ID
		}
		if p.Timestamp.IsZero() {
			p.Timestamp = time.Now()
		}
		a.responses[agentID] = p
	}
	a.pending--
	if a.pending == 0 {
		close(a.allDone)
	}
}

func (sa *SealedBidAuctioneer) get(id string) (*auction, error) {
	sa.mu.RLock()
	a, ok := sa.auctions[id]
	sa.mu.RUnlock()
	if !ok {
		return nil, ErrUnknownAuction
	}
	return a, nil
}

// CollectBids ждёт ответы до первого из событий: ответили все; дедлайн
// ставки; ctx отменён. Возвращает все полученные ответы, включая пустые
// ставки (Proposal.Empty). Повторный вызов возвращает тот же набор.
func (sa *SealedBidAuctioneer) CollectBids(ctx context.Context, auctionID string) ([]*Proposal, error) {
	a, err := sa.get(auctionID)
	if err != nil {
		return nil, err
	}

	a.mu.Lock()
	if a.collected {
		out := append([]*Proposal(nil), a.snapshot...)
		a.mu.Unlock()
		return out, nil
	}
	a.mu.Unlock()

	timer := time.NewTimer(time.Until(a.bidDeadline))
	defer timer.Stop()
	var ctxErr error
	select {
	case <-a.allDone:
	case <-timer.C:
	case <-ctx.Done():
		ctxErr = ctx.Err()
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.collected {
		a.collected = true
		a.collectedAt = time.Now()
		a.cancel() // молчащим участникам — отмена запроса
		for _, id := range a.participants {
			p, ok := a.responses[id]
			if !ok {
				continue
			}
			if !p.Empty && !a.task.acceptable(p) {
				a.rejected = append(a.rejected, id)
				continue
			}
			a.snapshot = append(a.snapshot, p)
		}
		if ctxErr != nil {
			a.status = AuctionCancelled
			a.closedAt = a.collectedAt
		} else {
			a.status = AuctionCollected
		}
	}
	if ctxErr != nil {
		return nil, ctxErr
	}
	return append([]*Proposal(nil), a.snapshot...), nil
}

// acceptable — ограничения задачи (MaxCost, MinQuality).
func (t *Task) acceptable(p *Proposal) bool {
	if t.Requirements.MaxCost > 0 && p.Bid.Amount > t.Requirements.MaxCost {
		return false
	}
	if t.Requirements.MinQuality > 0 && p.QualityEstimate < t.Requirements.MinQuality {
		return false
	}
	return true
}

// EvaluateBids выбирает лучшую ставку. Пустые и истёкшие ставки
// пропускаются. При равенстве по критерию — больший QualityEstimate,
// затем меньший AgentID (детерминированно, не зависит от порядка прихода).
func (sa *SealedBidAuctioneer) EvaluateBids(ctx context.Context, bids []*Proposal) (*Proposal, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	better := sa.Config().Criterion
	now := time.Now()
	var best *Proposal
	for _, p := range bids {
		if p == nil || p.Empty {
			continue
		}
		if !p.ExpiresAt.IsZero() && now.After(p.ExpiresAt) {
			continue
		}
		if best == nil || better(p, best) ||
			(!better(best, p) && (p.QualityEstimate > best.QualityEstimate ||
				(p.QualityEstimate == best.QualityEstimate && p.AgentID < best.AgentID))) {
			best = p
		}
	}
	if best == nil {
		return nil, ErrNoBids
	}
	return best, nil
}

// AwardContract фиксирует итог. winner == nil — закрыть тендер без
// победителя (статус no_winner, возвращается ErrNoBids).
func (sa *SealedBidAuctioneer) AwardContract(ctx context.Context, auctionID string, winner *Proposal) (*Agreement, error) {
	a, err := sa.get(auctionID)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	switch a.status {
	case AuctionAwarded:
		a.mu.Unlock()
		return nil, ErrAlreadyAwarded
	case AuctionNoWinner, AuctionExpired, AuctionCancelled:
		a.mu.Unlock()
		return nil, ErrAuctionClosed
	}
	if !a.collected {
		a.mu.Unlock()
		return nil, ErrBidsNotCollected
	}
	now := time.Now()
	if err := ctx.Err(); err != nil {
		a.status, a.closedAt = AuctionCancelled, now
		a.mu.Unlock()
		return nil, err
	}
	if winner == nil {
		a.status, a.closedAt = AuctionNoWinner, now
		a.mu.Unlock()
		return nil, ErrNoBids
	}
	valid := false
	for _, p := range a.snapshot {
		if p == winner || (!p.Empty && p.AgentID == winner.AgentID && p.ID == winner.ID) {
			valid = true
			winner = p
			break
		}
	}
	if !valid || winner.Empty {
		a.mu.Unlock()
		return nil, ErrInvalidWinner
	}
	if now.After(a.tenderDeadline) {
		a.status, a.closedAt = AuctionExpired, now
		a.mu.Unlock()
		return nil, ErrTenderDeadline
	}
	bid := winner.Bid
	ag := &Agreement{
		ID:           uuid.NewString(),
		TaskID:       a.task.ID,
		Participants: []string{winner.AgentID},
		Terms: map[string]interface{}{
			"auction_id":         a.id,
			"amount":             bid.Amount,
			"currency":           bid.Currency,
			"estimated_duration": winner.EstimatedDuration,
			"quality_estimate":   winner.QualityEstimate,
		},
		WinningBid: &bid,
		StartTime:  now,
		Deadline:   a.task.Deadline,
		SignedAt:   now,
		Status:     AuctionAwarded,
	}
	a.status, a.agreement, a.closedAt = AuctionAwarded, ag, now
	if a.firstAwardAt.IsZero() {
		a.firstAwardAt = now
	}
	a.mu.Unlock()

	if cb := sa.Config().OnAward; cb != nil {
		cb(ag)
	}
	return ag, nil
}

// Report возвращает протокол тендера.
func (sa *SealedBidAuctioneer) Report(auctionID string) (*AuctionReport, error) {
	a, err := sa.get(auctionID)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	r := &AuctionReport{
		AuctionID:    a.id,
		TaskID:       a.task.ID,
		Status:       a.status,
		Participants: append([]string(nil), a.participants...),
		Rejected:     append([]string(nil), a.rejected...),
		Errors:       map[string]string{},
		Agreement:    a.agreement,
		StartedAt:    a.startedAt,
		CollectedAt:  a.collectedAt,
		ClosedAt:     a.closedAt,
		FirstAwardAt: a.firstAwardAt,
		AckedAt:      a.ackedAt,
		Declined:     append([]string(nil), a.declined...),
	}
	rejected := map[string]bool{}
	for _, id := range a.rejected {
		rejected[id] = true
	}
	for _, id := range a.participants {
		if p, ok := a.responses[id]; ok {
			switch {
			case p.Empty:
				r.EmptyBids = append(r.EmptyBids, id)
			case !rejected[id]:
				r.Bids = append(r.Bids, id)
			}
			continue
		}
		if e, ok := a.errs[id]; ok {
			if errors.Is(e, context.DeadlineExceeded) || errors.Is(e, context.Canceled) {
				r.Silent = append(r.Silent, id)
			} else {
				r.Errors[id] = e.Error()
			}
			continue
		}
		r.Silent = append(r.Silent, id) // не ответил к моменту сбора
	}
	if a.agreement != nil && a.status != AuctionUnconfirmed {
		r.Winner = a.agreement.Participants[0]
	}
	return r, nil
}

// sweepLocked удаляет закрытые тендеры старше retain (sa.mu захвачен).
func (sa *SealedBidAuctioneer) sweepLocked(now time.Time, retain time.Duration) {
	if now.Sub(sa.lastSweep) < retain/2 {
		return
	}
	sa.lastSweep = now
	for id, a := range sa.auctions {
		a.mu.Lock()
		closed := !a.closedAt.IsZero() && now.Sub(a.closedAt) > retain
		a.mu.Unlock()
		if closed {
			delete(sa.auctions, id)
		}
	}
}

// Len — число хранимых тендеров (для тестов и мониторинга).
func (sa *SealedBidAuctioneer) Len() int {
	sa.mu.RLock()
	defer sa.mu.RUnlock()
	return len(sa.auctions)
}

// latencyRing — кольцевой буфер последних длительностей (для перцентилей).
type latencyRing struct {
	mu   sync.Mutex
	buf  []time.Duration
	next int
	full bool
}

func newLatencyRing(n int) *latencyRing { return &latencyRing{buf: make([]time.Duration, n)} }

func (r *latencyRing) add(d time.Duration) {
	r.mu.Lock()
	r.buf[r.next] = d
	r.next++
	if r.next == len(r.buf) {
		r.next, r.full = 0, true
	}
	r.mu.Unlock()
}

// percentiles возвращает среднее, p95, p99.
func (r *latencyRing) percentiles() (avg, p95, p99 time.Duration) {
	r.mu.Lock()
	n := r.next
	if r.full {
		n = len(r.buf)
	}
	s := append([]time.Duration(nil), r.buf[:n]...)
	r.mu.Unlock()
	if len(s) == 0 {
		return 0, 0, 0
	}
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	var sum time.Duration
	for _, d := range s {
		sum += d
	}
	return sum / time.Duration(len(s)), Percentile(s, 0.95), Percentile(s, 0.99)
}

// Percentile — перцентиль (nearest-rank) отсортированного среза.
func Percentile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(q*float64(len(sorted))+0.999999) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
