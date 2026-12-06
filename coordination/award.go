package coordination

// МАИФ v3.2: полный цикл аукциона — победитель получает задачу и
// подтверждает приём.
//
// Точка окончания v3 — «выбран победитель» (AwardContract). Здесь — вторая:
// «победитель получил задачу и подтвердил приём». После AwardContract
// механизм вызывает AwardNotifier транспорта (A2A: сообщение maif.award →
// ответ maif.award_ack). Одна попытка ограничена AckTimeout, все попытки —
// сквозным дедлайном FullCycleTimeout от объявления тендера.
//
// Молчание или отказ победителя (выбрано и обосновано в REPORT_v3.2):
// по умолчанию задача присуждается следующему по ставке, пока остаётся
// время до сквозного дедлайна (FallbackNextBest): ставки уже собраны, и
// второй участник — лучший доступный исполнитель, а цена повторного
// тендера — ещё один полный сбор ставок. FallbackNoWinner — тендер сразу
// закрывается без исполнителя (статус award_unconfirmed).

import (
	"context"
	"errors"
	"sort"
	"time"
)

// Значения по умолчанию полного цикла (подбор — REPORT_v3.2, п.2):
//   - DefaultAckTimeout — дедлайн подтверждения на одну попытку: 30 мс
//     медленного подтверждения + запас; 20–30 мс не пропускают подтверждение
//     за 30 мс (S8), 80 мс оставляет мало времени следующему по ставке;
//   - DefaultFullCycleTimeout — договорные 200 мс минус 10 мс на задержку
//     запуска тендера и паузы планировщика: при 200 мс отдельные тендеры
//     заканчивались за 200 мс (203–240 мс), при 190 мс — ни одного.
const (
	DefaultAckTimeout       = 50 * time.Millisecond
	DefaultFullCycleTimeout = 190 * time.Millisecond
)

// Политики при неподтверждённом присуждении.
const (
	FallbackNextBest = "next_best"
	FallbackNoWinner = "no_winner"
)

// Ошибки полного цикла.
var (
	ErrAwardDeclined    = errors.New("coordination: winner declined the award")
	ErrAwardNotAcked    = errors.New("coordination: award not acknowledged before the full-cycle deadline")
	ErrNotAwarded       = errors.New("coordination: auction is not in awarded state")
	ErrAlreadyConfirmed = errors.New("coordination: award already confirmed")
)

// AwardNotice — задача победителю (присуждение контракта).
type AwardNotice struct {
	AuctionID string
	TaskID    string
	AgentID   string // адресат — победитель
	Agreement *Agreement
	Task      *Task
	Deadline  time.Time // дедлайн подтверждения приёма
}

// AwardHandler — логика участника на присуждение: nil — задача принята
// (подтверждение), ошибка — отказ (ErrAwardDeclined) или сбой.
type AwardHandler func(ctx context.Context, n *AwardNotice) error

// AwardNotifier — транспорт, умеющий доставить задачу победителю и
// дождаться подтверждения приёма (необязательное расширение BidTransport).
// Возврат nil — победитель подтвердил приём до дедлайна ctx.
type AwardNotifier interface {
	NotifyAward(ctx context.Context, n *AwardNotice) error
}

// ConfirmAward отмечает подтверждение приёма текущим победителем.
func (sa *SealedBidAuctioneer) ConfirmAward(auctionID string) error {
	a, err := sa.get(auctionID)
	if err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.status != AuctionAwarded {
		return ErrNotAwarded
	}
	if !a.ackedAt.IsZero() {
		return ErrAlreadyConfirmed
	}
	a.ackedAt = time.Now()
	if a.agreement != nil {
		a.agreement.Status = "confirmed"
	}
	return nil
}

// ranked — действительные ставки тендера в порядке выбора (лучшая первой),
// по тем же правилам, что EvaluateBids.
func (sa *SealedBidAuctioneer) ranked(a *auction) []*Proposal {
	better := sa.Config().Criterion
	now := time.Now()
	var out []*Proposal
	for _, p := range a.snapshot {
		if p == nil || p.Empty || (!p.ExpiresAt.IsZero() && now.After(p.ExpiresAt)) {
			continue
		}
		out = append(out, p)
	}
	sort.SliceStable(out, func(i, j int) bool {
		x, y := out[i], out[j]
		if better(x, y) {
			return true
		}
		if better(y, x) {
			return false
		}
		if x.QualityEstimate != y.QualityEstimate {
			return x.QualityEstimate > y.QualityEstimate
		}
		return x.AgentID < y.AgentID
	})
	return out
}

// NextBest — следующая по ставке заявка после текущего победителя и всех,
// кто не подтвердил приём; nil — заявок не осталось.
func (sa *SealedBidAuctioneer) NextBest(auctionID string) (*Proposal, error) {
	a, err := sa.get(auctionID)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	skip := map[string]bool{}
	for _, id := range a.declined {
		skip[id] = true
	}
	if a.agreement != nil {
		skip[a.agreement.Participants[0]] = true
	}
	for _, p := range sa.ranked(a) {
		if !skip[p.AgentID] {
			return p, nil
		}
	}
	return nil, nil
}

// ReassignAward — текущий победитель не подтвердил приём: он попадает в
// Declined, контракт присуждается next (действительная заявка этого
// тендера). Дедлайн тендера (TenderTimeout) здесь не проверяется — шаг идёт
// в пределах сквозного дедлайна полного цикла, который держит механизм.
func (sa *SealedBidAuctioneer) ReassignAward(ctx context.Context, auctionID string, next *Proposal) (*Agreement, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a, err := sa.get(auctionID)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	if a.status != AuctionAwarded {
		a.mu.Unlock()
		return nil, ErrNotAwarded
	}
	if !a.ackedAt.IsZero() {
		a.mu.Unlock()
		return nil, ErrAlreadyConfirmed
	}
	prev := a.agreement.Participants[0]
	var win *Proposal
	for _, p := range a.snapshot {
		if next != nil && !p.Empty && p.AgentID == next.AgentID && p.AgentID != prev {
			win = p
			break
		}
	}
	for _, id := range a.declined {
		if win != nil && id == win.AgentID {
			win = nil
		}
	}
	if win == nil {
		a.mu.Unlock()
		return nil, ErrInvalidWinner
	}
	now := time.Now()
	a.declined = append(a.declined, prev)
	a.agreement.Status = "declined"
	bid := win.Bid
	ag := &Agreement{
		ID:           a.agreement.ID + "-r" + itoa(len(a.declined)),
		TaskID:       a.task.ID,
		Participants: []string{win.AgentID},
		Terms: map[string]interface{}{
			"auction_id":         a.id,
			"amount":             bid.Amount,
			"currency":           bid.Currency,
			"estimated_duration": win.EstimatedDuration,
			"quality_estimate":   win.QualityEstimate,
			"reassigned_from":    prev,
		},
		WinningBid: &bid,
		StartTime:  now,
		Deadline:   a.task.Deadline,
		SignedAt:   now,
		Status:     AuctionAwarded,
	}
	a.agreement, a.closedAt = ag, now
	a.mu.Unlock()
	if cb := sa.Config().OnAward; cb != nil {
		cb(ag)
	}
	return ag, nil
}

// AbandonAward — никто из победителей не подтвердил приём: тендер
// закрывается без исполнителя (статус award_unconfirmed).
func (sa *SealedBidAuctioneer) AbandonAward(auctionID string) error {
	a, err := sa.get(auctionID)
	if err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.status != AuctionAwarded {
		return ErrNotAwarded
	}
	if !a.ackedAt.IsZero() {
		return ErrAlreadyConfirmed
	}
	if a.agreement != nil {
		a.declined = append(a.declined, a.agreement.Participants[0])
		a.agreement.Status = AuctionUnconfirmed
	}
	a.status, a.closedAt = AuctionUnconfirmed, time.Now()
	return nil
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

// confirmAward — шаг полного цикла в механизме: уведомить победителя,
// дождаться подтверждения; при молчании — следующий по ставке (или без
// победителя) в пределах сквозного дедлайна. Возвращает подтверждённый
// контракт либо ErrAwardNotAcked.
func confirmAward(ctx context.Context, sa *SealedBidAuctioneer, n AwardNotifier, auctionID string, task *Task, ag *Agreement) (*Agreement, error) {
	cfg := sa.Config()
	a, err := sa.get(auctionID)
	if err != nil {
		return nil, err
	}
	deadline := a.startedAt.Add(cfg.FullCycleTimeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			_ = sa.AbandonAward(auctionID)
			return nil, ErrAwardNotAcked
		}
		t := cfg.AckTimeout
		if t > remaining {
			t = remaining
		}
		actx, cancel := context.WithTimeout(ctx, t)
		dl, _ := actx.Deadline()
		err := n.NotifyAward(actx, &AwardNotice{AuctionID: auctionID, TaskID: task.ID, AgentID: ag.Participants[0], Agreement: ag, Task: task, Deadline: dl})
		cancel()
		if err == nil {
			if cerr := sa.ConfirmAward(auctionID); cerr != nil {
				return nil, cerr
			}
			return ag, nil
		}
		if ctx.Err() != nil {
			_ = sa.AbandonAward(auctionID)
			return nil, ctx.Err()
		}
		if cfg.AwardFallback == FallbackNoWinner {
			_ = sa.AbandonAward(auctionID)
			return nil, ErrAwardNotAcked
		}
		next, _ := sa.NextBest(auctionID)
		if next == nil || time.Until(deadline) <= 0 {
			_ = sa.AbandonAward(auctionID)
			return nil, ErrAwardNotAcked
		}
		if ag, err = sa.ReassignAward(ctx, auctionID, next); err != nil {
			_ = sa.AbandonAward(auctionID)
			return nil, err
		}
	}
}
