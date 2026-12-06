package coordination

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func ackOK() AwardHandler { return func(ctx context.Context, n *AwardNotice) error { return nil } }

func ackSilent() AwardHandler {
	return func(ctx context.Context, n *AwardNotice) error { <-ctx.Done(); return ctx.Err() }
}

func ackAfter(d time.Duration) AwardHandler {
	return func(ctx context.Context, n *AwardNotice) error {
		select {
		case <-time.After(d):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func fullCycleFixture(cfg AuctionConfig, bids map[string]BidHandler, acks map[string]AwardHandler) *fixture {
	f := newFixture(cfg, bids)
	for id, h := range acks {
		f.tr.RegisterAward(id, h)
	}
	return f
}

// Полный цикл: победитель подтверждает приём — тендер закрыт с подтверждённым контрактом.
func TestFullCycleWinnerAcks(t *testing.T) {
	f := fullCycleFixture(AuctionConfig{AckTimeout: 40 * time.Millisecond},
		map[string]BidHandler{"a": fixedBid(10, 0.9), "b": fixedBid(12, 0.9)}, map[string]AwardHandler{"a": ackOK()})
	res, err := f.mech.Coordinate(context.Background(), task("T1"))
	if err != nil || res.Status != "awarded" || res.Agreements[0].Participants[0] != "a" {
		t.Fatalf("res %+v err %v", res, err)
	}
	rep, _ := f.sa.Report(res.Message)
	if rep.AckedAt.IsZero() || rep.FirstAwardAt.IsZero() || rep.AckedAt.Before(rep.FirstAwardAt) || res.Agreements[0].Status != "confirmed" {
		t.Fatalf("report %+v", rep)
	}
}

// S7: победитель молчит на подтверждении — задача присуждается следующему по ставке.
func TestFullCycleSilentWinnerFallsBackToNext(t *testing.T) {
	var awards atomic.Int32
	f := fullCycleFixture(AuctionConfig{AckTimeout: 30 * time.Millisecond, OnAward: func(*Agreement) { awards.Add(1) }},
		map[string]BidHandler{"a": fixedBid(10, 0.9), "b": fixedBid(12, 0.9), "c": fixedBid(14, 0.9)},
		map[string]AwardHandler{"a": ackSilent(), "b": ackOK()})
	t0 := time.Now()
	res, err := f.mech.Coordinate(context.Background(), task("T1"))
	el := time.Since(t0)
	if err != nil || res.Status != "awarded" || res.Agreements[0].Participants[0] != "b" {
		t.Fatalf("res %+v err %v", res, err)
	}
	if el < 30*time.Millisecond || el > 120*time.Millisecond {
		t.Fatalf("cycle %v: want ≈ one ack timeout", el)
	}
	rep, _ := f.sa.Report(res.Message)
	if len(rep.Declined) != 1 || rep.Declined[0] != "a" || rep.Winner != "b" || awards.Load() != 2 {
		t.Fatalf("report %+v awards %d", rep, awards.Load())
	}
	if res.Metrics.TotalCost != 12 {
		t.Fatalf("cost %v, want the reassigned bid 12", res.Metrics.TotalCost)
	}
}

// Никто не подтверждает: тендер закрывается без исполнителя не позже сквозного дедлайна.
func TestFullCycleNobodyAcksWithinDeadline(t *testing.T) {
	f := fullCycleFixture(AuctionConfig{AckTimeout: 40 * time.Millisecond, FullCycleTimeout: 100 * time.Millisecond},
		map[string]BidHandler{"a": fixedBid(10, 0.9), "b": fixedBid(12, 0.9), "c": fixedBid(14, 0.9), "d": fixedBid(16, 0.9)},
		map[string]AwardHandler{"a": ackSilent(), "b": ackSilent(), "c": ackSilent(), "d": ackSilent()})
	t0 := time.Now()
	res, err := f.mech.Coordinate(context.Background(), task("T1"))
	el := time.Since(t0)
	if err != nil || res.Status != "no_winner" {
		t.Fatalf("res %+v err %v", res, err)
	}
	if el > 115*time.Millisecond {
		t.Fatalf("cycle %v exceeds the full-cycle deadline 100 ms", el)
	}
	rep, _ := f.sa.Report(res.Message)
	if rep.Status != AuctionUnconfirmed || rep.Winner != "" || len(rep.Declined) < 2 {
		t.Fatalf("report %+v", rep)
	}
}

// Политика «без победителя»: молчание победителя закрывает тендер сразу после одной попытки.
func TestFullCycleFallbackNoWinner(t *testing.T) {
	f := fullCycleFixture(AuctionConfig{AckTimeout: 20 * time.Millisecond, AwardFallback: FallbackNoWinner},
		map[string]BidHandler{"a": fixedBid(10, 0.9), "b": fixedBid(12, 0.9)}, map[string]AwardHandler{"a": ackSilent()})
	res, _ := f.mech.Coordinate(context.Background(), task("T1"))
	rep, _ := f.sa.Report(res.Message)
	if res.Status != "no_winner" || rep.Status != AuctionUnconfirmed || len(rep.Declined) != 1 {
		t.Fatalf("res %+v rep %+v", res, rep)
	}
}

// S8: один участник молчит (ставка), победитель подтверждает за 30 мс — ≈ 130 мс, в пределах 200.
func TestFullCycleSilentBidderSlowAck(t *testing.T) {
	f := fullCycleFixture(AuctionConfig{AckTimeout: 50 * time.Millisecond},
		map[string]BidHandler{"a": fixedBid(10, 0.9), "b": fixedBid(12, 0.9), "s": silent()},
		map[string]AwardHandler{"a": ackAfter(30 * time.Millisecond)})
	t0 := time.Now()
	res, err := f.mech.Coordinate(context.Background(), task("T1"))
	el := time.Since(t0)
	if err != nil || res.Status != "awarded" || res.Agreements[0].Participants[0] != "a" {
		t.Fatalf("res %+v err %v", res, err)
	}
	if el < 130*time.Millisecond || el > 200*time.Millisecond {
		t.Fatalf("cycle %v", el)
	}
}

// Без AckTimeout поведение v3: подтверждение не запрашивается.
func TestFullCycleOffKeepsV3(t *testing.T) {
	f := fullCycleFixture(AuctionConfig{}, map[string]BidHandler{"a": fixedBid(10, 0.9)}, map[string]AwardHandler{"a": ackSilent()})
	res, err := f.mech.Coordinate(context.Background(), task("T1"))
	if err != nil || res.Status != "awarded" {
		t.Fatalf("res %+v err %v", res, err)
	}
	rep, _ := f.sa.Report(res.Message)
	if !rep.AckedAt.IsZero() {
		t.Fatal("ack must not be requested when AckTimeout == 0")
	}
}

// Фильтр живости: мёртвый агент не получает запрос ставки; вернулся — снова участвует;
// все мертвы — тендер закрывается без победителя сразу, без ожидания дедлайна.
func TestLivenessFilter(t *testing.T) {
	var deadAsked atomic.Int32
	dead := func(ctx context.Context, req *BidRequest) (*Proposal, error) {
		deadAsked.Add(1)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	f := newFixture(AuctionConfig{}, map[string]BidHandler{"a": fixedBid(10, 0.9), "b": fixedBid(12, 0.9), "x": dead})
	var aliveX atomic.Bool
	f.mech.SetLiveness(func(id string) bool { return id != "x" || aliveX.Load() })
	t0 := time.Now()
	res, err := f.mech.Coordinate(context.Background(), task("T1"))
	if err != nil || res.Status != "awarded" || deadAsked.Load() != 0 {
		t.Fatalf("res %+v err %v asked %d", res, err, deadAsked.Load())
	}
	if el := time.Since(t0); el > 50*time.Millisecond {
		t.Fatalf("tender %v: dead agent must not hold it until the bid deadline", el)
	}
	aliveX.Store(true)
	_, _ = f.mech.Coordinate(context.Background(), task("T2"))
	if deadAsked.Load() != 1 {
		t.Fatalf("agent came back but was not asked (%d)", deadAsked.Load())
	}
	f.mech.SetLiveness(func(string) bool { return false })
	t0 = time.Now()
	res, err = f.mech.Coordinate(context.Background(), task("T3"))
	if err != nil || res.Status != "no_winner" || time.Since(t0) > 5*time.Millisecond {
		t.Fatalf("all dead: res %+v err %v in %v", res, err, time.Since(t0))
	}
}
