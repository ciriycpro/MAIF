package mcp

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestPrefetcher_TimerAndEvent(t *testing.T) {
	s, hs, _ := setup(t)
	c, err := Dial(context.Background(), hs.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var load atomic.Int64 // читается из горутины Prefetcher
	p := NewPrefetcher[BidOutput](c, ToolBidEstimate, func() any { return BidInput{TaskID: "pf", Load: int(load.Load()), BaseCost: 10} }, 50*time.Millisecond)
	defer p.Close()
	if err := p.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	v, age, err := p.Get()
	if err != nil || v.Amount != 10 || age > time.Second {
		t.Fatalf("first %+v %v %v", v, age, err)
	}
	time.Sleep(180 * time.Millisecond)
	if n := p.Refreshs.Load(); n < 3 {
		t.Fatalf("timer refreshes %d", n)
	}
	load.Store(5) // событие: изменилась загрузка → внеочередное обновление
	p.Refresh()
	deadline := time.Now().Add(time.Second)
	for {
		if v, _, _ := p.Get(); v.Amount == 15 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("event refresh not applied")
		}
		time.Sleep(5 * time.Millisecond)
	}
	before := s.Executions(ToolBidEstimate)
	for i := 0; i < 1000; i++ {
		_, _, _ = p.Get() // чтение из кеша — без сети
	}
	if after := s.Executions(ToolBidEstimate); after-before > 2 {
		t.Fatalf("Get must not call MCP: %d calls", after-before)
	}
}
