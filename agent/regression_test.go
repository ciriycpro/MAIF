package agent

// Регрессионные тесты BaseAgent.

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// performHealthCheck не блокируется, когда записывает проблему здоровья
// (простой больше 5 минут).
func TestRegression01_HealthCheckDeadlock(t *testing.T) {
	a, err := NewBaseAgent(AgentConfig{Type: "t"})
	if err != nil {
		t.Fatal(err)
	}
	a.lastActive = time.Now().Add(-6 * time.Minute) // подмена времени
	done := make(chan struct{})
	go func() {
		a.performHealthCheck(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("DEADLOCK: performHealthCheck did not return within 2s (healthMu re-locked in recordHealthIssue)")
	}
	h, _ := a.Health(context.Background())
	if h.Healthy || h.Status != "inactive" || len(h.Issues) != 1 {
		t.Fatalf("health=%+v", h)
	}
	// повторная проверка не размножает одну и ту же проблему
	a.performHealthCheck(context.Background())
	if h, _ := a.Health(context.Background()); len(h.Issues) != 1 {
		t.Fatalf("issues duplicated: %d", len(h.Issues))
	}
}

// HandleMessage и performHealthCheck не гонятся за lastActive (-race).
func TestRegression01b_LastActiveRace(t *testing.T) {
	a, _ := NewBaseAgent(AgentConfig{Type: "t"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := a.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_ = a.HandleMessage(ctx, &Message{ID: fmt.Sprint(i), Type: "x"})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			a.performHealthCheck(ctx)
		}
	}()
	wg.Wait()
	stopCtx, c2 := context.WithTimeout(context.Background(), time.Second)
	defer c2()
	_ = a.Stop(stopCtx)
}

// Stop у незапущенного агента завершается сразу.
func TestRegression12_StopNotStartedHangs(t *testing.T) {
	a, _ := NewBaseAgent(AgentConfig{Type: "t"})
	_ = a.Initialize(context.Background())
	done := make(chan struct{})
	go func() {
		_ = a.Stop(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("HANG: Stop on a never-started agent blocks forever with context.Background()")
	}
}
