package resilience

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var errFail = errors.New("fail")

// Параллельные Execute и GetMetrics без гонок (-race).
func TestRegression08a_MetricsRace(t *testing.T) {
	cb := NewCircuitBreaker("x", CircuitBreakerConfig{MaxFailures: 1000, VolumeThreshold: 1, FailureThreshold: 0.99})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_, _ = cb.Execute(context.Background(), func(context.Context) (interface{}, error) {
					if j%3 == 0 {
						return nil, errFail
					}
					return nil, nil
				})
				_ = cb.GetMetrics()
				_ = cb.GetState()
			}
		}(i)
	}
	wg.Wait()
}

func trip(t *testing.T, cb *CircuitBreaker) {
	t.Helper()
	for i := 0; i < 20 && cb.GetState() != StateOpen; i++ {
		_, _ = cb.Execute(context.Background(), func(context.Context) (interface{}, error) { return nil, errFail })
	}
	if cb.GetState() != StateOpen {
		t.Fatal("could not open circuit")
	}
}

// В half-open одновременно выполняется не больше HalfOpenRequests запросов.
func TestRegression08b_HalfOpenAdmitsUnlimited(t *testing.T) {
	cb := NewCircuitBreaker("x", CircuitBreakerConfig{MaxFailures: 1, VolumeThreshold: 1, ResetTimeout: 20 * time.Millisecond, HalfOpenRequests: 2})
	trip(t, cb)
	time.Sleep(30 * time.Millisecond)
	var admitted int32
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := cb.Execute(context.Background(), func(context.Context) (interface{}, error) {
				atomic.AddInt32(&admitted, 1)
				time.Sleep(50 * time.Millisecond)
				return nil, nil
			})
			_ = err
		}()
	}
	wg.Wait()
	if n := atomic.LoadInt32(&admitted); n > 2 {
		t.Fatalf("half-open admitted %d concurrent trial requests, limit HalfOpenRequests=2", n)
	}
	if cb.GetState() != StateClosed {
		t.Fatalf("state=%s after successful trials", cb.GetState())
	}
}

// MaxFailures отказов подряд открывают цепь независимо от VolumeThreshold.
func TestRegression08c_ConsecutiveFailuresGatedByVolume(t *testing.T) {
	cb := NewCircuitBreaker("x", CircuitBreakerConfig{}) // значения по умолчанию
	for i := 0; i < 5; i++ {
		_, _ = cb.Execute(context.Background(), func(context.Context) (interface{}, error) { return nil, errFail })
	}
	if cb.GetState() != StateOpen {
		t.Fatalf("5 consecutive failures (MaxFailures=5): state=%s, want open", cb.GetState())
	}
}
