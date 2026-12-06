package mcp

// МАИФ v3: режим «MCP заранее + кеш». Участник аукциона обновляет данные
// через MCP вне тендера (по таймеру и/или по событию), а ставку считает из
// локального кеша — MCP-вызов уходит из критического пути ставки.

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Prefetcher держит последнее значение инструмента MCP, обновляя его по
// таймеру (Interval) и по событию (Refresh). Get не ходит в сеть.
type Prefetcher[T any] struct {
	client   *Client
	tool     string
	args     func() any
	interval time.Duration

	mu       sync.RWMutex
	val      T
	at       time.Time
	err      error
	ready    chan struct{}
	once     sync.Once
	kick     chan struct{}
	stop     chan struct{}
	done     chan struct{}
	Refreshs atomic.Int64 // число выполненных обновлений
}

// NewPrefetcher запускает фоновое обновление: первый вызов — сразу,
// далее каждые interval и по Refresh. args вызывается перед каждым
// обновлением (актуальные входные данные участника).
func NewPrefetcher[T any](client *Client, tool string, args func() any, interval time.Duration) *Prefetcher[T] {
	p := &Prefetcher[T]{client: client, tool: tool, args: args, interval: interval,
		ready: make(chan struct{}), kick: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
	go p.loop()
	return p
}

func (p *Prefetcher[T]) loop() {
	defer close(p.done)
	t := time.NewTicker(p.interval)
	defer t.Stop()
	p.refresh()
	for {
		select {
		case <-p.stop:
			return
		case <-t.C:
		case <-p.kick:
		}
		p.refresh()
	}
}

func (p *Prefetcher[T]) refresh() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var v T
	_, err := p.client.Call(ctx, p.tool, p.args(), "", &v)
	p.mu.Lock()
	if err == nil {
		p.val, p.at = v, time.Now()
	}
	p.err = err
	p.mu.Unlock()
	p.Refreshs.Add(1)
	if err == nil {
		p.once.Do(func() { close(p.ready) })
	}
}

// Refresh — внеочередное обновление по событию (неблокирующее).
func (p *Prefetcher[T]) Refresh() {
	select {
	case p.kick <- struct{}{}:
	default:
	}
}

// Wait — дождаться первого успешного значения.
func (p *Prefetcher[T]) Wait(ctx context.Context) error {
	select {
	case <-p.ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Get — значение из кеша, его возраст и последняя ошибка обновления.
func (p *Prefetcher[T]) Get() (T, time.Duration, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.val, time.Since(p.at), p.err
}

// Close останавливает обновление.
func (p *Prefetcher[T]) Close() {
	close(p.stop)
	<-p.done
}
