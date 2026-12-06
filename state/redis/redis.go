// Package redis — адаптер state.StateManager к Redis (go-redis/v9):
// кеш MultiBackendManager (write-through) и самостоятельный бэкенд.
// Watch — через Pub/Sub-канал событий, Transaction — MULTI/EXEC
// (чтения внутри транзакции идут напрямую — в Redis MULTI нет чтений).
package redis

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/ciriycpro/maif/state"
)

// Store — StateManager на Redis.
type Store struct {
	c      *goredis.Client
	prefix string
	ttl    time.Duration
	events string
	mu     sync.Mutex
	subs   []*goredis.PubSub
}

// Config — параметры.
type Config struct {
	Addr   string
	Prefix string        // префикс ключей (по умолчанию "maif:state:")
	TTL    time.Duration // 0 — без срока
}

// New подключается и проверяет соединение.
func New(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.Prefix == "" {
		cfg.Prefix = "maif:state:"
	}
	c := goredis.NewClient(&goredis.Options{Addr: cfg.Addr})
	if err := c.Ping(ctx).Err(); err != nil {
		_ = c.Close()
		return nil, err
	}
	return &Store{c: c, prefix: cfg.Prefix, ttl: cfg.TTL, events: cfg.Prefix + "events"}, nil
}

// Client — исходный клиент.
func (s *Store) Client() *goredis.Client { return s.c }

func (s *Store) publish(ctx context.Context, p goredis.Cmdable, typ, key string) {
	b, _ := json.Marshal(map[string]string{"type": typ, "key": key})
	p.Publish(ctx, s.events, b)
}

// Save — SET (+ событие).
func (s *Store) Save(ctx context.Context, key string, v interface{}) error {
	b, err := state.Encode(v)
	if err != nil {
		return err
	}
	pipe := s.c.TxPipeline()
	pipe.Set(ctx, s.prefix+key, b, s.ttl)
	s.publish(ctx, pipe, "updated", key)
	_, err = pipe.Exec(ctx)
	return err
}

// Load — GET.
func (s *Store) Load(ctx context.Context, key string) (interface{}, error) {
	b, err := s.c.Get(ctx, s.prefix+key).Bytes()
	if errors.Is(err, goredis.Nil) {
		return nil, state.ErrStateNotFound
	}
	if err != nil {
		return nil, err
	}
	return state.Decode(b)
}

// Delete — DEL.
func (s *Store) Delete(ctx context.Context, key string) error {
	pipe := s.c.TxPipeline()
	pipe.Del(ctx, s.prefix+key)
	s.publish(ctx, pipe, "deleted", key)
	_, err := pipe.Exec(ctx)
	return err
}

// Exists — EXISTS.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	n, err := s.c.Exists(ctx, s.prefix+key).Result()
	return n == 1, err
}

// List — SCAN по glob (синтаксис glob Redis).
func (s *Store) List(ctx context.Context, pattern string) ([]string, error) {
	if pattern == "" {
		pattern = "*"
	}
	var out []string
	it := s.c.Scan(ctx, 0, s.prefix+pattern, 500).Iterator()
	for v := range it.Vals(ctx) {
		if k := v[len(s.prefix):]; k != "events" {
			out = append(out, k)
		}
	}
	return out, it.Err()
}

// Transaction — MULTI/EXEC.
func (s *Store) Transaction(ctx context.Context) (state.Transaction, error) {
	return &txn{s: s, pipe: s.c.TxPipeline()}, nil
}

type txn struct {
	s    *Store
	pipe goredis.Pipeliner
}

func (t *txn) Save(ctx context.Context, key string, v interface{}) error {
	b, err := state.Encode(v)
	if err != nil {
		return err
	}
	t.pipe.Set(ctx, t.s.prefix+key, b, t.s.ttl)
	t.s.publish(ctx, t.pipe, "updated", key)
	return nil
}
func (t *txn) Load(ctx context.Context, key string) (interface{}, error) { return t.s.Load(ctx, key) }
func (t *txn) Delete(ctx context.Context, key string) error {
	t.pipe.Del(ctx, t.s.prefix+key)
	t.s.publish(ctx, t.pipe, "deleted", key)
	return nil
}
func (t *txn) Commit(ctx context.Context) error  { _, err := t.pipe.Exec(ctx); return err }
func (t *txn) Rollback(ctx context.Context) error { t.pipe.Discard(); return nil }

// Watch — SUBSCRIBE на канал событий.
func (s *Store) Watch(ctx context.Context, key string) (<-chan state.StateEvent, error) {
	ps := s.c.Subscribe(ctx, s.events)
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		return nil, err
	}
	s.mu.Lock()
	s.subs = append(s.subs, ps)
	s.mu.Unlock()
	ch := make(chan state.StateEvent, 256)
	go func() {
		defer close(ch)
		in := ps.Channel()
		for {
			select {
			case <-ctx.Done():
				_ = ps.Close()
				return
			case m, ok := <-in:
				if !ok {
					return
				}
				var p struct{ Type, Key string }
				if json.Unmarshal([]byte(m.Payload), &p) != nil {
					continue
				}
				if key != "" && !state.MatchPattern(key, p.Key) {
					continue
				}
				ev := state.StateEvent{Type: p.Type, Key: p.Key, Timestamp: time.Now()}
				if p.Type != "deleted" {
					ev.State, _ = s.Load(ctx, p.Key)
				}
				select {
				case ch <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return ch, nil
}

// Close — StateManager.
func (s *Store) Close(ctx context.Context) error {
	s.mu.Lock()
	for _, p := range s.subs {
		_ = p.Close()
	}
	s.mu.Unlock()
	return s.c.Close()
}

// Health — StateManager.
func (s *Store) Health(ctx context.Context) (*state.HealthStatus, error) {
	start := time.Now()
	h := &state.HealthStatus{Backend: "redis", LastCheck: start}
	if err := s.c.Ping(ctx).Err(); err != nil {
		h.LastError = err.Error()
		return h, nil
	}
	h.Healthy, h.Connected = true, true
	h.KeyCount, _ = s.c.DBSize(ctx).Result()
	h.Latency.LoadP50 = time.Since(start)
	return h, nil
}

var _ state.StateManager = (*Store)(nil)
