package state

import (
	"context"
	"errors"
	"fmt"
)

// MultiBackend — реализация интерфейса депоната MultiBackendManager.
//
// Стратегии: StrategyWriteThrough — запись в Primary, затем в Cache;
// StrategyCacheAside — запись только в Primary, кеш инвалидируется
// (в перечислении депоната StrategyCacheAside = 0, то есть это значение
// по умолчанию; для write-through стратегию задавать явно);
// чтение — из Cache, при промахе из Primary с заполнением кеша.
// Graph() и Document() — дополнительные бэкенды (Neo4j, MongoDB) для
// графовых и документных данных; общий Save/Load их не затрагивает.
type MultiBackend struct {
	primary, cache, graph, document StateManager
	strategy                        Strategy
}

// MultiBackendConfig — состав бэкендов.
type MultiBackendConfig struct {
	Primary  StateManager // обязателен (PostgreSQL)
	Cache    StateManager // Redis
	Graph    StateManager // Neo4j
	Document StateManager // MongoDB
	Strategy Strategy // нулевое значение (депонат) — StrategyCacheAside
}

// NewMultiBackendManager собирает менеджер (имя из примера депоната).
func NewMultiBackendManager(cfg MultiBackendConfig) (*MultiBackend, error) {
	if cfg.Primary == nil {
		return nil, errors.New("state: primary backend is required")
	}
	if cfg.Strategy != StrategyWriteThrough && cfg.Strategy != StrategyCacheAside {
		return nil, fmt.Errorf("state: strategy %d not supported (write-through, cache-aside)", cfg.Strategy)
	}
	return &MultiBackend{primary: cfg.Primary, cache: cfg.Cache, graph: cfg.Graph, document: cfg.Document, strategy: cfg.Strategy}, nil
}

// Save — запись по стратегии. При ошибке кеша после успешной записи в
// Primary ключ удаляется из кеша (не оставлять устаревшее значение).
func (mb *MultiBackend) Save(ctx context.Context, key string, v interface{}) error {
	if err := mb.primary.Save(ctx, key, v); err != nil {
		return err
	}
	if mb.cache == nil {
		return nil
	}
	if mb.strategy == StrategyWriteThrough {
		if err := mb.cache.Save(ctx, key, v); err != nil {
			_ = mb.cache.Delete(ctx, key)
			return fmt.Errorf("state: cache write-through: %w", err)
		}
		return nil
	}
	return mb.cache.Delete(ctx, key)
}

// Load — сначала кеш, затем Primary (с заполнением кеша).
func (mb *MultiBackend) Load(ctx context.Context, key string) (interface{}, error) {
	if mb.cache != nil {
		if v, err := mb.cache.Load(ctx, key); err == nil {
			return v, nil
		}
	}
	v, err := mb.primary.Load(ctx, key)
	if err != nil {
		return nil, err
	}
	if mb.cache != nil {
		_ = mb.cache.Save(ctx, key, v)
	}
	return v, nil
}

// Delete — из Primary и кеша.
func (mb *MultiBackend) Delete(ctx context.Context, key string) error {
	if err := mb.primary.Delete(ctx, key); err != nil {
		return err
	}
	if mb.cache != nil {
		return mb.cache.Delete(ctx, key)
	}
	return nil
}

// Exists — по Primary.
func (mb *MultiBackend) Exists(ctx context.Context, key string) (bool, error) {
	return mb.primary.Exists(ctx, key)
}

// List — по Primary.
func (mb *MultiBackend) List(ctx context.Context, pattern string) ([]string, error) {
	return mb.primary.List(ctx, pattern)
}

// Transaction — транзакция Primary; после Commit затронутые ключи
// удаляются из кеша (следующее чтение заполнит кеш из Primary).
func (mb *MultiBackend) Transaction(ctx context.Context) (Transaction, error) {
	tx, err := mb.primary.Transaction(ctx)
	if err != nil {
		return nil, err
	}
	return &mbTx{Transaction: tx, mb: mb, keys: map[string]bool{}}, nil
}

type mbTx struct {
	Transaction
	mb   *MultiBackend
	keys map[string]bool
}

func (t *mbTx) Save(ctx context.Context, key string, v interface{}) error {
	t.keys[key] = true
	return t.Transaction.Save(ctx, key, v)
}

func (t *mbTx) Delete(ctx context.Context, key string) error {
	t.keys[key] = true
	return t.Transaction.Delete(ctx, key)
}

func (t *mbTx) Commit(ctx context.Context) error {
	if err := t.Transaction.Commit(ctx); err != nil {
		return err
	}
	if t.mb.cache != nil {
		for k := range t.keys {
			_ = t.mb.cache.Delete(ctx, k)
		}
	}
	return nil
}

// Watch — события Primary.
func (mb *MultiBackend) Watch(ctx context.Context, key string) (<-chan StateEvent, error) {
	return mb.primary.Watch(ctx, key)
}

// Close — все бэкенды.
func (mb *MultiBackend) Close(ctx context.Context) error {
	var errs []error
	for _, b := range []StateManager{mb.primary, mb.cache, mb.graph, mb.document} {
		if b != nil {
			errs = append(errs, b.Close(ctx))
		}
	}
	return errors.Join(errs...)
}

// Health — Primary (+ LastError по прочим бэкендам).
func (mb *MultiBackend) Health(ctx context.Context) (*HealthStatus, error) {
	h, err := mb.primary.Health(ctx)
	if err != nil {
		return h, err
	}
	for name, b := range map[string]StateManager{"cache": mb.cache, "graph": mb.graph, "document": mb.document} {
		if b == nil {
			continue
		}
		if bh, err := b.Health(ctx); err != nil || !bh.Healthy {
			h.Healthy = false
			h.LastError = fmt.Sprintf("%s backend unhealthy: %v", name, err)
		}
	}
	return h, nil
}

// Primary — MultiBackendManager.
func (mb *MultiBackend) Primary() StateManager { return mb.primary }

// Cache — MultiBackendManager.
func (mb *MultiBackend) Cache() StateManager { return mb.cache }

// Graph — MultiBackendManager.
func (mb *MultiBackend) Graph() StateManager { return mb.graph }

// Document — MultiBackendManager.
func (mb *MultiBackend) Document() StateManager { return mb.document }

// Strategy — MultiBackendManager.
func (mb *MultiBackend) Strategy() string {
	if mb.strategy == StrategyCacheAside {
		return "cache-aside"
	}
	return "write-through"
}

var _ MultiBackendManager = (*MultiBackend)(nil)
