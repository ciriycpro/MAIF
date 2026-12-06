// Package postgres — адаптер state.StateManager к PostgreSQL (pgx/v5):
// таблица JSONB с версией, транзакции (BEGIN/COMMIT), Watch через
// LISTEN/NOTIFY (уведомления транзакции доставляются только после COMMIT).
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ciriycpro/maif/state"
)

const channel = "maif_state"

// Store — StateManager на PostgreSQL.
type Store struct {
	pool  *pgxpool.Pool
	table string
	mu    sync.Mutex
	cls   []context.CancelFunc
}

// New подключается и создаёт таблицу (если нет).
func New(ctx context.Context, dsn, table string) (*Store, error) {
	if table == "" {
		table = "maif_state"
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	s := &Store{pool: pool, table: pgx.Identifier{table}.Sanitize()}
	_, err = pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS `+s.table+` (
		key text PRIMARY KEY, value jsonb NOT NULL, version bigint NOT NULL DEFAULT 1,
		updated_at timestamptz NOT NULL DEFAULT now())`)
	if err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

func notify(ctx context.Context, exec func(ctx context.Context, sql string, args ...any) error, typ, key string, version int64) error {
	p, _ := json.Marshal(map[string]any{"type": typ, "key": key, "version": version})
	return exec(ctx, `SELECT pg_notify($1, $2)`, channel, string(p))
}

func (s *Store) save(ctx context.Context, q pgx.Tx, key string, v interface{}) error {
	b, err := state.Encode(v)
	if err != nil {
		return err
	}
	var version int64
	var inserted bool
	row := `INSERT INTO ` + s.table + ` (key, value) VALUES ($1, $2)
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, version = ` + s.table + `.version + 1, updated_at = now()
		RETURNING version, (xmax = 0)`
	if err := q.QueryRow(ctx, row, key, b).Scan(&version, &inserted); err != nil {
		return err
	}
	typ := "updated"
	if inserted {
		typ = "created"
	}
	return notify(ctx, func(ctx context.Context, sql string, args ...any) error { _, err := q.Exec(ctx, sql, args...); return err }, typ, key, version)
}

func (s *Store) withTx(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, s.pool, fn)
}

// Save — upsert (version+1) + NOTIFY в одной транзакции.
func (s *Store) Save(ctx context.Context, key string, v interface{}) error {
	return s.withTx(ctx, func(tx pgx.Tx) error { return s.save(ctx, tx, key, v) })
}

func (s *Store) load(ctx context.Context, q interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}, key string) (interface{}, error) {
	var b []byte
	err := q.QueryRow(ctx, `SELECT value FROM `+s.table+` WHERE key = $1`, key).Scan(&b)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, state.ErrStateNotFound
	}
	if err != nil {
		return nil, err
	}
	return state.Decode(b)
}

// Load — StateManager.
func (s *Store) Load(ctx context.Context, key string) (interface{}, error) { return s.load(ctx, s.pool, key) }

func (s *Store) del(ctx context.Context, tx pgx.Tx, key string) error {
	var version int64
	err := tx.QueryRow(ctx, `DELETE FROM `+s.table+` WHERE key = $1 RETURNING version`, key).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return notify(ctx, func(ctx context.Context, sql string, args ...any) error { _, err := tx.Exec(ctx, sql, args...); return err }, "deleted", key, version+1)
}

// Delete — StateManager.
func (s *Store) Delete(ctx context.Context, key string) error {
	return s.withTx(ctx, func(tx pgx.Tx) error { return s.del(ctx, tx, key) })
}

// Exists — StateManager.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	var ok bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM `+s.table+` WHERE key = $1)`, key).Scan(&ok)
	return ok, err
}

// globToLike: "*" → "%", "?" → "_", экранирование % и _.
func globToLike(p string) string {
	if p == "" {
		return "%"
	}
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`, `*`, `%`, `?`, `_`)
	return r.Replace(p)
}

// List — StateManager (glob → LIKE).
func (s *Store) List(ctx context.Context, pattern string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT key FROM `+s.table+` WHERE key LIKE $1 ORDER BY key`, globToLike(pattern))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// Transaction — BEGIN … COMMIT/ROLLBACK.
func (s *Store) Transaction(ctx context.Context) (state.Transaction, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &txn{s: s, tx: tx}, nil
}

type txn struct {
	s  *Store
	tx pgx.Tx
}

func (t *txn) Save(ctx context.Context, key string, v interface{}) error { return t.s.save(ctx, t.tx, key, v) }
func (t *txn) Load(ctx context.Context, key string) (interface{}, error) { return t.s.load(ctx, t.tx, key) }
func (t *txn) Delete(ctx context.Context, key string) error             { return t.s.del(ctx, t.tx, key) }
func (t *txn) Commit(ctx context.Context) error                         { return t.tx.Commit(ctx) }
func (t *txn) Rollback(ctx context.Context) error                       { return t.tx.Rollback(ctx) }

// Watch — LISTEN maif_state; key — точный ключ или glob ("" — все).
func (s *Store) Watch(ctx context.Context, key string) (<-chan state.StateEvent, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Exec(ctx, `LISTEN `+channel); err != nil {
		conn.Release()
		return nil, err
	}
	wctx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	s.cls = append(s.cls, cancel)
	s.mu.Unlock()
	ch := make(chan state.StateEvent, 256)
	go func() {
		defer close(ch)
		defer conn.Release()
		for {
			n, err := conn.Conn().WaitForNotification(wctx)
			if err != nil {
				return
			}
			var p struct {
				Type    string `json:"type"`
				Key     string `json:"key"`
				Version int64  `json:"version"`
			}
			if json.Unmarshal([]byte(n.Payload), &p) != nil || !state.MatchPattern(orAll(key), p.Key) {
				continue
			}
			ev := state.StateEvent{Type: p.Type, Key: p.Key, Version: p.Version, Timestamp: time.Now()}
			if p.Type != "deleted" {
				ev.State, _ = s.Load(wctx, p.Key)
			}
			select {
			case ch <- ev:
			case <-wctx.Done():
				return
			}
		}
	}()
	return ch, nil
}

func orAll(k string) string {
	if k == "" {
		return "*"
	}
	return k
}

// Close — StateManager.
func (s *Store) Close(ctx context.Context) error {
	s.mu.Lock()
	for _, c := range s.cls {
		c()
	}
	s.mu.Unlock()
	s.pool.Close()
	return nil
}

// Health — StateManager.
func (s *Store) Health(ctx context.Context) (*state.HealthStatus, error) {
	start := time.Now()
	h := &state.HealthStatus{Backend: "postgres", LastCheck: start}
	if err := s.pool.Ping(ctx); err != nil {
		h.LastError = err.Error()
		return h, nil
	}
	_ = s.pool.QueryRow(ctx, `SELECT count(*) FROM `+s.table).Scan(&h.KeyCount)
	h.Healthy, h.Connected = true, true
	h.Latency.LoadP50 = time.Since(start)
	return h, nil
}

// DropTable — для тестов.
func (s *Store) DropTable(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, s.table))
	return err
}

var _ state.StateManager = (*Store)(nil)
