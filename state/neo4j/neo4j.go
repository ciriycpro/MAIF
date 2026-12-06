// Package neo4j — адаптер state.StateManager к Neo4j (официальный драйвер
// neo4j-go-driver/v5) для Graph()-бэкенда MultiBackendManager: состояние —
// узел (:MaifState {key, value, version}); связи между состояниями — Relate.
//
// ВНИМАНИЕ: в стенде МАИФ v3 сервер Neo4j поднять не удалось (дистрибутив
// недоступен из сети стенда), адаптер компилируется, но против сервера не
// проверен; тесты MultiBackendManager используют state.Memory как мок Graph().
package neo4j

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"

	"github.com/ciriycpro/maif/state"
)

// Store — StateManager на Neo4j.
type Store struct {
	d  neo4j.DriverWithContext
	db string
}

// New подключается (uri вида neo4j://host:7687).
func New(ctx context.Context, uri, user, password, database string) (*Store, error) {
	d, err := neo4j.NewDriverWithContext(uri, neo4j.BasicAuth(user, password, ""))
	if err != nil {
		return nil, err
	}
	if err := d.VerifyConnectivity(ctx); err != nil {
		_ = d.Close(ctx)
		return nil, err
	}
	s := &Store{d: d, db: database}
	_, err = s.write(ctx, `CREATE CONSTRAINT maif_state_key IF NOT EXISTS FOR (s:MaifState) REQUIRE s.key IS UNIQUE`, nil)
	return s, err
}

func (s *Store) write(ctx context.Context, cypher string, p map[string]any) (*neo4j.EagerResult, error) {
	return neo4j.ExecuteQuery(ctx, s.d, cypher, p, neo4j.EagerResultTransformer, neo4j.ExecuteQueryWithDatabase(s.db), neo4j.ExecuteQueryWithWritersRouting())
}

func (s *Store) read(ctx context.Context, cypher string, p map[string]any) (*neo4j.EagerResult, error) {
	return neo4j.ExecuteQuery(ctx, s.d, cypher, p, neo4j.EagerResultTransformer, neo4j.ExecuteQueryWithDatabase(s.db), neo4j.ExecuteQueryWithReadersRouting())
}

const saveCypher = `MERGE (s:MaifState {key: $key}) SET s.value = $value, s.version = coalesce(s.version, 0) + 1, s.updated_at = datetime() RETURN s.version`

// Save — MERGE узла.
func (s *Store) Save(ctx context.Context, key string, v interface{}) error {
	b, err := state.Encode(v)
	if err != nil {
		return err
	}
	_, err = s.write(ctx, saveCypher, map[string]any{"key": key, "value": string(b)})
	return err
}

// Load — StateManager.
func (s *Store) Load(ctx context.Context, key string) (interface{}, error) {
	r, err := s.read(ctx, `MATCH (s:MaifState {key: $key}) RETURN s.value AS v`, map[string]any{"key": key})
	if err != nil {
		return nil, err
	}
	if len(r.Records) == 0 {
		return nil, state.ErrStateNotFound
	}
	v, _ := r.Records[0].Get("v")
	str, _ := v.(string)
	return state.Decode([]byte(str))
}

// Delete — DETACH DELETE.
func (s *Store) Delete(ctx context.Context, key string) error {
	_, err := s.write(ctx, `MATCH (s:MaifState {key: $key}) DETACH DELETE s`, map[string]any{"key": key})
	return err
}

// Exists — StateManager.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	r, err := s.read(ctx, `MATCH (s:MaifState {key: $key}) RETURN count(s) AS n`, map[string]any{"key": key})
	if err != nil || len(r.Records) == 0 {
		return false, err
	}
	n, _ := r.Records[0].Get("n")
	return n.(int64) > 0, nil
}

func globToRegex(p string) string {
	if p == "" {
		p = "*"
	}
	q := regexp.QuoteMeta(p)
	q = strings.ReplaceAll(q, `\*`, ".*")
	q = strings.ReplaceAll(q, `\?`, ".")
	return "^" + q + "$"
}

// List — StateManager (glob → regex).
func (s *Store) List(ctx context.Context, pattern string) ([]string, error) {
	r, err := s.read(ctx, `MATCH (s:MaifState) WHERE s.key =~ $re RETURN s.key AS k ORDER BY k`, map[string]any{"re": globToRegex(pattern)})
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(r.Records))
	for _, rec := range r.Records {
		k, _ := rec.Get("k")
		out = append(out, k.(string))
	}
	return out, nil
}

// Relate — связь между состояниями (графовые данные МАИФ: агент → задача и т.п.).
func (s *Store) Relate(ctx context.Context, fromKey, rel, toKey string) error {
	if !regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`).MatchString(rel) {
		return fmt.Errorf("neo4j: invalid relationship type %q", rel)
	}
	_, err := s.write(ctx, `MATCH (a:MaifState {key: $a}), (b:MaifState {key: $b}) MERGE (a)-[:`+rel+`]->(b)`, map[string]any{"a": fromKey, "b": toKey})
	return err
}

// Transaction — явная транзакция сессии.
func (s *Store) Transaction(ctx context.Context) (state.Transaction, error) {
	sess := s.d.NewSession(ctx, neo4j.SessionConfig{DatabaseName: s.db, AccessMode: neo4j.AccessModeWrite})
	tx, err := sess.BeginTransaction(ctx)
	if err != nil {
		_ = sess.Close(ctx)
		return nil, err
	}
	return &txn{sess: sess, tx: tx}, nil
}

type txn struct {
	sess neo4j.SessionWithContext
	tx   neo4j.ExplicitTransaction
}

func (t *txn) Save(ctx context.Context, key string, v interface{}) error {
	b, err := state.Encode(v)
	if err != nil {
		return err
	}
	_, err = t.tx.Run(ctx, saveCypher, map[string]any{"key": key, "value": string(b)})
	return err
}

func (t *txn) Load(ctx context.Context, key string) (interface{}, error) {
	res, err := t.tx.Run(ctx, `MATCH (s:MaifState {key: $key}) RETURN s.value AS v`, map[string]any{"key": key})
	if err != nil {
		return nil, err
	}
	rec, err := res.Single(ctx)
	if err != nil {
		return nil, state.ErrStateNotFound
	}
	v, _ := rec.Get("v")
	str, _ := v.(string)
	return state.Decode([]byte(str))
}

func (t *txn) Delete(ctx context.Context, key string) error {
	_, err := t.tx.Run(ctx, `MATCH (s:MaifState {key: $key}) DETACH DELETE s`, map[string]any{"key": key})
	return err
}

func (t *txn) Commit(ctx context.Context) error {
	defer t.sess.Close(ctx)
	return t.tx.Commit(ctx)
}

func (t *txn) Rollback(ctx context.Context) error {
	defer t.sess.Close(ctx)
	return t.tx.Rollback(ctx)
}

// Watch — в Neo4j Community нет подписки на изменения: ErrNotSupported.
func (s *Store) Watch(ctx context.Context, key string) (<-chan state.StateEvent, error) {
	return nil, state.ErrNotSupported
}

// Close — StateManager.
func (s *Store) Close(ctx context.Context) error { return s.d.Close(ctx) }

// Health — StateManager.
func (s *Store) Health(ctx context.Context) (*state.HealthStatus, error) {
	h := &state.HealthStatus{Backend: "neo4j", LastCheck: time.Now()}
	if err := s.d.VerifyConnectivity(ctx); err != nil {
		h.LastError = err.Error()
		return h, nil
	}
	h.Healthy, h.Connected = true, true
	return h, nil
}

var _ state.StateManager = (*Store)(nil)
