// Package mongo — адаптер state.StateManager к MongoDB (официальный драйвер
// mongo-driver/v2) для Document()-бэкенда MultiBackendManager: документ
// {_id: key, value, version, updated_at}; Transaction и Watch требуют
// replica set (транзакции сессии, change streams).
//
// ВНИМАНИЕ: в стенде МАИФ v3 сервер MongoDB поднять не удалось (дистрибутив
// недоступен из сети стенда), адаптер компилируется, но против сервера не
// проверен; тесты MultiBackendManager используют state.Memory как мок Document().
package mongo

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/ciriycpro/maif/state"
)

// Store — StateManager на MongoDB.
type Store struct {
	c    *mongo.Client
	coll *mongo.Collection
}

// New подключается (uri mongodb://host:27017).
func New(ctx context.Context, uri, db, collection string) (*Store, error) {
	c, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return nil, err
	}
	if err := c.Ping(ctx, nil); err != nil {
		_ = c.Disconnect(ctx)
		return nil, err
	}
	if collection == "" {
		collection = "maif_state"
	}
	return &Store{c: c, coll: c.Database(db).Collection(collection)}, nil
}

type doc struct {
	ID        string    `bson:"_id"`
	Value     bson.Raw  `bson:"value"`
	Version   int64     `bson:"version"`
	UpdatedAt time.Time `bson:"updated_at"`
}

// toBSON — значение в обёртке {"v": …}: верхним уровнем BSON-документа
// может быть только объект, а состояние МАИФ — любое JSON-значение.
func toBSON(v interface{}) (any, error) {
	b, err := state.Encode(v)
	if err != nil {
		return nil, err
	}
	var w bson.D
	if err := bson.UnmarshalExtJSON([]byte(`{"v":`+string(b)+`}`), false, &w); err != nil {
		return nil, err
	}
	return w, nil
}

func (s *Store) save(ctx context.Context, key string, v interface{}) error {
	val, err := toBSON(v)
	if err != nil {
		return err
	}
	_, err = s.coll.UpdateOne(ctx, bson.D{{Key: "_id", Value: key}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "value", Value: val}, {Key: "updated_at", Value: time.Now()}}},
			{Key: "$inc", Value: bson.D{{Key: "version", Value: 1}}}},
		options.UpdateOne().SetUpsert(true))
	return err
}

// Save — upsert.
func (s *Store) Save(ctx context.Context, key string, v interface{}) error { return s.save(ctx, key, v) }

// Load — StateManager.
func (s *Store) Load(ctx context.Context, key string) (interface{}, error) {
	var d doc
	err := s.coll.FindOne(ctx, bson.D{{Key: "_id", Value: key}}).Decode(&d)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, state.ErrStateNotFound
	}
	if err != nil {
		return nil, err
	}
	b, err := bson.MarshalExtJSON(d.Value, false, false)
	if err != nil {
		return nil, err
	}
	var w struct {
		V json.RawMessage `json:"v"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return nil, err
	}
	return state.Decode(w.V)
}

// Delete — StateManager.
func (s *Store) Delete(ctx context.Context, key string) error {
	_, err := s.coll.DeleteOne(ctx, bson.D{{Key: "_id", Value: key}})
	return err
}

// Exists — StateManager.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	n, err := s.coll.CountDocuments(ctx, bson.D{{Key: "_id", Value: key}})
	return n > 0, err
}

// List — StateManager (glob → regex по _id).
func (s *Store) List(ctx context.Context, pattern string) ([]string, error) {
	if pattern == "" {
		pattern = "*"
	}
	re := "^" + strings.ReplaceAll(strings.ReplaceAll(regexp.QuoteMeta(pattern), `\*`, ".*"), `\?`, ".") + "$"
	cur, err := s.coll.Find(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$regex", Value: re}}}},
		options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}).SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return nil, err
	}
	var rows []struct {
		ID string `bson:"_id"`
	}
	if err := cur.All(ctx, &rows); err != nil {
		return nil, err
	}
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.ID
	}
	return out, nil
}

// Transaction — транзакция сессии (нужен replica set). Операции копятся и
// исполняются в WithTransaction при Commit.
func (s *Store) Transaction(ctx context.Context) (state.Transaction, error) {
	return &txn{s: s}, nil
}

type op struct {
	key string
	v   interface{}
	del bool
}

type txn struct {
	s   *Store
	ops []op
}

func (t *txn) Save(ctx context.Context, key string, v interface{}) error {
	t.ops = append(t.ops, op{key: key, v: v})
	return nil
}
func (t *txn) Load(ctx context.Context, key string) (interface{}, error) { return t.s.Load(ctx, key) }
func (t *txn) Delete(ctx context.Context, key string) error {
	t.ops = append(t.ops, op{key: key, del: true})
	return nil
}
func (t *txn) Rollback(ctx context.Context) error { t.ops = nil; return nil }
func (t *txn) Commit(ctx context.Context) error {
	sess, err := t.s.c.StartSession()
	if err != nil {
		return err
	}
	defer sess.EndSession(ctx)
	_, err = sess.WithTransaction(ctx, func(sc context.Context) (any, error) {
		for _, o := range t.ops {
			var err error
			if o.del {
				err = t.s.Delete(sc, o.key)
			} else {
				err = t.s.save(sc, o.key, o.v)
			}
			if err != nil {
				return nil, err
			}
		}
		return nil, nil
	})
	return err
}

// Watch — change stream коллекции (нужен replica set).
func (s *Store) Watch(ctx context.Context, key string) (<-chan state.StateEvent, error) {
	cs, err := s.coll.Watch(ctx, mongo.Pipeline{}, options.ChangeStream().SetFullDocument(options.UpdateLookup))
	if err != nil {
		return nil, err
	}
	ch := make(chan state.StateEvent, 256)
	go func() {
		defer close(ch)
		defer cs.Close(context.Background())
		for cs.Next(ctx) {
			var ev struct {
				Op  string `bson:"operationType"`
				Key struct {
					ID string `bson:"_id"`
				} `bson:"documentKey"`
			}
			if cs.Decode(&ev) != nil || (key != "" && !state.MatchPattern(key, ev.Key.ID)) {
				continue
			}
			typ := map[string]string{"insert": "created", "update": "updated", "replace": "updated", "delete": "deleted"}[ev.Op]
			se := state.StateEvent{Type: typ, Key: ev.Key.ID, Timestamp: time.Now()}
			if typ != "deleted" {
				se.State, _ = s.Load(ctx, ev.Key.ID)
			}
			ch <- se
		}
	}()
	return ch, nil
}

// Close — StateManager.
func (s *Store) Close(ctx context.Context) error { return s.c.Disconnect(ctx) }

// Health — StateManager.
func (s *Store) Health(ctx context.Context) (*state.HealthStatus, error) {
	h := &state.HealthStatus{Backend: "mongodb", LastCheck: time.Now()}
	if err := s.c.Ping(ctx, nil); err != nil {
		h.LastError = err.Error()
		return h, nil
	}
	h.Healthy, h.Connected = true, true
	h.KeyCount, _ = s.coll.EstimatedDocumentCount(ctx)
	return h, nil
}

var _ state.StateManager = (*Store)(nil)
