package state

// МАИФ v3: реализации интерфейсов депоната (добавления, интерфейсы не менялись).
// Значения сериализуются в JSON (как во всех бэкендах МАИФ); Load возвращает
// результат json.Unmarshal в interface{} (map[string]interface{}, []interface{},
// float64, string, bool), то есть одинаковый тип для всех бэкендов.

import (
	"context"
	"encoding/json"
	"errors"
	"path"
	"sort"
	"sync"
	"time"
)

// ErrNotSupported — операция не поддерживается бэкендом.
var ErrNotSupported = errors.New("state: operation not supported by backend")

// Encode / Decode — сериализация значений состояния МАИФ.
func Encode(v interface{}) ([]byte, error) {
	if raw, ok := v.(json.RawMessage); ok {
		return raw, nil
	}
	return json.Marshal(v)
}

// Decode — обратная операция.
func Decode(b []byte) (interface{}, error) {
	var v interface{}
	if err := json.Unmarshal(b, &v); err != nil {
		return nil, err
	}
	return v, nil
}

// MatchPattern — шаблон ключей в стиле glob ("agent:*", "*").
func MatchPattern(pattern, key string) bool {
	if pattern == "" || pattern == "*" {
		return true
	}
	ok, err := path.Match(pattern, key)
	return err == nil && ok
}

type memItem struct {
	val     []byte
	version int64
}

// Memory — StateManager в памяти процесса (бэкенд «memory»; мок для бэкендов,
// которые нельзя поднять в стенде). Поддерживает Transaction и Watch.
type Memory struct {
	name     string
	mu       sync.RWMutex
	items    map[string]memItem
	watchers map[chan StateEvent]string
	closed   bool
	ops      int64
}

// NewMemory создаёт бэкенд; name — для Health.Backend.
func NewMemory(name string) *Memory {
	if name == "" {
		name = "memory"
	}
	return &Memory{name: name, items: map[string]memItem{}, watchers: map[chan StateEvent]string{}}
}

func (m *Memory) emit(ev StateEvent) {
	for ch, key := range m.watchers {
		if key == "" || MatchPattern(key, ev.Key) {
			select {
			case ch <- ev:
			default:
			}
		}
	}
}

func (m *Memory) saveLocked(key string, b []byte) StateEvent {
	old, existed := m.items[key]
	it := memItem{val: b, version: old.version + 1}
	m.items[key] = it
	m.ops++
	ev := StateEvent{Type: "created", Key: key, Version: it.version, Timestamp: time.Now()}
	ev.State, _ = Decode(b)
	if existed {
		ev.Type = "updated"
		ev.PreviousState, _ = Decode(old.val)
	}
	return ev
}

// Save — StateManager.
func (m *Memory) Save(ctx context.Context, key string, v interface{}) error {
	b, err := Encode(v)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errors.New("state: closed")
	}
	m.emit(m.saveLocked(key, b))
	return nil
}

// Load — StateManager (ErrStateNotFound, если нет).
func (m *Memory) Load(ctx context.Context, key string) (interface{}, error) {
	m.mu.RLock()
	it, ok := m.items[key]
	m.mu.RUnlock()
	if !ok {
		return nil, ErrStateNotFound
	}
	return Decode(it.val)
}

// Delete — StateManager.
func (m *Memory) Delete(ctx context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	old, ok := m.items[key]
	if !ok {
		return nil
	}
	delete(m.items, key)
	prev, _ := Decode(old.val)
	m.emit(StateEvent{Type: "deleted", Key: key, PreviousState: prev, Version: old.version + 1, Timestamp: time.Now()})
	return nil
}

// Exists — StateManager.
func (m *Memory) Exists(ctx context.Context, key string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.items[key]
	return ok, nil
}

// List — StateManager (glob).
func (m *Memory) List(ctx context.Context, pattern string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []string
	for k := range m.items {
		if MatchPattern(pattern, k) {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out, nil
}

// Transaction — StateManager: изменения копятся и применяются атомарно при Commit.
func (m *Memory) Transaction(ctx context.Context) (Transaction, error) {
	return &memTx{m: m, writes: map[string][]byte{}, deletes: map[string]bool{}}, nil
}

// Watch — StateManager: key — точный ключ или glob ("" — все ключи).
// Канал закрывается при отмене ctx или Close.
func (m *Memory) Watch(ctx context.Context, key string) (<-chan StateEvent, error) {
	ch := make(chan StateEvent, 256)
	m.mu.Lock()
	m.watchers[ch] = key
	m.mu.Unlock()
	go func() {
		<-ctx.Done()
		m.mu.Lock()
		if _, ok := m.watchers[ch]; ok {
			delete(m.watchers, ch)
			close(ch)
		}
		m.mu.Unlock()
	}()
	return ch, nil
}

// Close — StateManager.
func (m *Memory) Close(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	for ch := range m.watchers {
		delete(m.watchers, ch)
		close(ch)
	}
	return nil
}

// Health — StateManager.
func (m *Memory) Health(ctx context.Context) (*HealthStatus, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return &HealthStatus{Healthy: !m.closed, Backend: m.name, Connected: !m.closed, KeyCount: int64(len(m.items)), LastCheck: time.Now()}, nil
}

type memTx struct {
	m       *Memory
	mu      sync.Mutex
	writes  map[string][]byte
	deletes map[string]bool
	done    bool
}

func (t *memTx) Save(ctx context.Context, key string, v interface{}) error {
	b, err := Encode(v)
	if err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return errors.New("state: transaction finished")
	}
	t.writes[key] = b
	delete(t.deletes, key)
	return nil
}

func (t *memTx) Load(ctx context.Context, key string) (interface{}, error) {
	t.mu.Lock()
	if b, ok := t.writes[key]; ok {
		t.mu.Unlock()
		return Decode(b)
	}
	if t.deletes[key] {
		t.mu.Unlock()
		return nil, ErrStateNotFound
	}
	t.mu.Unlock()
	return t.m.Load(ctx, key)
}

func (t *memTx) Delete(ctx context.Context, key string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.writes, key)
	t.deletes[key] = true
	return nil
}

func (t *memTx) Commit(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return errors.New("state: transaction finished")
	}
	t.done = true
	t.m.mu.Lock()
	var evs []StateEvent
	for k, b := range t.writes {
		evs = append(evs, t.m.saveLocked(k, b))
	}
	for k := range t.deletes {
		if old, ok := t.m.items[k]; ok {
			delete(t.m.items, k)
			prev, _ := Decode(old.val)
			evs = append(evs, StateEvent{Type: "deleted", Key: k, PreviousState: prev, Version: old.version + 1, Timestamp: time.Now()})
		}
	}
	for _, ev := range evs {
		t.m.emit(ev)
	}
	t.m.mu.Unlock()
	return nil
}

func (t *memTx) Rollback(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.done = true
	t.writes, t.deletes = nil, nil
	return nil
}

var _ StateManager = (*Memory)(nil)
