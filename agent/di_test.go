package agent

// Тесты инъекции зависимостей (NewBaseAgentWithOptions).

import (
	"context"
	"sync"
	"testing"
	"time"
)

type memState struct {
	data []byte
	at   time.Time
}

func (s *memState) Snapshot() ([]byte, error) { return s.data, nil }
func (s *memState) Restore(d []byte) error    { s.data = d; return nil }
func (s *memState) Version() string           { return "1" }
func (s *memState) LastUpdated() time.Time    { return s.at }

type memStore struct {
	mu    sync.Mutex
	saved map[string]State
}

func (m *memStore) Save(ctx context.Context, key string, st State) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.saved[key] = st
	return nil
}
func (m *memStore) Load(ctx context.Context, key string) (State, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if st, ok := m.saved[key]; ok {
		return st, nil
	}
	return nil, context.Canceled
}

type chanBus struct {
	mu   sync.Mutex
	subs map[string]chan *Message
}

func (b *chanBus) Publish(ctx context.Context, topic string, msg *Message) error {
	b.mu.Lock()
	ch := b.subs[topic]
	b.mu.Unlock()
	if ch == nil {
		return nil
	}
	ch <- msg
	return nil
}
func (b *chanBus) Subscribe(ctx context.Context, topic string) (<-chan *Message, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ch := make(chan *Message, 10)
	b.subs[topic] = ch
	return ch, nil
}

func TestRegression10_DependencyInjection(t *testing.T) {
	store := &memStore{saved: map[string]State{"ag1": &memState{data: []byte("old")}}}
	bus := &chanBus{subs: map[string]chan *Message{}}
	got := make(chan *Message, 1)
	a, err := NewBaseAgentWithOptions(AgentConfig{ID: "ag1", Type: "t"},
		WithStateManager(store), WithMessageBus(bus),
		WithCapabilities(Capability{Name: "pump"}),
		WithMessageHandler(func(ctx context.Context, m *Message) error { got <- m; return nil }))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := a.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	if st, _ := a.GetState(ctx); st == nil {
		t.Fatal("state not loaded from injected StateManager")
	}
	if caps := a.Capabilities(); len(caps) != 1 || caps[0].Name != "pump" {
		t.Fatalf("caps=%v", caps)
	}
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Send(ctx, a.InboxTopic(), &Message{ID: "m1", Type: "task"}); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-got:
		if m.ID != "m1" || m.From != "ag1" {
			t.Fatalf("msg=%+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("handler not called")
	}
	_ = a.SetState(ctx, &memState{data: []byte("new")})
	_ = a.Stop(ctx)
	if st := store.saved["ag1"].(*memState); string(st.data) != "new" {
		t.Fatalf("state not persisted: %s", st.data)
	}
	if err := a.HandleMessage(ctx, &Message{}); err == nil {
		t.Fatal("stopped agent accepted a message")
	}

	// конфигурация задана, а зависимость не инжектирована — явная ошибка
	b, _ := NewBaseAgent(AgentConfig{Type: "t", StateManagerConfig: map[string]interface{}{"backend": "redis"}})
	if err := b.Initialize(context.Background()); err == nil {
		t.Fatal("missing injected StateManager not reported")
	}
}
