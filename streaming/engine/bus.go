package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/ciriycpro/maif/messaging"
	"github.com/ciriycpro/maif/streaming"
)

// BusSource — streaming.Source поверх подписки messaging.MessageBus
// (Kafka/RabbitMQ/NATS). Элемент — *messaging.Message. После Read
// сообщение фиксируется (Commit offset+1 для Kafka-подобных шин — задаёт
// CommitOffset).
type BusSource struct {
	bus           messaging.MessageBus
	topic, group  string
	ch            <-chan *messaging.Message
	Idle          time.Duration // Read возвращает io.EOF после простоя (0 — ждать бесконечно)
	CommitOffset  func(m *messaging.Message) int64
	commitEnabled bool
}

// NewBusSource подписывается на topic в группе group.
func NewBusSource(ctx context.Context, bus messaging.MessageBus, topic, group string) (*BusSource, error) {
	ch, err := bus.Subscribe(ctx, topic, group)
	if err != nil {
		return nil, err
	}
	return &BusSource{bus: bus, topic: topic, group: group, ch: ch}, nil
}

// WithCommit включает фиксацию после чтения.
func (s *BusSource) WithCommit(offset func(m *messaging.Message) int64) *BusSource {
	s.CommitOffset, s.commitEnabled = offset, true
	return s
}

// Read — streaming.Source.
func (s *BusSource) Read(ctx context.Context) (interface{}, error) {
	var idle <-chan time.Time
	if s.Idle > 0 {
		t := time.NewTimer(s.Idle)
		defer t.Stop()
		idle = t.C
	}
	select {
	case m, ok := <-s.ch:
		if !ok {
			return nil, io.EOF
		}
		if s.commitEnabled {
			_ = s.bus.Commit(ctx, s.topic, s.group, s.CommitOffset(m))
		}
		return m, nil
	case <-idle:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// ReadBatch — streaming.Source.
func (s *BusSource) ReadBatch(ctx context.Context, max int) ([]interface{}, error) {
	var out []interface{}
	for len(out) < max {
		v, err := s.Read(ctx)
		if err != nil {
			if len(out) > 0 {
				return out, nil
			}
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// Close — отписка.
func (s *BusSource) Close(ctx context.Context) error { return s.bus.Unsubscribe(ctx, s.topic, s.group) }

// Metadata — streaming.Source.
func (s *BusSource) Metadata() streaming.SourceMetadata {
	return streaming.SourceMetadata{Type: "bus", Location: s.topic + "/" + s.group, Bounded: false}
}

// BusSink — streaming.Sink: элементы → JSON → публикация в topic.
type BusSink struct {
	bus   messaging.MessageBus
	topic string
	Key   func(v interface{}) string
	mu    sync.Mutex
	buf   []*messaging.Message
	Batch int // размер пачки публикации (по умолчанию 100)
}

// NewBusSink создаёт приёмник.
func NewBusSink(bus messaging.MessageBus, topic string) *BusSink {
	return &BusSink{bus: bus, topic: topic, Batch: 100}
}

func (s *BusSink) encode(v interface{}) (*messaging.Message, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("bus sink: %w", err)
	}
	m := &messaging.Message{Value: b, Partition: -1, Timestamp: time.Now()}
	if s.Key != nil {
		m.Key = s.Key(v)
	}
	return m, nil
}

// Write — streaming.Sink.
func (s *BusSink) Write(ctx context.Context, v interface{}) error {
	m, err := s.encode(v)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.buf = append(s.buf, m)
	full := len(s.buf) >= s.Batch
	s.mu.Unlock()
	if full {
		return s.Flush(ctx)
	}
	return nil
}

// WriteBatch — streaming.Sink.
func (s *BusSink) WriteBatch(ctx context.Context, vs []interface{}) error {
	for _, v := range vs {
		if err := s.Write(ctx, v); err != nil {
			return err
		}
	}
	return nil
}

// Flush — streaming.Sink.
func (s *BusSink) Flush(ctx context.Context) error {
	s.mu.Lock()
	buf := s.buf
	s.buf = nil
	s.mu.Unlock()
	if len(buf) == 0 {
		return nil
	}
	return s.bus.PublishBatch(ctx, s.topic, buf)
}

// Close — streaming.Sink.
func (s *BusSink) Close(ctx context.Context) error { return s.Flush(ctx) }

// SliceSink — приёмник в память (тесты, отладка).
type SliceSink struct {
	mu    sync.Mutex
	Items []interface{}
}

// Write — streaming.Sink.
func (s *SliceSink) Write(ctx context.Context, v interface{}) error {
	s.mu.Lock()
	s.Items = append(s.Items, v)
	s.mu.Unlock()
	return nil
}

// WriteBatch — streaming.Sink.
func (s *SliceSink) WriteBatch(ctx context.Context, vs []interface{}) error {
	for _, v := range vs {
		_ = s.Write(ctx, v)
	}
	return nil
}

// Flush — streaming.Sink.
func (s *SliceSink) Flush(ctx context.Context) error { return nil }

// Close — streaming.Sink.
func (s *SliceSink) Close(ctx context.Context) error { return nil }

var (
	_ streaming.Source = (*BusSource)(nil)
	_ streaming.Sink   = (*BusSink)(nil)
	_ streaming.Sink   = (*SliceSink)(nil)
)
