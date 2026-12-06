// Package nats — адаптер messaging.MessageBus к NATS JetStream
// (github.com/nats-io/nats.go/jetstream).
//
// Модель: топик МАИФ = subject и stream (имя stream — топик в верхнем
// регистре, точки → "_"); группа потребителей = durable pull-consumer
// (одна группа — распределение, разные — каждая получает всё); Offset =
// номер сообщения в stream; Commit(offset) = ack всех полученных ≤ offset;
// GetOffset = ack floor потребителя.
package nats

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/ciriycpro/maif/messaging"
)

// HeaderKey — заголовок, в котором переносится Message.Key.
const HeaderKey = "Maif-Key"

type sub struct {
	cons    jetstream.Consumer
	cc      jetstream.ConsumeContext
	out     chan *messaging.Message
	mu      sync.Mutex
	pending map[uint64]jetstream.Msg
	done    chan struct{}
	cancel  context.CancelFunc
}

// Bus — MessageBus на NATS JetStream.
type Bus struct {
	cfg     messaging.BusConfig
	mu      sync.Mutex
	nc      *natsgo.Conn
	js      jetstream.JetStream
	streams map[string]bool
	subs    map[string]*sub
}

// New — Brokers = nats://host:4222.
func New(cfg messaging.BusConfig) (*Bus, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("nats: server URL required")
	}
	return &Bus{cfg: cfg, streams: map[string]bool{}, subs: map[string]*sub{}}, nil
}

// StreamName — имя stream для топика.
func StreamName(topic string) string {
	return strings.ToUpper(strings.NewReplacer(".", "_", "*", "_", ">", "_", " ", "_").Replace(topic))
}

// Connect — соединение и JetStream-контекст.
func (b *Bus) Connect(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.nc != nil {
		return errors.New("nats: already connected")
	}
	opts := []natsgo.Option{natsgo.Name(b.cfg.ClientID)}
	if b.cfg.Auth.Username != "" {
		opts = append(opts, natsgo.UserInfo(b.cfg.Auth.Username, b.cfg.Auth.Password))
	}
	if b.cfg.Auth.Token != "" {
		opts = append(opts, natsgo.Token(b.cfg.Auth.Token))
	}
	nc, err := natsgo.Connect(strings.Join(b.cfg.Brokers, ","), opts...)
	if err != nil {
		return err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return err
	}
	b.nc, b.js = nc, js
	return nil
}

// Disconnect — остановка подписок и соединения (drain).
func (b *Bus) Disconnect(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	for k, s := range b.subs {
		stop(s)
		delete(b.subs, k)
	}
	if b.nc == nil {
		return nil
	}
	err := b.nc.Drain()
	b.nc, b.js = nil, nil
	return err
}

func (b *Bus) ensureStream(ctx context.Context, topic string, cfg messaging.TopicConfig) error {
	if b.streams[topic] {
		return nil
	}
	sc := jetstream.StreamConfig{Name: StreamName(topic), Subjects: []string{topic}, Storage: jetstream.FileStorage}
	if cfg.RetentionMs > 0 {
		sc.MaxAge = time.Duration(cfg.RetentionMs) * time.Millisecond
	}
	if cfg.ReplicationFactor > 0 {
		sc.Replicas = int(cfg.ReplicationFactor)
	}
	if cfg.MaxMessageBytes > 0 {
		sc.MaxMsgSize = cfg.MaxMessageBytes
	}
	if _, err := b.js.CreateOrUpdateStream(ctx, sc); err != nil {
		return err
	}
	b.streams[topic] = true
	return nil
}

// Publish — публикация с подтверждением JetStream (PubAck).
func (b *Bus) Publish(ctx context.Context, topic string, msg *messaging.Message) error {
	return b.PublishBatch(ctx, topic, []*messaging.Message{msg})
}

// PublishBatch — асинхронная публикация пачки, ожидание всех PubAck.
func (b *Bus) PublishBatch(ctx context.Context, topic string, msgs []*messaging.Message) error {
	b.mu.Lock()
	if b.js == nil {
		b.mu.Unlock()
		return errors.New("nats: not connected")
	}
	if err := b.ensureStream(ctx, topic, messaging.TopicConfig{}); err != nil {
		b.mu.Unlock()
		return err
	}
	js := b.js
	b.mu.Unlock()
	futures := make([]jetstream.PubAckFuture, 0, len(msgs))
	for _, m := range msgs {
		nm := natsgo.NewMsg(topic)
		nm.Data = m.Value
		for k, v := range m.Headers {
			nm.Header.Set(k, v)
		}
		if m.Key != "" {
			nm.Header.Set(HeaderKey, m.Key)
		}
		f, err := js.PublishMsgAsync(nm)
		if err != nil {
			return err
		}
		futures = append(futures, f)
	}
	for _, f := range futures {
		select {
		case <-f.Ok():
		case err := <-f.Err():
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func skey(topic, group string) string { return topic + "|" + group }

// Subscribe — durable pull-consumer группы.
func (b *Bus) Subscribe(ctx context.Context, topic, group string) (<-chan *messaging.Message, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.js == nil {
		return nil, errors.New("nats: not connected")
	}
	k := skey(topic, group)
	if _, ok := b.subs[k]; ok {
		return nil, fmt.Errorf("nats: already subscribed to %s/%s", topic, group)
	}
	if err := b.ensureStream(ctx, topic, messaging.TopicConfig{}); err != nil {
		return nil, err
	}
	policy := jetstream.DeliverAllPolicy
	if b.cfg.ConsumerConfig.OffsetReset == "latest" {
		policy = jetstream.DeliverNewPolicy
	}
	cons, err := b.js.CreateOrUpdateConsumer(ctx, StreamName(topic), jetstream.ConsumerConfig{
		Durable: group, AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: policy, AckWait: 30 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	sctx, cancel := context.WithCancel(context.Background())
	s := &sub{cons: cons, out: make(chan *messaging.Message, 100), pending: map[uint64]jetstream.Msg{}, done: make(chan struct{}), cancel: cancel}
	in := make(chan jetstream.Msg, 100)
	cc, err := cons.Consume(func(m jetstream.Msg) {
		select {
		case in <- m:
		case <-sctx.Done():
		}
	})
	if err != nil {
		cancel()
		return nil, err
	}
	s.cc = cc
	auto := b.cfg.ConsumerConfig.AutoCommit
	go func() {
		defer close(s.done)
		defer close(s.out)
		for {
			select {
			case <-sctx.Done():
				return
			case <-ctx.Done():
				return
			case m := <-in:
				md, err := m.Metadata()
				if err != nil {
					continue
				}
				out := &messaging.Message{Topic: topic, Value: m.Data(), Offset: int64(md.Sequence.Stream), Partition: -1,
					Timestamp: md.Timestamp, Headers: map[string]string{}}
				for hk := range m.Headers() {
					if hk == HeaderKey {
						out.Key = m.Headers().Get(hk)
					} else {
						out.Headers[hk] = m.Headers().Get(hk)
					}
				}
				if auto {
					_ = m.Ack()
				} else {
					s.mu.Lock()
					s.pending[md.Sequence.Stream] = m
					s.mu.Unlock()
				}
				select {
				case s.out <- out:
				case <-sctx.Done():
					return
				}
			}
		}
	}()
	b.subs[k] = s
	return s.out, nil
}

func stop(s *sub) {
	s.cc.Stop()
	s.cancel()
	<-s.done
}

// Unsubscribe — остановка потребителя (durable сохраняется на сервере).
func (b *Bus) Unsubscribe(ctx context.Context, topic, group string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	s, ok := b.subs[skey(topic, group)]
	if !ok {
		return fmt.Errorf("nats: not subscribed to %s/%s", topic, group)
	}
	stop(s)
	delete(b.subs, skey(topic, group))
	return nil
}

// CreateTopic — stream.
func (b *Bus) CreateTopic(ctx context.Context, topic string, cfg messaging.TopicConfig) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.js == nil {
		return errors.New("nats: not connected")
	}
	return b.ensureStream(ctx, topic, cfg)
}

// DeleteTopic — удаление stream.
func (b *Bus) DeleteTopic(ctx context.Context, topic string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.js == nil {
		return errors.New("nats: not connected")
	}
	delete(b.streams, topic)
	return b.js.DeleteStream(ctx, StreamName(topic))
}

// TopicExists — наличие stream.
func (b *Bus) TopicExists(ctx context.Context, topic string) (bool, error) {
	b.mu.Lock()
	js := b.js
	b.mu.Unlock()
	if js == nil {
		return false, errors.New("nats: not connected")
	}
	_, err := js.Stream(ctx, StreamName(topic))
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return false, nil
	}
	return err == nil, err
}

// GetOffset — ack floor (номер в stream) durable-потребителя группы.
func (b *Bus) GetOffset(ctx context.Context, topic, group string) (int64, error) {
	b.mu.Lock()
	js := b.js
	b.mu.Unlock()
	if js == nil {
		return 0, errors.New("nats: not connected")
	}
	c, err := js.Consumer(ctx, StreamName(topic), group)
	if err != nil {
		return 0, err
	}
	info, err := c.Info(ctx)
	if err != nil {
		return 0, err
	}
	return int64(info.AckFloor.Stream), nil
}

// Commit — ack всех полученных сообщений с номером ≤ offset.
func (b *Bus) Commit(ctx context.Context, topic, group string, offset int64) error {
	b.mu.Lock()
	s, ok := b.subs[skey(topic, group)]
	b.mu.Unlock()
	if !ok {
		return fmt.Errorf("nats: not subscribed to %s/%s", topic, group)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for seq, m := range s.pending {
		if seq <= uint64(offset) {
			if err := m.DoubleAck(ctx); err != nil {
				return err
			}
			delete(s.pending, seq)
		}
	}
	return nil
}

// Health — состояние соединения.
func (b *Bus) Health(ctx context.Context) (*messaging.HealthStatus, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	h := &messaging.HealthStatus{Brokers: b.cfg.Brokers, LastCheck: time.Now(), Topics: len(b.streams)}
	if b.nc != nil {
		h.Connected = b.nc.IsConnected()
		if rtt, err := b.nc.RTT(); err == nil {
			h.Latency.ProduceP50 = rtt
		}
	}
	return h, nil
}

var _ messaging.MessageBus = (*Bus)(nil)
