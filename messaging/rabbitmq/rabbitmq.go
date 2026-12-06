// Package rabbitmq — адаптер messaging.MessageBus к RabbitMQ (AMQP 0-9-1,
// github.com/rabbitmq/amqp091-go).
//
// Модель: топик МАИФ = fanout-exchange; группа потребителей = durable-очередь
// "<topic>.<group>", привязанная к exchange (одна группа — конкурирующие
// потребители, разные группы — каждая получает все сообщения, как в Kafka).
// Публикация с publisher confirms. Offset сообщения = delivery tag канала
// подписки; Commit(offset) = basic.ack(offset, multiple=true).
package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/ciriycpro/maif/messaging"
)

// ErrNotSupported — операция не имеет смысла в модели RabbitMQ.
var ErrNotSupported = errors.New("rabbitmq: operation not supported")

type sub struct {
	ch     *amqp.Channel
	tag    string
	out    chan *messaging.Message
	done   chan struct{}
	mu     sync.Mutex
	acked  uint64
	cancel context.CancelFunc
}

// Bus — MessageBus на RabbitMQ.
type Bus struct {
	cfg  messaging.BusConfig
	mu   sync.Mutex
	conn *amqp.Connection
	pub  *amqp.Channel
	subs map[string]*sub
}

// New — Brokers[0] = amqp://user:pass@host:5672/vhost.
func New(cfg messaging.BusConfig) (*Bus, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("rabbitmq: broker URL required")
	}
	return &Bus{cfg: cfg, subs: map[string]*sub{}}, nil
}

// Connect — соединение и канал публикации в режиме confirm.
func (b *Bus) Connect(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.conn != nil {
		return errors.New("rabbitmq: already connected")
	}
	cfg := amqp.Config{Properties: amqp.Table{"connection_name": b.cfg.ClientID}}
	if b.cfg.Auth.Username != "" {
		cfg.SASL = []amqp.Authentication{&amqp.PlainAuth{Username: b.cfg.Auth.Username, Password: b.cfg.Auth.Password}}
	}
	conn, err := amqp.DialConfig(b.cfg.Brokers[0], cfg)
	if err != nil {
		return err
	}
	ch, err := conn.Channel()
	if err == nil {
		err = ch.Confirm(false)
	}
	if err != nil {
		conn.Close()
		return err
	}
	b.conn, b.pub = conn, ch
	return nil
}

// Disconnect — закрывает подписки и соединение.
func (b *Bus) Disconnect(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	for k, s := range b.subs {
		b.stop(s)
		delete(b.subs, k)
	}
	if b.conn == nil {
		return nil
	}
	err := b.conn.Close()
	b.conn, b.pub = nil, nil
	return err
}

func (b *Bus) declare(ch *amqp.Channel, topic string) error {
	return ch.ExchangeDeclare(topic, amqp.ExchangeFanout, true, false, false, false, nil)
}

func toPublishing(m *messaging.Message) amqp.Publishing {
	h := amqp.Table{}
	for k, v := range m.Headers {
		h[k] = v
	}
	ts := m.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}
	return amqp.Publishing{Headers: h, Body: m.Value, Timestamp: ts, MessageId: m.Key, DeliveryMode: amqp.Persistent, ContentType: "application/octet-stream"}
}

// Publish — публикация с ожиданием подтверждения брокера.
func (b *Bus) Publish(ctx context.Context, topic string, msg *messaging.Message) error {
	return b.PublishBatch(ctx, topic, []*messaging.Message{msg})
}

// PublishBatch — все сообщения, затем ожидание всех подтверждений.
func (b *Bus) PublishBatch(ctx context.Context, topic string, msgs []*messaging.Message) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.pub == nil {
		return errors.New("rabbitmq: not connected")
	}
	if err := b.declare(b.pub, topic); err != nil {
		return err
	}
	confs := make([]*amqp.DeferredConfirmation, 0, len(msgs))
	for _, m := range msgs {
		c, err := b.pub.PublishWithDeferredConfirmWithContext(ctx, topic, m.Key, true, false, toPublishing(m))
		if err != nil {
			return err
		}
		confs = append(confs, c)
	}
	for _, c := range confs {
		ok, err := c.WaitContext(ctx)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("rabbitmq: publish nacked by broker")
		}
	}
	return nil
}

func key(topic, group string) string { return topic + "." + group }

// Subscribe — очередь группы, привязанная к exchange топика.
func (b *Bus) Subscribe(ctx context.Context, topic, group string) (<-chan *messaging.Message, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.conn == nil {
		return nil, errors.New("rabbitmq: not connected")
	}
	k := key(topic, group)
	if _, ok := b.subs[k]; ok {
		return nil, fmt.Errorf("rabbitmq: already subscribed to %s", k)
	}
	ch, err := b.conn.Channel()
	if err != nil {
		return nil, err
	}
	fail := func(err error) (<-chan *messaging.Message, error) { ch.Close(); return nil, err }
	if err := b.declare(ch, topic); err != nil {
		return fail(err)
	}
	if _, err := ch.QueueDeclare(k, true, false, false, false, nil); err != nil {
		return fail(err)
	}
	if err := ch.QueueBind(k, "", topic, false, nil); err != nil {
		return fail(err)
	}
	// prefetch — предел неподтверждённых доставок: при ручном Commit брокер
	// приостанавливает доставку, пока не подтверждено (семантика RabbitMQ).
	prefetch := b.cfg.ConsumerConfig.MaxPollRecords
	if prefetch <= 0 {
		prefetch = 1024
	}
	if err := ch.Qos(prefetch, 0, false); err != nil {
		return fail(err)
	}
	tag := fmt.Sprintf("maif-%s-%d", k, time.Now().UnixNano())
	dels, err := ch.Consume(k, tag, b.cfg.ConsumerConfig.AutoCommit, false, false, false, nil)
	if err != nil {
		return fail(err)
	}
	sctx, cancel := context.WithCancel(ctx)
	s := &sub{ch: ch, tag: tag, out: make(chan *messaging.Message, 100), done: make(chan struct{}), cancel: cancel}
	b.subs[k] = s
	go func() {
		defer close(s.done)
		defer close(s.out)
		for {
			select {
			case <-sctx.Done():
				return
			case d, ok := <-dels:
				if !ok {
					return
				}
				m := &messaging.Message{Topic: topic, Key: d.MessageId, Value: d.Body, Timestamp: d.Timestamp,
					Offset: int64(d.DeliveryTag), Partition: -1, Headers: map[string]string{}}
				for hk, hv := range d.Headers {
					m.Headers[hk] = fmt.Sprint(hv)
				}
				select { // доставка с обратным давлением (без потерь)
				case s.out <- m:
				case <-sctx.Done():
					return
				}
			}
		}
	}()
	return s.out, nil
}

func (b *Bus) stop(s *sub) {
	_ = s.ch.Cancel(s.tag, false)
	s.cancel()
	<-s.done
	_ = s.ch.Close()
}

// Unsubscribe — отмена потребителя (очередь группы сохраняется).
func (b *Bus) Unsubscribe(ctx context.Context, topic, group string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	s, ok := b.subs[key(topic, group)]
	if !ok {
		return fmt.Errorf("rabbitmq: not subscribed to %s", key(topic, group))
	}
	b.stop(s)
	delete(b.subs, key(topic, group))
	return nil
}

func (b *Bus) tmp(fn func(ch *amqp.Channel) error) error {
	b.mu.Lock()
	conn := b.conn
	b.mu.Unlock()
	if conn == nil {
		return errors.New("rabbitmq: not connected")
	}
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	return fn(ch)
}

// CreateTopic — durable fanout-exchange.
func (b *Bus) CreateTopic(ctx context.Context, topic string, _ messaging.TopicConfig) error {
	return b.tmp(func(ch *amqp.Channel) error { return b.declare(ch, topic) })
}

// DeleteTopic — удаление exchange.
func (b *Bus) DeleteTopic(ctx context.Context, topic string) error {
	return b.tmp(func(ch *amqp.Channel) error { return ch.ExchangeDelete(topic, false, false) })
}

// TopicExists — passive declare (ошибка 404 = нет).
func (b *Bus) TopicExists(ctx context.Context, topic string) (bool, error) {
	err := b.tmp(func(ch *amqp.Channel) error {
		return ch.ExchangeDeclarePassive(topic, amqp.ExchangeFanout, true, false, false, false, nil)
	})
	var ae *amqp.Error
	if errors.As(err, &ae) && ae.Code == amqp.NotFound {
		return false, nil
	}
	return err == nil, err
}

// GetOffset — последний подтверждённый (ack) delivery tag подписки группы.
func (b *Bus) GetOffset(ctx context.Context, topic, group string) (int64, error) {
	b.mu.Lock()
	s, ok := b.subs[key(topic, group)]
	b.mu.Unlock()
	if !ok {
		return 0, fmt.Errorf("%w: offsets exist only for an active subscription", ErrNotSupported)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return int64(s.acked), nil
}

// Commit — ack всех доставок до offset (delivery tag) включительно.
func (b *Bus) Commit(ctx context.Context, topic, group string, offset int64) error {
	b.mu.Lock()
	s, ok := b.subs[key(topic, group)]
	b.mu.Unlock()
	if !ok {
		return fmt.Errorf("rabbitmq: not subscribed to %s", key(topic, group))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if uint64(offset) <= s.acked {
		return nil
	}
	if err := s.ch.Ack(uint64(offset), true); err != nil {
		return err
	}
	s.acked = uint64(offset)
	return nil
}

// Health — состояние соединения.
func (b *Bus) Health(ctx context.Context) (*messaging.HealthStatus, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	h := &messaging.HealthStatus{Brokers: b.cfg.Brokers, LastCheck: time.Now(), Topics: len(b.subs)}
	h.Connected = b.conn != nil && !b.conn.IsClosed()
	return h, nil
}

var _ messaging.MessageBus = (*Bus)(nil)
