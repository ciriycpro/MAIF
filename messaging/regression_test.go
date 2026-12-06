package messaging

// Регрессионные тесты KafkaBus. Брокер не
// нужен: librdkafka создаёт producer/consumer и проверяет конфигурацию
// локально, соединение устанавливается асинхронно.

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func typicalConfig() BusConfig {
	return BusConfig{
		Backend:  "kafka",
		Brokers:  []string{"127.0.0.1:1"}, // брокера нет — не нужен
		ClientID: "maif-test",
		ProducerConfig: ProducerConfig{
			Acks: -1, CompressionType: "snappy", Idempotent: true,
			MaxRetries: 3, RetryBackoff: 100 * time.Millisecond, BatchSize: 16384, LingerMs: 5,
		},
		ConsumerConfig: ConsumerConfig{
			GroupID: "g", OffsetReset: "earliest", SessionTimeout: 10 * time.Second, MaxPollRecords: 500,
		},
	}
}

// Connect проходит с конфигурацией по умолчанию: в ConfigMap уходят
// только заданные поля допустимых типов.
func TestRegression11_ConnectFails(t *testing.T) {
	for name, cfg := range map[string]BusConfig{
		"typical": typicalConfig(),
		"minimal": {Backend: "kafka", Brokers: []string{"127.0.0.1:1"}},
	} {
		kb, _ := NewKafkaBus(cfg)
		if err := kb.Connect(context.Background()); err != nil {
			t.Errorf("%s config: Connect failed: %v", name, err)
			continue
		}
		_ = kb.Disconnect(context.Background())
	}
}

// Subscribe создаёт consumer; после Unsubscribe цикл чтения завершается
// и закрывает канал.
func TestRegression12_SubscribeAndUnsubscribe(t *testing.T) {
	kb, _ := NewKafkaBus(typicalConfig())
	if err := kb.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer kb.Disconnect(context.Background())
	ch, err := kb.Subscribe(context.Background(), "maif-test", "g")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if err := kb.Unsubscribe(context.Background(), "maif-test", "g"); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("unexpected message")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("consume loop still running after Unsubscribe (channel not closed)")
	}
}

// GetOffset на неподключённой шине возвращает ошибку соединения.
func TestRegression03_GetOffsetNotImplemented(t *testing.T) {
	kb, _ := NewKafkaBus(BusConfig{Backend: "kafka", Brokers: []string{"127.0.0.1:1"}})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err := kb.GetOffset(ctx, "t", "g")
	if err != nil && strings.Contains(err.Error(), "not implemented") {
		t.Fatalf("GetOffset is a stub: %v", err)
	}
	if err == nil {
		t.Fatal("GetOffset on a disconnected bus must fail")
	}
}

// fakeReader отдаёт n сообщений, затем таймауты.
type fakeReader struct {
	n, i int32
}

func (f *fakeReader) ReadMessage(timeout time.Duration) (*kafka.Message, error) {
	if atomic.AddInt32(&f.i, 1) > f.n {
		time.Sleep(time.Millisecond)
		return nil, kafka.NewError(kafka.ErrTimedOut, "timeout", false)
	}
	topic := "t"
	return &kafka.Message{TopicPartition: kafka.TopicPartition{Topic: &topic}, Value: []byte("x")}, nil
}

// При заполненном канале сообщения не теряются (обратное давление).
func TestRegression02_ConsumeDropsWhenChannelFull(t *testing.T) {
	kb, _ := NewKafkaBus(BusConfig{Backend: "kafka"})
	const total = 300
	msgChan := make(chan *Message, 100) // как в Subscribe
	ctx, cancel := context.WithCancel(context.Background())
	stop := make(chan struct{})
	go kb.consumeMessages(ctx, &fakeReader{n: total}, msgChan, stop)

	time.Sleep(200 * time.Millisecond) // медленный получатель: канал заполняется
	got := 0
	deadline := time.After(3 * time.Second)
loop:
	for got < total {
		select {
		case <-msgChan:
			got++
		case <-deadline:
			break loop
		}
	}
	cancel()
	if got != total {
		t.Fatalf("delivered %d of %d messages: %d silently dropped", got, total, total-got)
	}
}

// Ошибка, не являющаяся kafka.Error, не должна вызывать panic.
type errReader struct{ calls int32 }

func (e *errReader) ReadMessage(time.Duration) (*kafka.Message, error) {
	atomic.AddInt32(&e.calls, 1)
	time.Sleep(time.Millisecond)
	return nil, context.DeadlineExceeded
}

func TestRegression14_NonKafkaErrorPanics(t *testing.T) {
	kb, _ := NewKafkaBus(BusConfig{Backend: "kafka"})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan interface{}, 1)
	go func() {
		defer func() { done <- recover() }()
		kb.consumeMessages(ctx, &errReader{}, make(chan *Message, 1), make(chan struct{}))
	}()
	if p := <-done; p != nil {
		t.Fatalf("panic in consume loop: %v", p)
	}
}

// Admin-операции до Connect не должны падать на nil producer.
func TestRegression15_AdminBeforeConnectPanics(t *testing.T) {
	kb, _ := NewKafkaBus(BusConfig{Backend: "kafka"})
	defer func() {
		if p := recover(); p != nil {
			t.Fatalf("panic: %v", p)
		}
	}()
	if _, err := kb.TopicExists(context.Background(), "t"); err == nil {
		t.Fatal("TopicExists before Connect must fail")
	}
}
