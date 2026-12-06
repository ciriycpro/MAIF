package messaging

// Интеграционный тест с реальным брокером. Запуск:
//   MAIF_KAFKA_BROKERS=127.0.0.1:9092 go test -race -run Integration ./messaging/

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func TestKafkaIntegration(t *testing.T) {
	brokers := os.Getenv("MAIF_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("MAIF_KAFKA_BROKERS not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cfg := typicalConfig()
	cfg.Brokers = strings.Split(brokers, ",")
	kb, _ := NewKafkaBus(cfg)
	if err := kb.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer kb.Disconnect(context.Background())

	topic := fmt.Sprintf("maif-it-%d", time.Now().UnixNano())
	if err := kb.CreateTopic(ctx, topic, TopicConfig{Partitions: 1, ReplicationFactor: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if ok, err := kb.TopicExists(ctx, topic); err != nil || !ok {
		t.Fatalf("TopicExists(created)=%v,%v", ok, err)
	}
	if ok, err := kb.TopicExists(ctx, topic+"-missing"); err != nil || ok {
		t.Fatalf("TopicExists(missing)=%v,%v", ok, err)
	}

	const total = 500
	batch := make([]*Message, 0, total)
	for i := 0; i < total; i++ {
		batch = append(batch, &Message{Key: fmt.Sprint(i), Value: []byte(fmt.Sprintf("m-%d", i)), Partition: -1, Headers: map[string]string{"i": fmt.Sprint(i)}})
	}
	start := time.Now()
	if err := kb.PublishBatch(ctx, topic, batch); err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}
	if err := kb.Publish(ctx, topic, &Message{Key: "x", Value: []byte("single"), Partition: -1}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	t.Logf("produced %d in %v", total+1, time.Since(start))

	ch, err := kb.Subscribe(ctx, topic, "maif-it-group")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	time.Sleep(2 * time.Second) // медленный получатель: канал (100) переполняется
	var last *Message
	got := 0
	for got < total+1 {
		select {
		case m, ok := <-ch:
			if !ok {
				t.Fatalf("channel closed after %d", got)
			}
			if got < total && string(m.Value) != fmt.Sprintf("m-%d", got) {
				t.Fatalf("order/loss: #%d = %s", got, m.Value)
			}
			got++
			last = m
		case <-ctx.Done():
			t.Fatalf("received %d of %d", got, total+1)
		}
	}
	t.Logf("consumed %d (no drops with slow receiver)", got)

	if err := kb.Commit(ctx, topic, "maif-it-group", last.Offset+1); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	off, err := kb.GetOffset(ctx, topic, "maif-it-group")
	if err != nil || off != last.Offset+1 {
		t.Fatalf("GetOffset=%d,%v want %d", off, err, last.Offset+1)
	}
	t.Logf("committed and read back offset %d", off)

	if err := kb.Unsubscribe(ctx, topic, "maif-it-group"); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	if err := kb.DeleteTopic(ctx, topic); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}
	h, _ := kb.Health(ctx)
	if !h.Connected {
		t.Fatalf("health %+v", h)
	}
}
