// Package bustest — общий набор проверок messaging.MessageBus (контракт
// интерфейса депоната) для адаптеров Kafka, RabbitMQ, NATS.
package bustest

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/ciriycpro/maif/messaging"
)

// Options — параметры прогона.
type Options struct {
	Topic string
	// CommitNext — Commit(offset) Kafka-стиля: следующий offset (last+1);
	// для RabbitMQ/NATS — номер последнего обработанного.
	CommitNext bool
	Settle     time.Duration // пауза после подписки (ребаланс Kafka)
}

// Run — публикация, группы (распределение и широковещание), порядок, без
// потерь при медленном получателе, Commit/GetOffset, Unsubscribe, Health.
func Run(t *testing.T, mk func() messaging.MessageBus, o Options) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	pub := mk()
	if err := pub.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer pub.Disconnect(context.Background())
	if err := pub.CreateTopic(ctx, o.Topic, messaging.TopicConfig{Partitions: 1, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	if ok, err := pub.TopicExists(ctx, o.Topic); err != nil || !ok {
		t.Fatalf("TopicExists %v %v", ok, err)
	}
	if ok, _ := pub.TopicExists(ctx, o.Topic+".missing"); ok {
		t.Fatal("missing topic exists")
	}
	// две группы: каждая получает всё; в группе g1 — один потребитель
	subA, subB := mk(), mk()
	for _, s := range []messaging.MessageBus{subA, subB} {
		if err := s.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		defer s.Disconnect(context.Background())
	}
	chA, err := subA.Subscribe(ctx, o.Topic, "g1")
	if err != nil {
		t.Fatal(err)
	}
	chB, err := subB.Subscribe(ctx, o.Topic, "g2")
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(o.Settle)
	const n = 300
	var batch []*messaging.Message
	for i := 0; i < n; i++ {
		batch = append(batch, &messaging.Message{Key: fmt.Sprint(i), Value: []byte(fmt.Sprintf("m-%03d", i)), Partition: -1, Headers: map[string]string{"i": fmt.Sprint(i)}})
	}
	if err := pub.PublishBatch(ctx, o.Topic, batch[:n-1]); err != nil {
		t.Fatal(err)
	}
	if err := pub.Publish(ctx, o.Topic, batch[n-1]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond) // медленный получатель: буфер 100 переполнен
	recv := func(ch <-chan *messaging.Message, name string) *messaging.Message {
		var got []string
		var last *messaging.Message
		for len(got) < n {
			select {
			case m, ok := <-ch:
				if !ok {
					t.Fatalf("%s: channel closed after %d", name, len(got))
				}
				got = append(got, string(m.Value))
				if m.Headers["i"] == "" || m.Key == "" {
					t.Fatalf("%s: headers/key lost: %+v", name, m)
				}
				last = m
			case <-ctx.Done():
				t.Fatalf("%s: received %d of %d", name, len(got), n)
			}
		}
		if !sort.StringsAreSorted(got) {
			t.Fatalf("%s: order broken", name)
		}
		return last
	}
	lastA := recv(chA, "g1")
	recv(chB, "g2")
	off := lastA.Offset
	if o.CommitNext {
		off++
	}
	if err := subA.Commit(ctx, o.Topic, "g1", off); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, err := subA.GetOffset(ctx, o.Topic, "g1")
		if err == nil && got == off {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("GetOffset=%d,%v want %d", got, err, off)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := subA.Unsubscribe(ctx, o.Topic, "g1"); err != nil {
		t.Fatal(err)
	}
	select {
	case _, ok := <-chA:
		if ok {
			t.Fatal("message after Unsubscribe")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("channel not closed after Unsubscribe")
	}
	if h, _ := pub.Health(ctx); !h.Connected {
		t.Fatalf("health %+v", h)
	}
	if err := pub.DeleteTopic(ctx, o.Topic); err != nil {
		t.Fatal(err)
	}
}
