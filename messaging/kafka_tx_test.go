package messaging

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

)

func kafkaCfg(t *testing.T) BusConfig {
	brokers := os.Getenv("MAIF_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("MAIF_KAFKA_BROKERS not set")
	}
	cfg := typicalConfig()
	cfg.Brokers = strings.Split(brokers, ",")
	return cfg
}

// Транзакции: зафиксированная транзакция видна read_committed, отменённая — нет.
func TestKafka_Transactions(t *testing.T) {
	cfg := kafkaCfg(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	topic := fmt.Sprintf("maif-tx-%d", time.Now().UnixNano())
	pcfg := cfg
	pcfg.ProducerConfig.TransactionalID = "maif-tx-test-" + topic
	prod, _ := NewKafkaBus(pcfg)
	if err := prod.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer prod.Disconnect(context.Background())
	if err := prod.CreateTopic(ctx, topic, TopicConfig{Partitions: 1, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	if err := prod.Transact(ctx, func(tx *KafkaTx) error {
		for i := 0; i < 5; i++ {
			if err := tx.Publish(topic, &Message{Key: "c", Value: []byte(fmt.Sprint("committed-", i)), Partition: -1}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("business failure")
	if err := prod.Transact(ctx, func(tx *KafkaTx) error {
		for i := 0; i < 5; i++ {
			_ = tx.Publish(topic, &Message{Key: "a", Value: []byte(fmt.Sprint("aborted-", i)), Partition: -1})
		}
		// сообщения записаны в лог брокера, затем транзакция откатывается
		if err := tx.Flush(ctx); err != nil {
			return err
		}
		return boom
	}); !errors.Is(err, boom) {
		t.Fatalf("abort: %v", err)
	}
	if err := prod.Transact(ctx, func(tx *KafkaTx) error {
		return tx.Publish(topic, &Message{Key: "c", Value: []byte("committed-last"), Partition: -1})
	}); err != nil {
		t.Fatal(err)
	}
	read := func(iso string) []string {
		c := cfg
		c.ConsumerConfig.IsolationLevel = iso
		kb, _ := NewKafkaBus(c)
		if err := kb.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		defer kb.Disconnect(context.Background())
		ch, err := kb.Subscribe(ctx, topic, "g-"+iso)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		idle := time.NewTimer(8 * time.Second)
		for {
			select {
			case m := <-ch:
				got = append(got, string(m.Value))
				idle.Reset(2 * time.Second)
			case <-idle.C:
				return got
			}
		}
	}
	committed := read("read_committed")
	if len(committed) != 6 || strings.Contains(strings.Join(committed, ","), "aborted") {
		t.Fatalf("read_committed saw %v", committed)
	}
	all := read("read_uncommitted")
	if len(all) != 11 {
		t.Fatalf("read_uncommitted saw %d messages: %v", len(all), all)
	}
	t.Logf("read_committed: %d messages, read_uncommitted: %d (aborted visible only uncommitted)", len(committed), len(all))
	plain, _ := NewKafkaBus(cfg)
	_ = plain.Connect(ctx)
	defer plain.Disconnect(context.Background())
	if err := plain.Transact(ctx, func(*KafkaTx) error { return nil }); err == nil {
		t.Fatal("Transact without TransactionalID accepted")
	}
}
