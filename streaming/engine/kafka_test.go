package engine

// Эквивалент Kafka Streams на Go: topic → окно (tumbling, по времени
// события) → GroupBy/Sum → topic, на реальном брокере Kafka.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ciriycpro/maif/messaging"
	"github.com/ciriycpro/maif/streaming"
)

func TestKafkaStreamsEquivalent(t *testing.T) {
	brokers := os.Getenv("MAIF_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("MAIF_KAFKA_BROKERS not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cfg := messaging.BusConfig{Backend: "kafka", Brokers: strings.Split(brokers, ","), ClientID: "maif-streams",
		ConsumerConfig: messaging.ConsumerConfig{OffsetReset: "earliest"}}
	bus, _ := messaging.NewKafkaBus(cfg)
	if err := bus.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer bus.Disconnect(context.Background())
	in, out := fmt.Sprintf("maif-ev-%d", time.Now().UnixNano()), fmt.Sprintf("maif-win-%d", time.Now().UnixNano())
	for _, tp := range []string{in, out} {
		if err := bus.CreateTopic(ctx, tp, messaging.TopicConfig{Partitions: 1, ReplicationFactor: 1}); err != nil {
			t.Fatal(err)
		}
	}
	// 20 событий: 2 агента, по 1 с — 4 окна по 5 с на агента
	var msgs []*messaging.Message
	for i := 0; i < 20; i++ {
		b, _ := json.Marshal(map[string]any{"agent": []string{"pump", "gas"}[i%2], "v": float64(i), "ts": t0.Add(time.Duration(i) * time.Second)})
		msgs = append(msgs, &messaging.Message{Value: b, Partition: -1})
	}
	if err := bus.PublishBatch(ctx, in, msgs); err != nil {
		t.Fatal(err)
	}
	src, err := NewBusSource(ctx, bus, in, "maif-streams-app")
	if err != nil {
		t.Fatal(err)
	}
	src.Idle = 6 * time.Second // ограниченный прогон: конец входа по простою
	type rec struct {
		Agent string    `json:"agent"`
		V     float64   `json:"v"`
		TS    time.Time `json:"ts"`
	}
	s := FromSource(ctx, src)
	parsed, _ := s.Map(ctx, func(ctx context.Context, e interface{}) (interface{}, error) {
		var r rec
		return r, json.Unmarshal(e.(*messaging.Message).Value, &r)
	})
	w, _ := parsed.Window(ctx, streaming.WindowSpec{Type: streaming.TumblingWindow, Size: 5 * time.Second,
		TimestampExtractor: func(ctx context.Context, e interface{}) (time.Time, error) { return e.(rec).TS, nil }})
	g, _ := w.GroupBy(ctx, func(ctx context.Context, e interface{}) (string, error) { return e.(rec).Agent, nil })
	agg, _ := g.Map(ctx, func(ctx context.Context, e interface{}) (interface{}, error) {
		wr := e.(WindowResult)
		sum := 0.0
		for _, x := range wr.Value.([]interface{}) {
			sum += x.(rec).V
		}
		return map[string]any{"agent": wr.Window.Key, "window_start": wr.Window.Start, "count": wr.Window.Count, "sum": sum}, nil
	})
	sink := NewBusSink(bus, out)
	if err := agg.Sink(ctx, sink); err != nil {
		t.Fatal(err)
	}
	rd, _ := messaging.NewKafkaBus(cfg)
	_ = rd.Connect(ctx)
	defer rd.Disconnect(context.Background())
	ch, err := rd.Subscribe(ctx, out, "verify")
	if err != nil {
		t.Fatal(err)
	}
	var got []map[string]any
	for len(got) < 8 {
		select {
		case m := <-ch:
			var r map[string]any
			_ = json.Unmarshal(m.Value, &r)
			got = append(got, r)
		case <-ctx.Done():
			t.Fatalf("got %d windows: %v", len(got), got)
		}
	}
	// первое окно [0,5): gas = 1+3 = 4 (2 события), pump = 0+2+4 = 6 (3 события)
	if got[0]["agent"] != "gas" || got[0]["sum"] != 4.0 || got[1]["agent"] != "pump" || got[1]["sum"] != 6.0 || got[1]["count"] != 3.0 {
		t.Fatalf("windows %v", got[:2])
	}
}
