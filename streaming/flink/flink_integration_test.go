package flink

// Интеграция с реальным Flink 1.20 (JobManager + TaskManager + SQL Gateway)
// и Kafka: оконное SQL-задание (TUMBLE 5 с) над Kafka-топиком через
// flink-sql-connector-kafka; результат сверяется с исполнителем МАИФ
// streaming/engine на тех же событиях.
//
//	MAIF_FLINK_JM=http://127.0.0.1:8081 MAIF_FLINK_GW=http://127.0.0.1:8083 \
//	MAIF_KAFKA_BROKERS=127.0.0.1:9092 go test -run FlinkReal -v ./streaming/flink/

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ciriycpro/maif/messaging"
	"github.com/ciriycpro/maif/streaming"
	"github.com/ciriycpro/maif/streaming/engine"
)

type winKey struct {
	Agent string
	Start string
}

type winVal struct {
	Count int64
	Total float64
}

var base = time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)

const sqlTS = "2006-01-02 15:04:05.000"

type event struct {
	Agent string    `json:"agent"`
	V     float64   `json:"v"`
	TS    string    `json:"ts"`
	t     time.Time `json:"-"`
}

func testEvents() []event {
	var evs []event
	for i := 0; i < 20; i++ {
		t := base.Add(time.Duration(i) * time.Second)
		evs = append(evs, event{Agent: []string{"pump", "gas"}[i%2], V: float64(i), TS: t.Format(sqlTS), t: t})
	}
	// событие-«метроном»: продвигает водяной знак и закрывает последние окна
	t := base.Add(time.Minute)
	return append(evs, event{Agent: "flush", V: 0, TS: t.Format(sqlTS), t: t})
}

// expectedByEngine — те же окна, посчитанные исполнителем МАИФ.
func expectedByEngine(t *testing.T, evs []event) map[winKey]winVal {
	ctx := context.Background()
	ch := make(chan interface{}, len(evs))
	for _, e := range evs {
		ch <- e
	}
	close(ch)
	w, err := engine.FromChannel(ctx, ch).Window(ctx, streaming.WindowSpec{Type: streaming.TumblingWindow, Size: 5 * time.Second,
		AllowedLateness: time.Second,
		TimestampExtractor: func(ctx context.Context, e interface{}) (time.Time, error) { return e.(event).t, nil }})
	if err != nil {
		t.Fatal(err)
	}
	g, _ := w.GroupBy(ctx, func(ctx context.Context, e interface{}) (string, error) { return e.(event).Agent, nil })
	out, _ := g.ToChannel(ctx)
	res := map[winKey]winVal{}
	for v := range out {
		wr := v.(engine.WindowResult)
		if wr.Window.Key == "flush" {
			continue
		}
		sum := 0.0
		for _, x := range wr.Value.([]interface{}) {
			sum += x.(event).V
		}
		res[winKey{wr.Window.Key, wr.Window.Start.UTC().Format("2006-01-02 15:04:05")}] = winVal{wr.Window.Count, sum}
	}
	return res
}

func TestFlinkReal_TumblingWindowOverKafka(t *testing.T) {
	jm, gw, brokers := os.Getenv("MAIF_FLINK_JM"), os.Getenv("MAIF_FLINK_GW"), os.Getenv("MAIF_KAFKA_BROKERS")
	if jm == "" || gw == "" || brokers == "" {
		t.Skip("MAIF_FLINK_JM / MAIF_FLINK_GW / MAIF_KAFKA_BROKERS not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	c := &Client{JobManager: jm, SQLGateway: gw}
	ov, err := c.Overview(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Flink %s: %d taskmanagers, %d/%d slots free", ov.FlinkVersion, ov.TaskManagers, ov.SlotsAvailable, ov.SlotsTotal)
	if ov.TaskManagers < 1 || ov.SlotsAvailable < 1 {
		t.Fatal("no free task slots")
	}

	bus, _ := messaging.NewKafkaBus(messaging.BusConfig{Backend: "kafka", Brokers: strings.Split(brokers, ","), ClientID: "maif-flink-it",
		ConsumerConfig: messaging.ConsumerConfig{OffsetReset: "earliest"}})
	if err := bus.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer bus.Disconnect(context.Background())
	suffix := time.Now().UnixNano()
	in, out := fmt.Sprintf("maif-flink-in-%d", suffix), fmt.Sprintf("maif-flink-out-%d", suffix)
	for _, tp := range []string{in, out} {
		if err := bus.CreateTopic(ctx, tp, messaging.TopicConfig{Partitions: 1, ReplicationFactor: 1}); err != nil {
			t.Fatal(err)
		}
	}
	evs := testEvents()
	var msgs []*messaging.Message
	for _, e := range evs {
		b, _ := json.Marshal(e)
		msgs = append(msgs, &messaging.Message{Key: e.Agent, Value: b, Partition: -1})
	}
	if err := bus.PublishBatch(ctx, in, msgs); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	// адрес Kafka изнутри кластера Flink (в docker compose — kafka:29092)
	flinkBrokers := os.Getenv("MAIF_FLINK_KAFKA_BROKERS")
	if flinkBrokers == "" {
		flinkBrokers = brokers
	}
	res, err := c.ExecuteSQL(ctx, TumblingWindowJob(flinkBrokers, in, out, 5)...)
	if err != nil {
		t.Fatal(err)
	}
	if res.JobID == "" {
		t.Fatalf("no job id: %+v", res)
	}
	t.Logf("submitted Flink job %s in %v", res.JobID, time.Since(start))
	defer func() {
		if err := c.CancelJob(context.Background(), res.JobID); err != nil {
			t.Logf("cancel job: %v", err)
		}
	}()

	ch, err := bus.Subscribe(ctx, out, "maif-flink-verify")
	if err != nil {
		t.Fatal(err)
	}
	want := expectedByEngine(t, evs)
	got := map[winKey]winVal{}
	var firstAt time.Duration
	for len(got) < len(want) {
		select {
		case m := <-ch:
			var r struct {
				Agent       string  `json:"agent"`
				WindowStart string  `json:"window_start"`
				Cnt         int64   `json:"cnt"`
				Total       float64 `json:"total"`
			}
			if err := json.Unmarshal(m.Value, &r); err != nil {
				t.Fatalf("bad output %s: %v", m.Value, err)
			}
			if firstAt == 0 {
				firstAt = time.Since(start)
			}
			got[winKey{r.Agent, r.WindowStart}] = winVal{r.Cnt, r.Total}
		case <-ctx.Done():
			t.Fatalf("Flink produced %d of %d windows: %v", len(got), len(want), got)
		}
	}
	t.Logf("first window result %v after submit, all %d windows in %v", firstAt, len(got), time.Since(start))
	jobs, _ := c.Jobs(ctx)
	for _, j := range jobs {
		if j.ID == res.JobID {
			t.Logf("job %s state %s", j.ID, j.State)
			if j.State != "RUNNING" {
				t.Fatalf("job state %s", j.State)
			}
		}
	}
	var keys []string
	for k := range want {
		keys = append(keys, k.Start+" "+k.Agent)
	}
	sort.Strings(keys)
	for k, w := range want {
		if g, ok := got[k]; !ok || g != w {
			t.Errorf("window %v: Flink %+v, engine %+v", k, g, w)
		}
	}
	t.Logf("Flink == streaming/engine on %d windows: %v", len(want), keys)
}
