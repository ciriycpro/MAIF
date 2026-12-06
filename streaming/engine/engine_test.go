package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ciriycpro/maif/streaming"
)

type ev struct {
	Agent string
	V     float64
	TS    time.Time
}

var t0 = time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)

func events(n int) <-chan interface{} {
	ch := make(chan interface{}, n)
	for i := 0; i < n; i++ {
		ch <- ev{Agent: []string{"pump", "gas"}[i%2], V: float64(i), TS: t0.Add(time.Duration(i) * time.Second)}
	}
	close(ch)
	return ch
}

func tsOf(ctx context.Context, e interface{}) (time.Time, error) { return e.(ev).TS, nil }
func valOf(ctx context.Context, e interface{}) (string, error)   { return fmt.Sprint(e.(ev).V), nil }
func agentOf(ctx context.Context, e interface{}) (string, error) { return e.(ev).Agent, nil }

func collect(t *testing.T, s streaming.Stream) []WindowResult {
	t.Helper()
	ch, _ := s.ToChannel(context.Background())
	var out []WindowResult
	for v := range ch {
		out = append(out, v.(WindowResult))
	}
	return out
}

func TestMapFilterReduce(t *testing.T) {
	ctx := context.Background()
	s := FromChannel(ctx, events(10))
	m, _ := s.Map(ctx, func(ctx context.Context, e interface{}) (interface{}, error) { return e.(ev).V * 2, nil })
	f, _ := m.Filter(ctx, func(ctx context.Context, e interface{}) (bool, error) { return e.(float64) >= 10, nil })
	fm, _ := f.FlatMap(ctx, func(ctx context.Context, e interface{}) ([]interface{}, error) { return []interface{}{e, e}, nil })
	sum, err := fm.Reduce(ctx, func(ctx context.Context, a, e interface{}) (interface{}, error) { return a.(float64) + e.(float64), nil })
	if err != nil || sum.(float64) != 2*(10+12+14+16+18) {
		t.Fatalf("sum %v %v", sum, err)
	}
}

func TestTumblingCountSumGroupBy(t *testing.T) {
	ctx := context.Background()
	spec := streaming.WindowSpec{Type: streaming.TumblingWindow, Size: 5 * time.Second, TimestampExtractor: tsOf}
	w, _ := FromChannel(ctx, events(12)).Window(ctx, spec)
	cnt, _ := w.Count(ctx)
	res := collect(t, cnt)
	if len(res) != 3 || res[0].Value.(int64) != 5 || res[2].Value.(int64) != 2 || !res[0].Window.Start.Equal(t0) {
		t.Fatalf("count %+v", res)
	}
	w2, _ := FromChannel(ctx, events(10)).Window(ctx, spec)
	sum, _ := w2.Sum(ctx, valOf)
	sr := collect(t, sum)
	if sr[0].Value.(float64) != 0+1+2+3+4 || sr[1].Value.(float64) != 5+6+7+8+9 {
		t.Fatalf("sum %+v", sr)
	}
	w3, _ := FromChannel(ctx, events(10)).Window(ctx, spec)
	g, _ := w3.GroupBy(ctx, agentOf)
	gr := collect(t, g)
	if len(gr) != 4 || gr[0].Window.Key != "gas" || gr[0].Window.Count != 2 || gr[1].Window.Count != 3 {
		t.Fatalf("groupby %+v", gr)
	}
}

func TestSlidingSessionLateness(t *testing.T) {
	ctx := context.Background()
	sl, _ := FromChannel(ctx, events(6)).Window(ctx, streaming.WindowSpec{Type: streaming.SlidingWindow, Size: 4 * time.Second, Slide: 2 * time.Second, TimestampExtractor: tsOf})
	c, _ := sl.Count(ctx)
	if res := collect(t, c); len(res) != 4 { // окна [-2,2) [0,4) [2,6) [4,8)
		t.Fatalf("sliding %+v", res)
	}
	ch := make(chan interface{}, 10)
	for _, sec := range []int{0, 1, 2, 10, 11, 30} {
		ch <- ev{V: 1, TS: t0.Add(time.Duration(sec) * time.Second)}
	}
	close(ch)
	ss, _ := FromChannel(ctx, ch).Window(ctx, streaming.WindowSpec{Type: streaming.SessionWindow, Gap: 3 * time.Second, TimestampExtractor: tsOf})
	sc, _ := ss.Count(ctx)
	if res := collect(t, sc); len(res) != 3 || res[0].Value.(int64) != 3 {
		t.Fatalf("session %+v", res)
	}
	late := make(chan interface{}, 10)
	for _, sec := range []int{0, 6, 1} { // 1 c — после закрытия окна [0,5)
		late <- ev{V: 1, TS: t0.Add(time.Duration(sec) * time.Second)}
	}
	close(late)
	s := FromChannel(ctx, late)
	lw, _ := s.Window(ctx, streaming.WindowSpec{Type: streaming.TumblingWindow, Size: 5 * time.Second, TimestampExtractor: tsOf})
	lc, _ := lw.Count(ctx)
	collect(t, lc)
	if s.Stats().LateElements.Load() != 1 {
		t.Fatalf("late %d", s.Stats().LateElements.Load())
	}
}

func TestJoinAndSink(t *testing.T) {
	ctx := context.Background()
	l := FromChannel(ctx, events(4))
	rch := make(chan interface{}, 2)
	rch <- ev{Agent: "pump", V: 100, TS: t0}
	rch <- ev{Agent: "gas", V: 200, TS: t0}
	close(rch)
	j, err := l.Join(ctx, FromChannel(ctx, rch), streaming.JoinSpec{Type: streaming.InnerJoin,
		LeftKeyExtractor: agentOf, RightKeyExtractor: agentOf,
		Window:   streaming.WindowSpec{Type: streaming.TumblingWindow, Size: time.Minute, TimestampExtractor: tsOf},
		JoinFunc: func(ctx context.Context, a, b interface{}) (interface{}, error) { return a.(ev).V + b.(ev).V, nil }})
	if err != nil {
		t.Fatal(err)
	}
	sink := &SliceSink{}
	if err := j.Sink(ctx, sink); err != nil || len(sink.Items) != 4 {
		t.Fatalf("join %v %v", sink.Items, err)
	}
	if _, err := l.Join(ctx, l, streaming.JoinSpec{Type: streaming.LeftJoin}); err == nil {
		t.Fatal("left join must be unsupported")
	}
}
