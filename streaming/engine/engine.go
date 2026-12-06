// Package engine — исполнитель потоков МАИФ на Go: реализация интерфейсов
// депоната streaming.Stream / streaming.WindowedStream. Операторы —
// горутины, соединённые каналами (обратное давление
// по умолчанию). Окна: tumbling, sliding, session, global; время события —
// WindowSpec.TimestampExtractor (иначе время поступления); окно закрывается,
// когда водяной знак (макс. время события − AllowedLateness) проходит его
// конец, остальные — при завершении входа. Поздние элементы отбрасываются и
// считаются в Metrics.LateElements.
//
// Источник/приёмник на шине МАИФ (BusSource/BusSink) дают эквивалент Kafka
// Streams на Go: topic → окно/агрегат → topic.
package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ciriycpro/maif/streaming"
)

// ErrNotSupported — оператор/режим не поддерживается.
var ErrNotSupported = errors.New("streaming/engine: not supported")

// WindowResult — элемент результата оконного оператора.
type WindowResult struct {
	Window streaming.Window `json:"window"`
	Value  interface{}      `json:"value"`
}

type item struct {
	v  interface{}
	ts time.Time
}

// Metrics — счётчики исполнителя.
type Metrics struct {
	Processed    atomic.Int64
	LateElements atomic.Int64
	WindowsFired atomic.Int64
	Errors       atomic.Int64
}

// Stream — реализация streaming.Stream.
type Stream struct {
	in      <-chan item
	meta    streaming.StreamMetadata
	metrics *Metrics
	errMu   *sync.Mutex
	err     *error
}

func newStream(in <-chan item, meta streaming.StreamMetadata, m *Metrics, errMu *sync.Mutex, err *error) *Stream {
	return &Stream{in: in, meta: meta, metrics: m, errMu: errMu, err: err}
}

// FromChannel — поток из канала (время элемента — время поступления).
func FromChannel(ctx context.Context, ch <-chan interface{}) *Stream {
	out := make(chan item, 64)
	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case v, ok := <-ch:
				if !ok {
					return
				}
				select {
				case out <- item{v: v, ts: time.Now()}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	var e error
	return newStream(out, streaming.StreamMetadata{ID: "channel", Source: "channel", Parallelism: 1, Partitions: 1}, &Metrics{}, &sync.Mutex{}, &e)
}

// FromSource — поток из streaming.Source (Read до io.EOF/ошибки/ctx).
func FromSource(ctx context.Context, src streaming.Source) *Stream {
	ch := make(chan interface{}, 64)
	go func() {
		defer close(ch)
		for {
			v, err := src.Read(ctx)
			if err != nil {
				return
			}
			select {
			case ch <- v:
			case <-ctx.Done():
				return
			}
		}
	}()
	s := FromChannel(ctx, ch)
	md := src.Metadata()
	s.meta.Source, s.meta.Schema, s.meta.ID = md.Type+":"+md.Location, md.Schema, md.Location
	return s
}

// Err — первая ошибка оператора (если была).
func (s *Stream) Err() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return *s.err
}

// Stats — счётчики.
func (s *Stream) Stats() *Metrics { return s.metrics }

func (s *Stream) fail(err error) {
	s.metrics.Errors.Add(1)
	s.errMu.Lock()
	if *s.err == nil {
		*s.err = err
	}
	s.errMu.Unlock()
}

func (s *Stream) derive(out <-chan item) *Stream {
	return newStream(out, s.meta, s.metrics, s.errMu, s.err)
}

// pipe — общий каркас оператора.
func (s *Stream) pipe(ctx context.Context, fn func(it item, emit func(item) bool) bool) *Stream {
	out := make(chan item, 64)
	go func() {
		defer close(out)
		emit := func(it item) bool {
			select {
			case out <- it:
				return true
			case <-ctx.Done():
				return false
			}
		}
		for {
			select {
			case <-ctx.Done():
				return
			case it, ok := <-s.in:
				if !ok {
					return
				}
				s.metrics.Processed.Add(1)
				if !fn(it, emit) {
					return
				}
			}
		}
	}()
	return s.derive(out)
}

// Map — streaming.Stream.
func (s *Stream) Map(ctx context.Context, fn streaming.MapFunc) (streaming.Stream, error) {
	return s.pipe(ctx, func(it item, emit func(item) bool) bool {
		v, err := fn(ctx, it.v)
		if err != nil {
			s.fail(err)
			return true
		}
		return emit(item{v: v, ts: it.ts})
	}), nil
}

// Filter — streaming.Stream.
func (s *Stream) Filter(ctx context.Context, fn streaming.FilterFunc) (streaming.Stream, error) {
	return s.pipe(ctx, func(it item, emit func(item) bool) bool {
		ok, err := fn(ctx, it.v)
		if err != nil {
			s.fail(err)
			return true
		}
		if !ok {
			return true
		}
		return emit(it)
	}), nil
}

// FlatMap — streaming.Stream.
func (s *Stream) FlatMap(ctx context.Context, fn streaming.FlatMapFunc) (streaming.Stream, error) {
	return s.pipe(ctx, func(it item, emit func(item) bool) bool {
		vs, err := fn(ctx, it.v)
		if err != nil {
			s.fail(err)
			return true
		}
		for _, v := range vs {
			if !emit(item{v: v, ts: it.ts}) {
				return false
			}
		}
		return true
	}), nil
}

// Reduce — свёртка всего потока (до закрытия входа).
func (s *Stream) Reduce(ctx context.Context, fn streaming.ReduceFunc) (interface{}, error) {
	var acc interface{}
	first := true
	for {
		select {
		case <-ctx.Done():
			return acc, ctx.Err()
		case it, ok := <-s.in:
			if !ok {
				return acc, s.Err()
			}
			s.metrics.Processed.Add(1)
			if first {
				acc, first = it.v, false
				continue
			}
			v, err := fn(ctx, acc, it.v)
			if err != nil {
				return acc, err
			}
			acc = v
		}
	}
}

// Sink — запись всех элементов в приёмник, затем Flush.
func (s *Stream) Sink(ctx context.Context, sink streaming.Sink) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case it, ok := <-s.in:
			if !ok {
				if err := sink.Flush(ctx); err != nil {
					return err
				}
				return s.Err()
			}
			if err := sink.Write(ctx, it.v); err != nil {
				return err
			}
		}
	}
}

// ToChannel — элементы потока в канал (закрывается по завершении).
func (s *Stream) ToChannel(ctx context.Context) (<-chan interface{}, error) {
	out := make(chan interface{}, 64)
	go func() {
		defer close(out)
		for it := range s.in {
			select {
			case out <- it.v:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// Metadata — streaming.Stream.
func (s *Stream) Metadata() streaming.StreamMetadata { return s.meta }

// Window — разбиение на окна.
func (s *Stream) Window(ctx context.Context, spec streaming.WindowSpec) (streaming.WindowedStream, error) {
	switch spec.Type {
	case streaming.TumblingWindow, streaming.SlidingWindow:
		if spec.Size <= 0 {
			return nil, fmt.Errorf("streaming/engine: window size required")
		}
		if spec.Type == streaming.SlidingWindow && (spec.Slide <= 0 || spec.Slide > spec.Size) {
			return nil, fmt.Errorf("streaming/engine: sliding window needs 0 < slide ≤ size")
		}
	case streaming.SessionWindow:
		if spec.Gap <= 0 {
			return nil, fmt.Errorf("streaming/engine: session gap required")
		}
	case streaming.GlobalWindow:
	default:
		return nil, fmt.Errorf("%w: window type %q", ErrNotSupported, spec.Type)
	}
	return &Windowed{s: s, spec: spec, ctx: ctx}, nil
}

// Join — оконное соединение по ключу (поддерживается InnerJoin с tumbling-окном).
func (s *Stream) Join(ctx context.Context, other streaming.Stream, spec streaming.JoinSpec) (streaming.Stream, error) {
	o, ok := other.(*Stream)
	if !ok {
		return nil, fmt.Errorf("%w: join with foreign stream type %T", ErrNotSupported, other)
	}
	if spec.Type != streaming.InnerJoin || spec.Window.Type != streaming.TumblingWindow || spec.Window.Size <= 0 {
		return nil, fmt.Errorf("%w: only inner join over tumbling window", ErrNotSupported)
	}
	type side struct {
		left bool
		it   item
	}
	merged := make(chan side, 64)
	var wg sync.WaitGroup
	for _, src := range []struct {
		left bool
		s    *Stream
	}{{true, s}, {false, o}} {
		wg.Add(1)
		go func(left bool, in <-chan item) {
			defer wg.Done()
			for it := range in {
				select {
				case merged <- side{left, it}:
				case <-ctx.Done():
					return
				}
			}
		}(src.left, src.s.in)
	}
	go func() { wg.Wait(); close(merged) }()
	out := make(chan item, 64)
	go func() {
		defer close(out)
		type bucket struct{ l, r map[string][]interface{} }
		buckets := map[int64]*bucket{}
		size := spec.Window.Size.Nanoseconds()
		for sd := range merged {
			ts := sd.it.ts
			if spec.Window.TimestampExtractor != nil {
				if t, err := spec.Window.TimestampExtractor(ctx, sd.it.v); err == nil {
					ts = t
				}
			}
			start := ts.UnixNano() - ts.UnixNano()%size
			b := buckets[start]
			if b == nil {
				b = &bucket{l: map[string][]interface{}{}, r: map[string][]interface{}{}}
				buckets[start] = b
			}
			var key string
			var err error
			if sd.left {
				key, err = spec.LeftKeyExtractor(ctx, sd.it.v)
			} else {
				key, err = spec.RightKeyExtractor(ctx, sd.it.v)
			}
			if err != nil {
				s.fail(err)
				continue
			}
			var matches []interface{}
			if sd.left {
				b.l[key] = append(b.l[key], sd.it.v)
				matches = b.r[key]
			} else {
				b.r[key] = append(b.r[key], sd.it.v)
				matches = b.l[key]
			}
			for _, m := range matches {
				l, r := sd.it.v, m
				if !sd.left {
					l, r = m, sd.it.v
				}
				v, err := spec.JoinFunc(ctx, l, r)
				if err != nil {
					s.fail(err)
					continue
				}
				select {
				case out <- item{v: v, ts: ts}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return s.derive(out), nil
}

// Windowed — реализация streaming.WindowedStream.
type Windowed struct {
	s    *Stream
	spec streaming.WindowSpec
	ctx  context.Context
}

type win struct {
	w     streaming.Window
	elems []interface{}
}

// run — назначение элементов окнам и выдача закрытых окон в fire.
func (w *Windowed) run(ctx context.Context, fire func(win) bool) {
	spec := w.spec
	open := map[int64]*win{} // ключ — начало окна (нс)
	var watermark time.Time
	var sessions []*win
	flush := func(upTo time.Time, all bool) bool {
		var starts []int64
		for st, x := range open {
			if all || !x.w.End.After(upTo) {
				starts = append(starts, st)
			}
		}
		sort.Slice(starts, func(i, j int) bool { return starts[i] < starts[j] })
		for _, st := range starts {
			x := open[st]
			delete(open, st)
			w.s.metrics.WindowsFired.Add(1)
			if !fire(*x) {
				return false
			}
		}
		return true
	}
	for {
		var it item
		var ok bool
		select {
		case <-ctx.Done():
			return
		case it, ok = <-w.s.in:
		}
		if !ok {
			if spec.Type == streaming.SessionWindow {
				for _, x := range sessions {
					w.s.metrics.WindowsFired.Add(1)
					if !fire(*x) {
						return
					}
				}
				return
			}
			flush(time.Time{}, true)
			return
		}
		w.s.metrics.Processed.Add(1)
		ts := it.ts
		if spec.TimestampExtractor != nil {
			t, err := spec.TimestampExtractor(ctx, it.v)
			if err != nil {
				w.s.fail(err)
				continue
			}
			ts = t
		}
		if !watermark.IsZero() && ts.Before(watermark) && spec.Type != streaming.GlobalWindow {
			w.s.metrics.LateElements.Add(1)
			continue
		}
		switch spec.Type {
		case streaming.GlobalWindow:
			x := open[0]
			if x == nil {
				x = &win{w: streaming.Window{Start: ts, End: ts}}
				open[0] = x
			}
			if ts.Before(x.w.Start) {
				x.w.Start = ts
			}
			if ts.After(x.w.End) {
				x.w.End = ts
			}
			x.elems = append(x.elems, it.v)
			x.w.Count++
			continue
		case streaming.SessionWindow:
			var cur *win
			if n := len(sessions); n > 0 && ts.Sub(sessions[n-1].w.End) <= spec.Gap {
				cur = sessions[n-1]
			}
			if cur == nil {
				// закрыть сессии, у которых пауза истекла
				var keep []*win
				for _, x := range sessions {
					if ts.Sub(x.w.End) > spec.Gap {
						w.s.metrics.WindowsFired.Add(1)
						if !fire(*x) {
							return
						}
					} else {
						keep = append(keep, x)
					}
				}
				sessions = keep
				cur = &win{w: streaming.Window{Start: ts, End: ts}}
				sessions = append(sessions, cur)
			}
			if ts.After(cur.w.End) {
				cur.w.End = ts
			}
			cur.elems = append(cur.elems, it.v)
			cur.w.Count++
			continue
		}
		size, slide := spec.Size.Nanoseconds(), spec.Size.Nanoseconds()
		if spec.Type == streaming.SlidingWindow {
			slide = spec.Slide.Nanoseconds()
		}
		t := ts.UnixNano()
		last := t - mod(t, slide)
		for st := last; st > t-size; st -= slide {
			x := open[st]
			if x == nil {
				x = &win{w: streaming.Window{Start: time.Unix(0, st), End: time.Unix(0, st+size)}}
				open[st] = x
			}
			x.elems = append(x.elems, it.v)
			x.w.Count++
		}
		if wm := ts.Add(-spec.AllowedLateness); wm.After(watermark) {
			watermark = wm
			if !flush(watermark, false) {
				return
			}
		}
	}
}

func mod(a, b int64) int64 {
	m := a % b
	if m < 0 {
		m += b
	}
	return m
}

func (w *Windowed) emitPer(ctx context.Context, f func(win) (interface{}, error)) *Stream {
	out := make(chan item, 64)
	go func() {
		defer close(out)
		w.run(ctx, func(x win) bool {
			v, err := f(x)
			if err != nil {
				w.s.fail(err)
				return true
			}
			select {
			case out <- item{v: WindowResult{Window: x.w, Value: v}, ts: x.w.End}:
				return true
			case <-ctx.Done():
				return false
			}
		})
	}()
	return w.s.derive(out)
}

// Aggregate — WindowedStream.
func (w *Windowed) Aggregate(ctx context.Context, fn streaming.AggregateFunc) (streaming.Stream, error) {
	return w.emitPer(ctx, func(x win) (interface{}, error) { return fn(ctx, x.w, x.elems) }), nil
}

// Count — WindowedStream.
func (w *Windowed) Count(ctx context.Context) (streaming.Stream, error) {
	return w.emitPer(ctx, func(x win) (interface{}, error) { return int64(len(x.elems)), nil }), nil
}

// numeric: в интерфейсе депоната экстрактор возвращает string — значение
// элемента в строковом виде (strconv.ParseFloat).
func numeric(ctx context.Context, ex streaming.KeyExtractorFunc, v interface{}) (float64, error) {
	s, err := ex(ctx, v)
	if err != nil {
		return 0, err
	}
	return strconv.ParseFloat(s, 64)
}

func (w *Windowed) fold(ctx context.Context, ex streaming.KeyExtractorFunc, init float64, f func(acc, x float64) float64) streaming.Stream {
	return w.emitPer(ctx, func(x win) (interface{}, error) {
		acc := init
		for _, e := range x.elems {
			n, err := numeric(ctx, ex, e)
			if err != nil {
				return nil, err
			}
			acc = f(acc, n)
		}
		return acc, nil
	})
}

// Sum — WindowedStream (экстрактор отдаёт числовое значение строкой).
func (w *Windowed) Sum(ctx context.Context, ex streaming.KeyExtractorFunc) (streaming.Stream, error) {
	return w.fold(ctx, ex, 0, func(a, x float64) float64 { return a + x }), nil
}

// Min — WindowedStream.
func (w *Windowed) Min(ctx context.Context, ex streaming.KeyExtractorFunc) (streaming.Stream, error) {
	return w.fold(ctx, ex, math.Inf(1), math.Min), nil
}

// Max — WindowedStream.
func (w *Windowed) Max(ctx context.Context, ex streaming.KeyExtractorFunc) (streaming.Stream, error) {
	return w.fold(ctx, ex, math.Inf(-1), math.Max), nil
}

// GroupBy — по ключу внутри окна: по элементу WindowResult на (окно, ключ),
// Window.Key = ключ, Value = []interface{} элементов группы.
func (w *Windowed) GroupBy(ctx context.Context, ex streaming.KeyExtractorFunc) (streaming.Stream, error) {
	out := make(chan item, 64)
	go func() {
		defer close(out)
		w.run(ctx, func(x win) bool {
			groups := map[string][]interface{}{}
			var order []string
			for _, e := range x.elems {
				k, err := ex(ctx, e)
				if err != nil {
					w.s.fail(err)
					continue
				}
				if _, ok := groups[k]; !ok {
					order = append(order, k)
				}
				groups[k] = append(groups[k], e)
			}
			sort.Strings(order)
			for _, k := range order {
				wk := x.w
				wk.Key, wk.Count = k, int64(len(groups[k]))
				select {
				case out <- item{v: WindowResult{Window: wk, Value: groups[k]}, ts: x.w.End}:
				case <-ctx.Done():
					return false
				}
			}
			return true
		})
	}()
	return w.s.derive(out), nil
}

var (
	_ streaming.Stream         = (*Stream)(nil)
	_ streaming.WindowedStream = (*Windowed)(nil)
)
