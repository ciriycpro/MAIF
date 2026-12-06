// Package metrics — экспорт метрик МАИФ в Prometheus (client_golang):
// реализация интерфейса депоната agent.MetricsCollector (IncCounter,
// ObserveHistogram с произвольными метками) и метрики аукциона; Handler —
// эндпоинт /metrics в формате экспозиции Prometheus/OpenMetrics.
package metrics

import (
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ciriycpro/maif/agent"
	"github.com/ciriycpro/maif/coordination"
)

// Registry — реестр метрик МАИФ.
type Registry struct {
	reg        *prometheus.Registry
	mu         sync.Mutex
	counters   map[string]*prometheus.CounterVec
	histograms map[string]*prometheus.HistogramVec

	Tenders       *prometheus.CounterVec
	TenderLatency *prometheus.HistogramVec
	Silent        prometheus.Counter
}

// New — реестр с метриками процесса/Go и аукциона.
func New() *Registry {
	r := &Registry{reg: prometheus.NewRegistry(), counters: map[string]*prometheus.CounterVec{}, histograms: map[string]*prometheus.HistogramVec{}}
	r.reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	r.Tenders = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "maif", Subsystem: "auction", Name: "tenders_total", Help: "Tenders by outcome."}, []string{"status"})
	r.TenderLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: "maif", Subsystem: "auction", Name: "tender_duration_seconds",
		Help: "Tender cycle: announce → winner.", Buckets: []float64{.001, .005, .01, .025, .05, .1, .125, .15, .2, .3, .5, 1}}, []string{"status"})
	r.Silent = prometheus.NewCounter(prometheus.CounterOpts{Namespace: "maif", Subsystem: "auction", Name: "silent_participants_total", Help: "Participants that did not answer before the bid deadline."})
	r.reg.MustRegister(r.Tenders, r.TenderLatency, r.Silent)
	return r
}

// Handler — /metrics.
func (r *Registry) Handler() http.Handler {
	return promhttp.HandlerFor(r.reg, promhttp.HandlerOpts{EnableOpenMetrics: true})
}

// Prometheus — исходный реестр.
func (r *Registry) Prometheus() *prometheus.Registry { return r.reg }

func sanitize(name string) string {
	return "maif_" + strings.Map(func(c rune) rune {
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' {
			return c
		}
		return '_'
	}, name)
}

func keys(labels map[string]string) []string {
	ks := make([]string, 0, len(labels))
	for k := range labels {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// IncCounter — agent.MetricsCollector (имя → maif_<name>_total? нет: maif_<name>).
// Набор меток метрики фиксируется первым вызовом.
func (r *Registry) IncCounter(name string, labels map[string]string) {
	r.mu.Lock()
	cv, ok := r.counters[name]
	if !ok {
		cv = prometheus.NewCounterVec(prometheus.CounterOpts{Name: sanitize(name), Help: "МАИФ counter " + name}, keys(labels))
		if err := r.reg.Register(cv); err != nil {
			r.mu.Unlock()
			return
		}
		r.counters[name] = cv
	}
	r.mu.Unlock()
	if c, err := cv.GetMetricWith(labels); err == nil {
		c.Inc()
	}
}

// ObserveHistogram — agent.MetricsCollector.
func (r *Registry) ObserveHistogram(name string, value float64, labels map[string]string) {
	r.mu.Lock()
	hv, ok := r.histograms[name]
	if !ok {
		hv = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: sanitize(name), Help: "МАИФ histogram " + name}, keys(labels))
		if err := r.reg.Register(hv); err != nil {
			r.mu.Unlock()
			return
		}
		r.histograms[name] = hv
	}
	r.mu.Unlock()
	if h, err := hv.GetMetricWith(labels); err == nil {
		h.Observe(value)
	}
}

// ObserveTender — учёт результата тендера (CoordinationResult и протокол).
func (r *Registry) ObserveTender(res *coordination.CoordinationResult, rep *coordination.AuctionReport) {
	if res == nil {
		return
	}
	r.Tenders.WithLabelValues(res.Status).Inc()
	r.TenderLatency.WithLabelValues(res.Status).Observe(res.Metrics.Duration.Seconds())
	if rep != nil {
		r.Silent.Add(float64(len(rep.Silent)))
	}
}

// Since — удобство для ObserveHistogram в секундах.
func Since(t time.Time) float64 { return time.Since(t).Seconds() }

var _ agent.MetricsCollector = (*Registry)(nil)
