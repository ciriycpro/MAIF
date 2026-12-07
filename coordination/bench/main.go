// Command bench — бенчмарк аукциона МАИФ (docs/REPORT_v3.md, docs/REPORT_v3.2.md).
//
// Две точки окончания (v3.2):
//
//	«выбор»       — объявление тендера → выбран победитель (AwardContract), как в v3;
//	«полный цикл» — объявление тендера → победитель получил задачу и подтвердил приём
//	                (maif.award → maif.award_ack по A2A).
//
// Генератор open-loop: тендеры запускаются по расписанию, не дожидаясь
// завершения предыдущих. Латентность — от момента по расписанию (без
// «coordinated omission»).
//
//	go run ./coordination/bench -mode matrix -n 2000 -rate 200 -out bench_auction_v3.2
//	go run ./coordination/bench -mode ackgrid|cold|outage|dead ...
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"net/http/httptrace"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ciriycpro/maif/coordination"
)

type scenario struct {
	Name     string
	Fast     int
	Silent   int
	Bid      time.Duration
	Tender   time.Duration
	Mode     string // "poisson" | "burst"
	Rate     float64
	Burst    int
	BurstGap time.Duration
	// v3.2: подтверждение приёма задачи победителем
	AckMode  string        // "" — сразу; "silent-winner" — лучший по ставке молчит; "slow" — все подтверждают через AckDelay
	AckDelay time.Duration // для "slow"
}

type result struct {
	Scenario      string  `json:"scenario"`
	Transport     string  `json:"transport"`
	Participants  string  `json:"participants"`
	BidTimeoutMs  float64 `json:"bid_timeout_ms"`
	TenderTimeout float64 `json:"tender_timeout_ms"`
	AckTimeoutMs  float64 `json:"ack_timeout_ms"`
	FullCycleMs   float64 `json:"full_cycle_deadline_ms"`
	Load          string  `json:"load"`
	Tenders       int     `json:"tenders"`
	Awarded       int     `json:"awarded"`
	NoWinner      int     `json:"no_winner"`
	Failed        int     `json:"failed"`
	WrongWinner   int     `json:"wrong_winner"`
	// точка 1 — выбор победителя (как v3)
	P50ms   float64 `json:"sel_p50_ms"`
	P95ms   float64 `json:"sel_p95_ms"`
	P99ms   float64 `json:"sel_p99_ms"`
	MaxMs   float64 `json:"sel_max_ms"`
	Over200 int     `json:"sel_over_200ms"`
	SelN    int     `json:"sel_n"`
	// точка 2 — полный цикл (подтверждение приёма или закрытие без исполнителя)
	FullP50ms   float64 `json:"full_p50_ms"`
	FullP95ms   float64 `json:"full_p95_ms"`
	FullP99ms   float64 `json:"full_p99_ms"`
	FullMaxms   float64 `json:"full_max_ms"`
	FullOver200 int     `json:"full_over_200ms"`
	// исходы по каждому тендеру (из отчёта аукциониста)
	ConfirmedWithin200 int `json:"confirmed_within_200ms"` // победитель подтвердил, полный цикл ≤ 200 мс
	ConfirmedOver200   int `json:"confirmed_over_200ms"`   // победитель подтвердил позже 200 мс
	BidTimeouts        int `json:"bid_timeouts"`           // подтверждён, но хотя бы один участник не ответил до дедлайна ставки
	BidErrors          int `json:"bid_errors"`             // подтверждён, но хотя бы один участник ответил ошибкой
	Reassigned         int `json:"reassigned"`             // подтверждён после того, как прежний победитель не подтвердил приём
	NoWinnerNoBids     int `json:"no_winner_no_bids"`      // без исполнителя: к дедлайну ставки нет ни одной годной ставки
	NoWinnerNotAcked   int `json:"no_winner_not_acked"`    // без исполнителя: никто не подтвердил приём до дедлайна полного цикла
	NoWinnerNoReport   int `json:"no_winner_other"`        // без исполнителя, причина не определена

	MaxStartLagMs float64 `json:"max_start_lag_ms"`
	P50StartLagMs float64 `json:"p50_start_lag_ms"`
	MaxInFlight   int64   `json:"max_in_flight"`
	WallS         float64 `json:"wall_s"`
	// соединения (вопрос 3): новые TCP-соединения A2A и MCP за замер (после прогрева),
	// тендеры, в которых хотя бы один запрос ушёл по новому HTTP-соединению
	ConnsWarmup      int64  `json:"a2a_conns_at_warmup_end"`
	ConnsMeasured    int64  `json:"a2a_new_conns_measured"`
	MCPConnsMeasured int64  `json:"mcp_new_conns_measured"`
	TendersFreshConn int64  `json:"tenders_with_fresh_http_conn"`
	Note             string `json:"note,omitempty"`
}

// счётчики новых TCP-соединений (транспорт C и MCP)
var a2aDials, mcpDials atomic.Int64

func countingDialer(c *atomic.Int64) func(ctx context.Context, network, addr string) (net.Conn, error) {
	d := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		c.Add(1)
		return d.DialContext(ctx, network, addr)
	}
}

func fast(amount float64) coordination.BidHandler {
	return func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
		return &coordination.Proposal{ID: req.AgentID, Bid: coordination.Bid{Amount: amount}, QualityEstimate: 0.9}, nil
	}
}

func silent(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func silentAck(ctx context.Context, n *coordination.AwardNotice) error {
	<-ctx.Done()
	return ctx.Err()
}

func slowAck(d time.Duration) coordination.AwardHandler {
	return func(ctx context.Context, n *coordination.AwardNotice) error {
		select {
		case <-time.After(d):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// participants: fast-1..fast-N (ставка = 10+номер, лучший — fast-1), silent-1..;
// ожидаемый исполнитель — fast-1, а если fast-1 молчит на подтверждении — fast-2.
func handlers(sc scenario) (map[string]coordination.BidHandler, map[string]coordination.AwardHandler, string) {
	h := map[string]coordination.BidHandler{}
	aw := map[string]coordination.AwardHandler{}
	for i := 1; i <= sc.Fast; i++ {
		id := fmt.Sprintf("fast-%d", i)
		h[id] = fast(float64(10 + i))
		switch sc.AckMode {
		case "slow":
			aw[id] = slowAck(sc.AckDelay)
		case "silent-winner":
			if i == 1 {
				aw[id] = silentAck
			}
		}
	}
	for i := 1; i <= sc.Silent; i++ {
		h[fmt.Sprintf("silent-%d", i)] = silent
	}
	if sc.AckMode == "silent-winner" {
		return h, aw, "fast-2"
	}
	return h, aw, "fast-1"
}

type built struct {
	mech *coordination.AuctionBasedMechanism
	sa   *coordination.SealedBidAuctioneer
	set  *a2aSet
	stop func()
	sel  sync.Map // taskID → время первого выбора победителя
	ids  []string
}

func build(sc scenario, transport string, ack, full time.Duration, o buildOpts) (*built, error) {
	hs, aw, _ := handlers(sc)
	b := &built{stop: func() {}}
	var tr coordination.BidTransport
	switch {
	case transport == "inproc":
		t := coordination.NewInProcTransport()
		for id, h := range hs {
			t.Register(id, h)
			if a := aw[id]; a != nil {
				t.RegisterAward(id, a)
			}
		}
		tr = t
	case transport == "grpc": // транспорт B: без шага подтверждения (нет AwardNotifier)
		t := coordination.NewGRPCTransport()
		var servers []*coordination.BidderServer
		for id, h := range hs {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				return nil, err
			}
			s := coordination.NewBidderServer()
			s.Register(id, h)
			go func() { _ = s.Serve(lis) }()
			servers = append(servers, s)
			if err := t.AddParticipant(id, lis.Addr().String()); err != nil {
				return nil, err
			}
		}
		tr = t
		b.stop = func() {
			_ = t.Close()
			for _, s := range servers {
				s.Stop()
			}
		}
	case strings.HasPrefix(transport, "a2a-"):
		set, err := buildA2A(transport, hs, aw, o)
		if err != nil {
			return nil, err
		}
		tr, b.set, b.stop = set.tr, set, set.stop
	default:
		return nil, fmt.Errorf("unknown transport %s", transport)
	}
	b.sa = coordination.NewSealedBidAuctioneer(tr, coordination.AuctionConfig{TenderTimeout: sc.Tender, BidTimeout: sc.Bid,
		AckTimeout: ack, FullCycleTimeout: full,
		OnAward: func(ag *coordination.Agreement) { b.sel.LoadOrStore(ag.TaskID, ag.SignedAt) }})
	for id := range hs {
		b.ids = append(b.ids, id)
	}
	sort.Strings(b.ids)
	var agents []coordination.AgentDescriptor
	for _, id := range b.ids {
		agents = append(agents, coordination.AgentDescriptor{ID: id, Capabilities: []string{"plan"}})
	}
	b.mech = coordination.NewAuctionBasedMechanism(b.sa, agents...)
	return b, nil
}

func newTask(i int) *coordination.Task {
	return &coordination.Task{ID: fmt.Sprintf("T-%06d", i), Type: "plan",
		Requirements: coordination.TaskRequirements{Capabilities: []string{"plan"}}}
}

type sample struct {
	sel, full, lag time.Duration
	hasSel         bool
	status, winner string
	// из отчёта аукциониста: молчавшие на ставке, ответившие ошибкой, не подтвердившие приём
	silent, bidErr, declined int
	noBids, hasReport        bool
}

// one — один тендер; латентности от scheduled.
func one(b *built, i int, scheduled time.Time, fresh *atomic.Int64) sample {
	var fr atomic.Bool
	ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{GotConn: func(ci httptrace.GotConnInfo) {
		if !ci.Reused {
			fr.Store(true)
		}
	}})
	t0 := time.Now()
	task := newTask(i)
	res, err := b.mech.Coordinate(ctx, task)
	s := sample{full: time.Since(scheduled), lag: t0.Sub(scheduled)}
	if v, ok := b.sel.LoadAndDelete(task.ID); ok {
		s.sel, s.hasSel = v.(time.Time).Sub(scheduled), true
	}
	if fresh != nil && fr.Load() {
		fresh.Add(1)
	}
	switch {
	case err != nil:
		s.status = "failed"
	default:
		s.status = res.Status
		if res.Status == "awarded" {
			s.winner = res.Agreements[0].Participants[0]
		}
		s.noBids = res.Message == coordination.ErrNoBids.Error()
		if rep, rerr := b.sa.Report(res.Message); rerr == nil && rep != nil {
			s.hasReport = true
			s.silent, s.bidErr, s.declined = len(rep.Silent), len(rep.Errors), len(rep.Declined)
		}
	}
	return s
}

func run(sc scenario, transport string, n int, seed int64, ack, full time.Duration, o buildOpts) (result, error) {
	a2aDials.Store(0)
	mcpDials.Store(0)
	b, err := build(sc, transport, ack, full, o)
	if err != nil {
		return result{}, err
	}
	defer b.stop()
	return runOn(b, sc, transport, n, seed, ack), nil
}

// runOn — замер на собранном стенде (прогрев 50 тендеров, затем n по расписанию).
func runOn(b *built, sc scenario, transport string, n int, seed int64, ack time.Duration) result {
	_, _, best := handlers(sc)

	// прогрев (соединения, пулы) — не учитывается
	for i := 0; i < 50; i++ {
		_ = one(b, -1-i, time.Now(), nil)
	}
	conns0, mcp0 := a2aDials.Load(), mcpDials.Load()
	var freshTenders atomic.Int64

	samples := make([]sample, n)
	var wg sync.WaitGroup
	var inflight, maxInflight atomic.Int64
	launch := func(i int, scheduled time.Time) {
		defer wg.Done()
		if v := inflight.Add(1); v > maxInflight.Load() {
			maxInflight.Store(v)
		}
		samples[i] = one(b, i, scheduled, &freshTenders)
		inflight.Add(-1)
	}
	rng := rand.New(rand.NewSource(seed))
	start := time.Now()
	next := start
	for i := 0; i < n; {
		if d := time.Until(next); d > 0 {
			time.Sleep(d)
		}
		switch sc.Mode {
		case "burst":
			for j := 0; j < sc.Burst && i < n; j, i = j+1, i+1 {
				wg.Add(1)
				go launch(i, next)
			}
			next = next.Add(sc.BurstGap)
		default: // poisson
			wg.Add(1)
			go launch(i, next)
			i++
			next = next.Add(time.Duration(rng.ExpFloat64() / sc.Rate * float64(time.Second)))
		}
	}
	wg.Wait()
	wall := time.Since(start)

	r := result{
		Scenario: sc.Name, Transport: transport,
		Participants: fmt.Sprintf("%d fast + %d silent", sc.Fast, sc.Silent),
		BidTimeoutMs: ms(sc.Bid), TenderTimeout: ms(sc.Tender), AckTimeoutMs: ms(ack), FullCycleMs: ms(b.sa.Config().FullCycleTimeout),
		Tenders: n, MaxInFlight: maxInflight.Load(), WallS: wall.Seconds(),
		ConnsWarmup: conns0, ConnsMeasured: a2aDials.Load() - conns0, MCPConnsMeasured: mcpDials.Load() - mcp0, TendersFreshConn: freshTenders.Load(),
	}
	if sc.Mode == "burst" {
		r.Load = fmt.Sprintf("burst %d every %v", sc.Burst, sc.BurstGap)
	} else {
		r.Load = fmt.Sprintf("poisson %.0f/s", sc.Rate)
	}
	summarize(&r, samples, best)
	return r
}

func summarize(r *result, samples []sample, best string) {
	var sel, full, lag []time.Duration
	for _, s := range samples {
		switch s.status {
		case "awarded":
			r.Awarded++
			if s.winner != best {
				r.WrongWinner++
			}
			if s.full > 200*time.Millisecond {
				r.ConfirmedOver200++
			} else {
				r.ConfirmedWithin200++
			}
			if s.silent > 0 {
				r.BidTimeouts++
			}
			if s.bidErr > 0 {
				r.BidErrors++
			}
			if s.declined > 0 {
				r.Reassigned++
			}
		case "no_winner":
			r.NoWinner++
			switch {
			case s.noBids:
				r.NoWinnerNoBids++
			case s.hasReport:
				r.NoWinnerNotAcked++
			default:
				r.NoWinnerNoReport++
			}
		default:
			r.Failed++
		}
		full = append(full, s.full)
		lag = append(lag, s.lag)
		if s.full > 200*time.Millisecond {
			r.FullOver200++
		}
		if s.hasSel {
			sel = append(sel, s.sel)
			if s.sel > 200*time.Millisecond {
				r.Over200++
			}
		}
	}
	srt := func(x []time.Duration) { sort.Slice(x, func(a, b int) bool { return x[a] < x[b] }) }
	srt(sel)
	srt(full)
	srt(lag)
	r.SelN = len(sel)
	if len(sel) > 0 {
		r.P50ms, r.P95ms, r.P99ms, r.MaxMs = ms(coordination.Percentile(sel, .5)), ms(coordination.Percentile(sel, .95)), ms(coordination.Percentile(sel, .99)), ms(sel[len(sel)-1])
	}
	if len(full) > 0 {
		r.FullP50ms, r.FullP95ms, r.FullP99ms, r.FullMaxms = ms(coordination.Percentile(full, .5)), ms(coordination.Percentile(full, .95)), ms(coordination.Percentile(full, .99)), ms(full[len(full)-1])
		r.P50StartLagMs, r.MaxStartLagMs = ms(coordination.Percentile(lag, .5)), ms(lag[len(lag)-1])
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func machine() map[string]string {
	m := map[string]string{
		"go": runtime.Version(), "goos": runtime.GOOS, "goarch": runtime.GOARCH,
		"num_cpu": fmt.Sprint(runtime.NumCPU()), "gomaxprocs": fmt.Sprint(runtime.GOMAXPROCS(0)),
	}
	if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "model name") {
				m["cpu"] = strings.TrimSpace(strings.SplitN(line, ":", 2)[1])
				break
			}
		}
	}
	if b, err := os.ReadFile("/proc/meminfo"); err == nil {
		m["mem"] = strings.TrimSpace(strings.SplitN(strings.Split(string(b), "\n")[0], ":", 2)[1])
	}
	if b, err := os.ReadFile("/etc/os-release"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "PRETTY_NAME=") {
				m["os"] = strings.Trim(strings.TrimPrefix(line, "PRETTY_NAME="), `"`)
			}
		}
	}
	if out, err := exec.Command("uname", "-r").Output(); err == nil {
		m["kernel"] = strings.TrimSpace(string(out))
	}
	return m
}

const (
	bid100    = 100 * time.Millisecond
	tender150 = 150 * time.Millisecond
)

func scenarios(rate float64) []scenario {
	return []scenario{
		{Name: "S1 4 участника, все быстрые", Fast: 4, Bid: bid100, Tender: tender150, Mode: "poisson", Rate: rate},
		{Name: "S2 4 участника, один молчит", Fast: 3, Silent: 1, Bid: bid100, Tender: tender150, Mode: "poisson", Rate: rate},
		{Name: "S3 50 одновременных тендеров, все быстрые", Fast: 4, Bid: bid100, Tender: tender150, Mode: "burst", Burst: 50, BurstGap: 200 * time.Millisecond},
		{Name: "S4 50 одновременных тендеров, один молчит", Fast: 3, Silent: 1, Bid: bid100, Tender: tender150, Mode: "burst", Burst: 50, BurstGap: 200 * time.Millisecond},
		{Name: "S5 ставка 300 мс (старое ADR-0009), один молчит", Fast: 3, Silent: 1, Bid: 300 * time.Millisecond, Tender: 350 * time.Millisecond, Mode: "poisson", Rate: rate},
		{Name: "S6 4 участника, все быстрые, 2000 тендеров/с", Fast: 4, Bid: bid100, Tender: tender150, Mode: "poisson", Rate: 2000},
		{Name: "S7 победитель молчит на подтверждении", Fast: 4, Bid: bid100, Tender: tender150, Mode: "poisson", Rate: rate, AckMode: "silent-winner"},
		{Name: "S8 один молчит, победитель подтверждает за 30 мс", Fast: 3, Silent: 1, Bid: bid100, Tender: tender150, Mode: "poisson", Rate: rate, AckMode: "slow", AckDelay: 30 * time.Millisecond},
	}
}

func writeOut(out string, meta map[string]any, results []result, title string) {
	if out == "" {
		return
	}
	meta["results"] = results
	b, _ := json.MarshalIndent(meta, "", "  ")
	_ = os.WriteFile(out+".json", b, 0o644)
	mi := meta["machine"].(map[string]string)
	var sb strings.Builder
	fmt.Fprintf(&sb, "# %s\n\nМашина: CPU %s, %s vCPU, RAM %s, %s (ядро %s), %s %s/%s. Loopback, один хост.\n\n", title, mi["cpu"], mi["num_cpu"], mi["mem"], mi["os"], mi["kernel"], mi["go"], mi["goos"], mi["goarch"])
	sb.WriteString("Латентность — от момента запуска тендера по расписанию. «Выбор» — выбран победитель (точка v3); «полный цикл» — победитель подтвердил приём задачи (или тендер закрыт без исполнителя).\n\n")
	sb.WriteString("| Транспорт | Сценарий | Нагрузка | ставка / тендер / подтв. / полный цикл, мс | Победитель / без / ошибка / неверный | выбор p50 / p95 / p99 / max, мс | выбор > 200 | полный цикл p50 / p95 / p99 / max, мс | полный > 200 | новых соединений A2A / MCP за замер | тендеров с новым HTTP-соединением |\n|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range results {
		fmt.Fprintf(&sb, "| %s | %s | %s | %.0f / %.0f / %.0f / %.0f | %d / %d / %d / %d | %.2f / %.2f / %.2f / %.2f | %d | %.2f / %.2f / %.2f / %.2f | %d | %d / %d | %d |\n",
			r.Transport, r.Scenario+noteSuffix(r.Note), r.Load, r.BidTimeoutMs, r.TenderTimeout, r.AckTimeoutMs, r.FullCycleMs,
			r.Awarded, r.NoWinner, r.Failed, r.WrongWinner, r.P50ms, r.P95ms, r.P99ms, r.MaxMs, r.Over200,
			r.FullP50ms, r.FullP95ms, r.FullP99ms, r.FullMaxms, r.FullOver200, r.ConnsMeasured, r.MCPConnsMeasured, r.TendersFreshConn)
	}
	_ = os.WriteFile(out+".md", []byte(sb.String()), 0o644)
}

func noteSuffix(n string) string {
	if n == "" {
		return ""
	}
	return " (" + n + ")"
}

func printResult(r result) {
	fmt.Printf("%-24s | %-48s | n=%d ok=%d none=%d fail=%d wrong=%d | sel p50 %.2f p99 %.2f max %.2f >200 %d | full p50 %.2f p95 %.2f p99 %.2f max %.2f >200 %d | conns new %d mcp %d fresh %d %s\n",
		r.Transport, r.Scenario, r.Tenders, r.Awarded, r.NoWinner, r.Failed, r.WrongWinner,
		r.P50ms, r.P99ms, r.MaxMs, r.Over200, r.FullP50ms, r.FullP95ms, r.FullP99ms, r.FullMaxms, r.FullOver200,
		r.ConnsMeasured, r.MCPConnsMeasured, r.TendersFreshConn, r.Note)
}

func main() {
	mode := flag.String("mode", "matrix", "matrix | ackgrid | cold | cold-once | outage | dead")
	n := flag.Int("n", 2000, "tenders per scenario")
	rate := flag.Float64("rate", 200, "poisson arrival rate, tenders/s")
	transport := flag.String("transport", "", "comma-separated transports (empty — mode default)")
	out := flag.String("out", "", "file prefix for .json/.md results")
	seed := flag.Int64("seed", 1, "rng seed")
	ack := flag.Duration("ack", coordination.DefaultAckTimeout, "award ack timeout (0 — no full cycle, v3 behaviour)")
	full := flag.Duration("full", coordination.DefaultFullCycleTimeout, "full-cycle deadline")
	reps := flag.Int("reps", 200, "repetitions for cold / outage")
	warm := flag.Bool("warm", false, "cold-once: warm connections at registration")
	only := flag.String("scenarios", "", "comma-separated scenario prefixes, e.g. S1,S7 (matrix)")
	flag.Parse()
	// SDK A2A пишет диагностику через slog (молчащие участники → WARN на каждый тендер)
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))

	list := func(def []string) []string {
		if *transport == "" {
			return def
		}
		return strings.Split(*transport, ",")
	}
	allC := []string{"a2a-jsonrpc", "a2a-grpc", "a2a-jsonrpc-tls", "a2a-grpc-tls", "a2a-jsonrpc+mcp", "a2a-jsonrpc+mcp-tls", "a2a-jsonrpc+mcpcache", "a2a-jsonrpc+mcpcache-tls"}
	mi := machine()
	meta := map[string]any{"machine": mi, "params": map[string]any{"mode": *mode, "n": *n, "rate": *rate, "seed": *seed, "ack_ms": ms(*ack), "full_ms": ms(*full), "reps": *reps}}
	if *mode != "cold-once" {
		fmt.Printf("machine: %v\n", mi)
	}
	var results []result
	fail := func(err error) {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	switch *mode {
	case "matrix":
		for _, tr := range list(append([]string{"inproc"}, allC...)) {
			for _, sc := range scenarios(*rate) {
				if *only != "" && !hasPrefixAny(sc.Name, strings.Split(*only, ",")) {
					continue
				}
				r, err := run(sc, tr, *n, *seed, *ack, *full, buildOpts{})
				if err != nil {
					fail(err)
				}
				results = append(results, r)
				printResult(r)
			}
		}
		writeOut(*out, meta, results, "Аукцион v3.2: полный цикл, S1–S8")
	case "ackgrid":
		scs := scenarios(*rate)
		worst := scenario{Name: "W один молчит на ставке и победитель молчит на подтверждении", Fast: 3, Silent: 1, Bid: bid100, Tender: tender150, Mode: "poisson", Rate: *rate, AckMode: "silent-winner"}
		grid := []scenario{scs[6], scs[7], worst}
		for _, tr := range list([]string{"a2a-jsonrpc", "a2a-grpc-tls"}) {
			for _, fc := range []time.Duration{200 * time.Millisecond, 190 * time.Millisecond} {
				for _, a := range []time.Duration{20, 30, 40, 50, 60, 80} {
					for _, sc := range grid {
						r, err := run(sc, tr, *n, *seed, a*time.Millisecond, fc, buildOpts{})
						if err != nil {
							fail(err)
						}
						results = append(results, r)
						printResult(r)
					}
				}
			}
		}
		writeOut(*out, meta, results, "Аукцион v3.2: подбор дедлайна подтверждения")
	case "cold-once":
		coldOnce(*transport, *ack, *full, *warm)
		return
	case "cold":
		results = coldAll(list([]string{"a2a-jsonrpc", "a2a-grpc", "a2a-jsonrpc-tls", "a2a-grpc-tls", "a2a-jsonrpc+mcp", "a2a-jsonrpc+mcp-tls"}), *reps, *ack, *full)
		writeOut(*out, meta, results, "Аукцион v3.2: S9 — холодный старт")
	case "outage":
		results = outageAll(list([]string{"a2a-jsonrpc", "a2a-grpc", "a2a-jsonrpc-tls", "a2a-grpc-tls"}), *reps, *ack, *full)
		writeOut(*out, meta, results, "Аукцион v3.2: S10 — обрыв соединения с участником")
	case "dead":
		results = deadAll(list([]string{"a2a-jsonrpc", "a2a-grpc", "a2a-jsonrpc-tls", "a2a-grpc-tls"}), *n, *rate, *seed, *ack, *full)
		writeOut(*out, meta, results, "Аукцион v3.2: S11 — мёртвый агент и фильтр по heartbeat")
	default:
		fail(fmt.Errorf("unknown mode %s", *mode))
	}
}

func hasPrefixAny(s string, ps []string) bool {
	for _, p := range ps {
		if strings.HasPrefix(s, strings.TrimSpace(p)+" ") {
			return true
		}
	}
	return false
}
