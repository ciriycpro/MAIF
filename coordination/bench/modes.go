package main

// v3.2: S9 — холодный старт (процесс заново), S10 — обрыв соединения с участником,
// S11 — мёртвый агент и фильтр участников по heartbeat реестра.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"sync/atomic"
	"time"

	maifa2a "github.com/ciriycpro/maif/a2a"
	"github.com/ciriycpro/maif/agent"
	"github.com/ciriycpro/maif/coordination"
)

type coldSample struct {
	RegMs       float64 `json:"reg_ms"`
	SelMs       float64 `json:"sel_ms"`
	FullMs      float64 `json:"full_ms"`
	Status      string  `json:"status"`
	Winner      string  `json:"winner"`
	ConnsReg    int64   `json:"conns_registration"`
	ConnsTender int64   `json:"conns_tender"`
	Fresh       bool    `json:"fresh_http_conn"`
	Silent      int     `json:"silent"`
	BidErr      int     `json:"bid_err"`
	Declined    int     `json:"declined"`
	NoBids      bool    `json:"no_bids"`
	HasReport   bool    `json:"has_report"`
}

// coldOnce — новый процесс: участники и клиенты стартуют с нуля, сразу один тендер (S1).
func coldOnce(transport string, ack, full time.Duration, warm bool) {
	sc := scenarios(200)[0]
	t0 := time.Now()
	b, err := build(sc, transport, ack, full, buildOpts{Warm: warm})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	reg := time.Since(t0)
	c0 := a2aDials.Load()
	var fresh atomic.Int64
	s := one(b, 1, time.Now(), &fresh)
	out := coldSample{RegMs: ms(reg), SelMs: ms(s.sel), FullMs: ms(s.full), Status: s.status, Winner: s.winner,
		ConnsReg: c0, ConnsTender: a2aDials.Load() - c0, Fresh: fresh.Load() > 0,
		Silent: s.silent, BidErr: s.bidErr, Declined: s.declined, NoBids: s.noBids, HasReport: s.hasReport}
	bs, _ := json.Marshal(out)
	fmt.Println(string(bs))
	b.stop()
}

func coldAll(transports []string, reps int, ack, full time.Duration) []result {
	self, _ := os.Executable()
	var results []result
	for _, tr := range transports {
		for _, warm := range []bool{false, true} {
			var samples []sample
			var regs []time.Duration
			var connsReg, connsTender, fresh int64
			for i := 0; i < reps; i++ {
				cmd := exec.Command(self, "-mode", "cold-once", "-transport", tr, "-ack", ack.String(), "-full", full.String(), fmt.Sprintf("-warm=%v", warm))
				var stdout bytes.Buffer
				cmd.Stdout, cmd.Stderr = &stdout, os.Stderr
				if err := cmd.Run(); err != nil {
					fmt.Fprintln(os.Stderr, "cold-once:", err)
					os.Exit(1)
				}
				var cs coldSample
				sc := bufio.NewScanner(&stdout)
				for sc.Scan() {
					if json.Unmarshal(sc.Bytes(), &cs) == nil {
						break
					}
				}
				samples = append(samples, sample{sel: time.Duration(cs.SelMs * float64(time.Millisecond)), hasSel: cs.SelMs > 0,
					full: time.Duration(cs.FullMs * float64(time.Millisecond)), status: cs.Status, winner: cs.Winner,
					silent: cs.Silent, bidErr: cs.BidErr, declined: cs.Declined, noBids: cs.NoBids, hasReport: cs.HasReport})
				regs = append(regs, time.Duration(cs.RegMs*float64(time.Millisecond)))
				connsReg += cs.ConnsReg
				connsTender += cs.ConnsTender
				if cs.Fresh {
					fresh++
				}
			}
			sort.Slice(regs, func(a, b int) bool { return regs[a] < regs[b] })
			r := result{Scenario: "S9 холодный старт: процесс заново, первый тендер", Transport: tr, Participants: "4 fast",
				BidTimeoutMs: 100, TenderTimeout: 150, AckTimeoutMs: ms(ack), FullCycleMs: ms(full), Load: fmt.Sprintf("%d перезапусков", reps), Tenders: reps,
				ConnsWarmup: connsReg, ConnsMeasured: connsTender, TendersFreshConn: fresh}
			if warm {
				r.Note = fmt.Sprintf("после меры: соединения при регистрации (ping); регистрация p50 %.1f / max %.1f мс", ms(coordination.Percentile(regs, .5)), ms(regs[len(regs)-1]))
			} else {
				r.Note = fmt.Sprintf("до меры; регистрация p50 %.1f / max %.1f мс", ms(coordination.Percentile(regs, .5)), ms(regs[len(regs)-1]))
			}
			summarize(&r, samples, "fast-1")
			results = append(results, r)
			printResult(r)
		}
	}
	return results
}

// outageAll — S10: между тендерами участник fast-1 (лучшая ставка) аварийно перезапускается
// на том же адресе; замеряется первый тендер после его возврата.
func outageAll(transports []string, reps int, ack, full time.Duration) []result {
	var results []result
	for _, tr := range transports {
		for _, mitig := range []bool{false, true} {
			sc := scenarios(200)[0]
			o := buildOpts{}
			if mitig {
				o = buildOpts{Warm: true, Retry: true, GRPCFast: true}
			}
			a2aDials.Store(0)
			b, err := build(sc, tr, ack, full, o)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			for i := 0; i < 50; i++ {
				_ = one(b, -1-i, time.Now(), nil)
			}
			c0 := a2aDials.Load()
			var fresh atomic.Int64
			var samples []sample
			for i := 0; i < reps; i++ {
				if err := b.set.restart("fast-1", 0); err != nil {
					fmt.Fprintln(os.Stderr, "restart:", err)
					os.Exit(1)
				}
				samples = append(samples, one(b, i, time.Now(), &fresh))
				for j := 0; j < 3; j++ { // стабилизация, не учитывается
					_ = one(b, 100000+i*10+j, time.Now(), nil)
				}
			}
			r := result{Scenario: "S10 обрыв: участник с лучшей ставкой перезапущен между тендерами", Transport: tr, Participants: "4 fast",
				BidTimeoutMs: 100, TenderTimeout: 150, AckTimeoutMs: ms(ack), FullCycleMs: ms(full), Load: fmt.Sprintf("%d обрывов", reps), Tenders: reps,
				ConnsMeasured: a2aDials.Load() - c0, TendersFreshConn: fresh.Load()}
			if mitig {
				r.Note = "после меры: повтор после обрыва + gRPC wait-for-ready и быстрый reconnect + прогрев"
			} else {
				r.Note = "до меры"
			}
			summarize(&r, samples, "fast-1")
			results = append(results, r)
			printResult(r)
			b.stop()
		}
	}
	return results
}

// deadAll — S11: один из четырёх агентов мёртв дольше порога heartbeat.
func deadAll(transports []string, n int, rate float64, seed int64, ack, full time.Duration) []result {
	var results []result
	s2 := scenarios(rate)[1]
	for _, tr := range transports {
		// S2 — один молчит, без фильтра (для сравнения в одном прогоне)
		r, err := run(s2, tr, n, seed, ack, full, buildOpts{})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		r.Note = "без фильтра (как v3)"
		results = append(results, r)
		printResult(r)
		for _, kind := range []string{"hung", "killed"} {
			for _, filter := range []bool{true, false} {
				if kind == "hung" && !filter {
					continue // это и есть S2
				}
				r, err := runDead(s2, tr, n, seed, ack, full, kind, filter)
				if err != nil {
					fmt.Fprintln(os.Stderr, err)
					os.Exit(1)
				}
				results = append(results, r)
				printResult(r)
			}
		}
	}
	return results
}

// runDead — S11. kind: "hung" — процесс жив, но не отвечает и не шлёт heartbeat;
// "killed" — процесс убит (порт закрыт). filter — аукционист зовёт только живых по реестру.
func runDead(sc scenario, tr string, n int, seed int64, ack, full time.Duration, kind string, filter bool) (result, error) {
	a2aDials.Store(0)
	mcpDials.Store(0)
	b, err := build(sc, tr, ack, full, buildOpts{})
	if err != nil {
		return result{}, err
	}
	defer b.stop()
	dir := maifa2a.NewDirectory(nil) // порог по умолчанию: 3 × 5 с
	regSrv, err := maifa2a.NewServer(maifa2a.ServerConfig{Executor: maifa2a.NewRegistryExecutor(dir), Card: &agent.AgentCard{ID: "registry", Name: "registry", Type: "registry"}})
	if err != nil {
		return result{}, err
	}
	defer regSrv.Abort()
	regCl, err := maifa2a.Dial(context.Background(), regSrv.BaseURL, maifa2a.ClientOptions{})
	if err != nil {
		return result{}, err
	}
	defer regCl.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, id := range b.ids {
		if err := dir.Register(b.set.servers[id].AgentCard()); err != nil {
			return result{}, err
		}
		if id != "silent-1" {
			maifa2a.StartHeartbeat(ctx, regCl, id, 0) // каждые 5 с по A2A
		}
	}
	if kind == "killed" {
		b.set.servers["silent-1"].Abort()
	}
	// ждём, пока silent-1 станет «мёртвым» дольше порога
	for dir.Alive("silent-1") {
		time.Sleep(200 * time.Millisecond)
	}
	if filter {
		b.mech.SetLiveness(dir.Alive)
	}
	r := runOn(b, sc, tr, n, seed, ack)
	r.Scenario = "S11 один из четырёх мёртв дольше порога heartbeat"
	switch {
	case kind == "hung" && filter:
		r.Note = "агент завис (молчит, heartbeat нет), фильтр по heartbeat"
	case kind == "killed" && filter:
		r.Note = "процесс агента убит (порт закрыт), фильтр по heartbeat"
	default:
		r.Note = "процесс агента убит (порт закрыт), без фильтра"
	}
	return r, nil
}
