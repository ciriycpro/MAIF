package main

// МАИФ v3/v3.2: транспорт C (A2A v1.0: JSON-RPC/HTTP(S), gRPC) и C+MCP — участник
// считает ставку через MCP-инструмент maif.bid.estimate (Streamable HTTP).
// v3.2: участник принимает задачу (maif.award → maif.award_ack); сервер участника
// можно аварийно перезапустить на том же адресе (S10); прогрев и keep-alive.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	spec "github.com/a2aproject/a2a-go/v2/a2a"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"

	maifa2a "github.com/ciriycpro/maif/a2a"
	"github.com/ciriycpro/maif/agent"
	"github.com/ciriycpro/maif/coordination"
	"github.com/ciriycpro/maif/internal/tlsutil"
	"github.com/ciriycpro/maif/mcp"
)

// PrefetchInterval — период обновления кеша MCP (режим +mcpcache).
var PrefetchInterval = 100 * time.Millisecond

// buildOpts — параметры сборки транспорта C.
type buildOpts struct {
	Warm      bool          // соединения при регистрации (ping), а не на первом тендере
	KeepAlive time.Duration // постоянные соединения с проверкой живости (ping каждые N); 0 — нет
	Retry     bool          // повтор запроса после обрыва соединения (S10)
	GRPCFast  bool          // gRPC: ждать готовности канала в пределах дедлайна и быстро переподключаться (S10)
	OnPing    func(id string, err error)
}

// a2aSet — транспорт C с участниками.
type a2aSet struct {
	tr      *maifa2a.AuctionTransport
	servers map[string]*maifa2a.Server
	cfgs    map[string]maifa2a.ServerConfig
	stop    func()
}

// restart — аварийная остановка участника и запуск на том же адресе (S10).
func (s *a2aSet) restart(id string, down time.Duration) error {
	old := s.servers[id]
	cfg := s.cfgs[id]
	cfg.Addr = strings.TrimPrefix(strings.TrimPrefix(old.BaseURL, "https://"), "http://")
	cfg.GRPCAddr = old.GRPCAddr
	old.Abort()
	if down > 0 {
		time.Sleep(down)
	}
	var err error
	for i := 0; i < 50; i++ { // порт освобождается не мгновенно
		var srv *maifa2a.Server
		if srv, err = maifa2a.NewServer(cfg); err == nil {
			s.servers[id] = srv
			return nil
		}
		time.Sleep(2 * time.Millisecond)
	}
	return err
}

func buildA2A(transport string, hs map[string]coordination.BidHandler, aw map[string]coordination.AwardHandler, o buildOpts) (*a2aSet, error) {
	useTLS := strings.HasSuffix(transport, "-tls")
	useMCP := strings.Contains(transport, "+mcp")
	// «MCP заранее + кеш»: участник обновляет оценку через MCP по таймеру
	// (PrefetchInterval) вне тендера, ставку считает из кеша.
	useCache := strings.Contains(transport, "+mcpcache")
	proto := spec.TransportProtocolJSONRPC
	if strings.HasPrefix(transport, "a2a-grpc") {
		proto = spec.TransportProtocolGRPC
	}
	var pair *tlsutil.Pair
	if useTLS {
		var err error
		if pair, err = tlsutil.SelfSigned(); err != nil {
			return nil, err
		}
	}
	set := &a2aSet{servers: map[string]*maifa2a.Server{}, cfgs: map[string]maifa2a.ServerConfig{}}
	var closers []func()
	set.stop = func() {
		for i := len(closers) - 1; i >= 0; i-- {
			closers[i]()
		}
		for _, s := range set.servers {
			s.Abort()
		}
	}
	var mcpURL string
	var mcpHC *http.Client
	if useMCP {
		ms := mcp.NewServer(mcp.ServerConfig{})
		handler := ms.Handler()
		if strings.Contains(transport, "stateful") {
			handler = ms.StatefulHandler()
		}
		h := httptest.NewUnstartedServer(handler)
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.MaxIdleConnsPerHost = 256
		tr.DialContext = countingDialer(&mcpDials)
		if useTLS {
			h.TLS = pair.Server.Clone()
			h.StartTLS()
			tr.TLSClientConfig = pair.Client.Clone()
		} else {
			h.Start()
		}
		mcpHC = &http.Client{Transport: tr}
		closers = append(closers, h.Close)
		mcpURL = h.URL
	}
	t := maifa2a.NewAuctionTransport()
	t.RetryOnConnError = o.Retry
	set.tr = t
	closers = append(closers, func() { _ = t.Close() })
	opts := maifa2a.ClientOptions{Prefer: proto, Dialer: countingDialer(&a2aDials)}
	if o.GRPCFast {
		opts.GRPCDialOptions = []grpc.DialOption{
			grpc.WithDefaultCallOptions(grpc.WaitForReady(true)),
			grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: 5 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 50 * time.Millisecond},
				MinConnectTimeout: 50 * time.Millisecond}),
		}
	}
	if useTLS {
		opts.TLS = pair.Client
	}
	for id, h := range hs {
		handler := h
		if useMCP && strings.HasPrefix(id, "fast-") {
			mc, err := mcp.Dial(context.Background(), mcpURL, mcpHC)
			if err != nil {
				set.stop()
				return nil, err
			}
			closers = append(closers, func() { _ = mc.Close() })
			base := map[string]float64{"fast-1": 11, "fast-2": 12, "fast-3": 13, "fast-4": 14}[id]
			agentID := id
			if useCache {
				pf := mcp.NewPrefetcher[mcp.BidOutput](mc, mcp.ToolBidEstimate,
					func() any { return mcp.BidInput{TaskID: "prefetch", AgentID: agentID, BaseCost: base} }, PrefetchInterval)
				wctx, wcancel := context.WithTimeout(context.Background(), 10*time.Second)
				err := pf.Wait(wctx)
				wcancel()
				if err != nil {
					set.stop()
					return nil, err
				}
				closers = append(closers, pf.Close)
				handler = func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
					est, _, _ := pf.Get() // без сети: последняя оценка
					return &coordination.Proposal{ID: agentID, Bid: coordination.Bid{Amount: est.Amount},
						EstimatedDuration: time.Duration(est.DurationMs) * time.Millisecond, QualityEstimate: est.Quality}, nil
				}
				goto server
			}
			handler = func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
				var est mcp.BidOutput
				if _, err := mc.Call(ctx, mcp.ToolBidEstimate, mcp.BidInput{TaskID: req.Task.ID, AgentID: agentID, BaseCost: base},
					req.AuctionID+"/"+agentID, &est); err != nil {
					return nil, err
				}
				return &coordination.Proposal{ID: agentID, Bid: coordination.Bid{Amount: est.Amount},
					EstimatedDuration: time.Duration(est.DurationMs) * time.Millisecond, QualityEstimate: est.Quality}, nil
			}
		}
	server:
		cfg := maifa2a.ServerConfig{Executor: maifa2a.NewParticipantExecutor(handler, aw[id]),
			Card: &agent.AgentCard{ID: id, Name: id, Type: "executor", Capabilities: []agent.A2ACapability{{ID: "plan", Name: "plan"}}}}
		if proto == spec.TransportProtocolGRPC {
			cfg.GRPCAddr = "127.0.0.1:0"
		}
		if useTLS {
			cfg.TLS = pair.Server.Clone()
		}
		srv, err := maifa2a.NewServer(cfg)
		if err != nil {
			set.stop()
			return nil, err
		}
		set.servers[id], set.cfgs[id] = srv, cfg
		if err := t.AddParticipant(context.Background(), id, srv.BaseURL, opts); err != nil {
			set.stop()
			return nil, err
		}
	}
	if o.Warm {
		wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		t.Warm(wctx)
		cancel()
	}
	if o.KeepAlive > 0 {
		kctx, cancel := context.WithCancel(context.Background())
		go t.KeepAlive(kctx, o.KeepAlive, time.Second, o.OnPing)
		closers = append(closers, cancel)
	}
	return set, nil
}
