package a2a

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	spec "github.com/a2aproject/a2a-go/v2/a2a"

	"github.com/ciriycpro/maif/agent"
	"github.com/ciriycpro/maif/coordination"
	"github.com/ciriycpro/maif/internal/tlsutil"
	"github.com/ciriycpro/maif/mcp"
)

func fixed(amount float64) coordination.BidHandler {
	return func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
		return &coordination.Proposal{ID: "p-" + req.AgentID, Bid: coordination.Bid{Amount: amount, Currency: "u"}, QualityEstimate: 0.8}, nil
	}
}

func silentBidder(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func bidderServer(t testing.TB, id string, h coordination.BidHandler, grpcOn bool, pair *tlsutil.Pair) *Server {
	t.Helper()
	cfg := ServerConfig{Executor: NewBidderExecutor(h), Card: &agent.AgentCard{ID: id, Name: id, Type: "executor",
		Capabilities: []agent.A2ACapability{{ID: "pump", Name: "pump"}}}}
	if grpcOn {
		cfg.GRPCAddr = "127.0.0.1:0"
	}
	if pair != nil {
		cfg.TLS = pair.Server
	}
	s, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func auctionOver(t *testing.T, proto spec.TransportProtocol, pair *tlsutil.Pair, handlers map[string]coordination.BidHandler) (*coordination.AuctionBasedMechanism, *coordination.SealedBidAuctioneer) {
	t.Helper()
	tr := NewAuctionTransport()
	t.Cleanup(func() { _ = tr.Close() })
	var agents []coordination.AgentDescriptor
	opts := ClientOptions{Prefer: proto}
	if pair != nil {
		opts.TLS = pair.Client
	}
	for id, h := range handlers {
		s := bidderServer(t, id, h, proto == spec.TransportProtocolGRPC, pair)
		if err := tr.AddParticipant(context.Background(), id, s.BaseURL, opts); err != nil {
			t.Fatal(err)
		}
		agents = append(agents, coordination.AgentDescriptor{ID: id, Capabilities: []string{"pump"}})
	}
	sa := coordination.NewSealedBidAuctioneer(tr, coordination.AuctionConfig{})
	return coordination.NewAuctionBasedMechanism(sa, agents...), sa
}

func TestAuctionOverA2A(t *testing.T) {
	pair, err := tlsutil.SelfSigned()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		proto spec.TransportProtocol
		tls   *tlsutil.Pair
	}{
		{"jsonrpc", spec.TransportProtocolJSONRPC, nil},
		{"grpc", spec.TransportProtocolGRPC, nil},
		{"jsonrpc-tls", spec.TransportProtocolJSONRPC, pair},
		{"grpc-tls", spec.TransportProtocolGRPC, pair},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, sa := auctionOver(t, tc.proto, tc.tls, map[string]coordination.BidHandler{
				"a1": fixed(30), "a2": silentBidder, "a3": fixed(20),
				"a4": func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) { return nil, nil },
			})
			_, _ = m.Coordinate(context.Background(), &coordination.Task{ID: "warm", Requirements: coordination.TaskRequirements{Capabilities: []string{"pump"}}})
			res, err := m.Coordinate(context.Background(), &coordination.Task{ID: "T-1", Requirements: coordination.TaskRequirements{Capabilities: []string{"pump"}}})
			if err != nil || res.Status != "awarded" || res.Agreements[0].Participants[0] != "a3" {
				t.Fatalf("res=%+v err=%v", res, err)
			}
			rep, _ := sa.Report(res.Message)
			if len(rep.Silent) != 1 || rep.Silent[0] != "a2" || len(rep.EmptyBids) != 1 || len(rep.Errors) != 0 {
				t.Fatalf("report %+v", rep)
			}
			if d := res.Metrics.Duration; d < coordination.DefaultBidTimeout || d > coordination.DefaultTenderTimeout {
				t.Fatalf("duration %v", d)
			}
		})
	}
}

// Участник при расчёте ставки вызывает MCP-инструмент maif.bid.estimate.
func TestAuctionOverA2A_WithMCP(t *testing.T) {
	ms := mcp.NewServer(mcp.ServerConfig{})
	hs := httptest.NewServer(ms.Handler())
	defer hs.Close()
	mc, err := mcp.Dial(context.Background(), hs.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mc.Close()
	viaMCP := func(base float64, load int) coordination.BidHandler {
		return func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
			var est mcp.BidOutput
			if _, err := mc.Call(ctx, mcp.ToolBidEstimate, mcp.BidInput{TaskID: req.Task.ID, AgentID: req.AgentID, Load: load, BaseCost: base},
				req.AuctionID+"/"+req.AgentID, &est); err != nil {
				return nil, err
			}
			return &coordination.Proposal{ID: req.AgentID, Bid: coordination.Bid{Amount: est.Amount},
				EstimatedDuration: time.Duration(est.DurationMs) * time.Millisecond, QualityEstimate: est.Quality}, nil
		}
	}
	m, _ := auctionOver(t, spec.TransportProtocolJSONRPC, nil, map[string]coordination.BidHandler{
		"a1": viaMCP(10, 3), "a2": viaMCP(10, 1), "a3": viaMCP(12, 0), "a4": viaMCP(10, 5),
	})
	// Тест на реальных часах: тендер, который длился дольше своих дедлайнов
	// (пауза планировщика или ВМ), не показателен и повторяется.
	tenders, stalls := 0, 0
	for i := 0; tenders < 5; i++ {
		start := time.Now()
		res, err := m.Coordinate(context.Background(), &coordination.Task{ID: fmt.Sprint("T-", i), Requirements: coordination.TaskRequirements{Capabilities: []string{"pump"}}})
		if time.Since(start) > 300*time.Millisecond && stalls < 3 {
			stalls++
			continue
		}
		if err != nil || res.Status != "awarded" || res.Agreements[0].Participants[0] != "a2" || res.Metrics.TotalCost != 11 {
			t.Fatalf("res=%+v err=%v", res, err)
		}
		tenders++
	}
	if n := ms.Executions(mcp.ToolBidEstimate); n < 20 || n > int64(4*(tenders+stalls)) {
		t.Fatalf("MCP executions %d, want 20 (4 participants × 5 tenders)", n)
	}
}
