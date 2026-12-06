package metrics

import (
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ciriycpro/maif/agent"
	"github.com/ciriycpro/maif/coordination"
)

func TestPrometheusEndpoint(t *testing.T) {
	r := New()
	// agent.MetricsCollector из депоната — через BaseAgent
	a, _ := agent.NewBaseAgentWithOptions(agent.AgentConfig{ID: "a1", Type: "executor"}, agent.WithMetrics(r))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_ = a.Initialize(ctx)
	_ = a.Start(ctx)
	_ = a.HandleMessage(ctx, &agent.Message{ID: "m1", Type: "task"})
	r.ObserveHistogram("bid_seconds", 0.012, map[string]string{"agent": "a1"})

	tr := coordination.NewInProcTransport()
	tr.Register("x", func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
		return &coordination.Proposal{Bid: coordination.Bid{Amount: 1}}, nil
	})
	tr.Register("s", func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) { <-ctx.Done(); return nil, ctx.Err() })
	sa := coordination.NewSealedBidAuctioneer(tr, coordination.AuctionConfig{BidTimeout: 20 * time.Millisecond})
	m := coordination.NewAuctionBasedMechanism(sa, coordination.AgentDescriptor{ID: "x"}, coordination.AgentDescriptor{ID: "s"})
	res, err := m.Coordinate(ctx, &coordination.Task{ID: "T"})
	if err != nil {
		t.Fatal(err)
	}
	rep, _ := sa.Report(res.Message)
	r.ObserveTender(res, rep)

	srv := httptest.NewServer(r.Handler())
	defer srv.Close()
	resp, err := srv.Client().Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	body := string(b)
	for _, want := range []string{
		`maif_messages_received{agent_id="a1",agent_type="executor",msg_type="task"} 1`,
		`maif_auction_tenders_total{status="awarded"} 1`,
		`maif_auction_silent_participants_total 1`,
		`maif_auction_tender_duration_seconds_bucket{status="awarded",le="0.025"} 1`,
		`maif_bid_seconds_count{agent="a1"} 1`,
		`go_goroutines`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics lacks %q", want)
		}
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain") {
		t.Errorf("content-type %s", resp.Header.Get("Content-Type"))
	}
}
