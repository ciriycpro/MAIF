package a2a

import (
	"context"
	"errors"
	"testing"
	"time"

	spec "github.com/a2aproject/a2a-go/v2/a2a"

	"github.com/ciriycpro/maif/agent"
	"github.com/ciriycpro/maif/coordination"
	"github.com/ciriycpro/maif/internal/tlsutil"
)

type participant struct {
	bid   coordination.BidHandler
	award coordination.AwardHandler
}

func participantServer(t testing.TB, id string, p participant, grpcOn bool, pair *tlsutil.Pair) *Server {
	t.Helper()
	cfg := ServerConfig{Executor: NewParticipantExecutor(p.bid, p.award), Card: &agent.AgentCard{ID: id, Name: id, Type: "executor",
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

func fullCycleOver(t *testing.T, proto spec.TransportProtocol, pair *tlsutil.Pair, cfg coordination.AuctionConfig, ps map[string]participant) (*coordination.AuctionBasedMechanism, *coordination.SealedBidAuctioneer, *AuctionTransport) {
	t.Helper()
	tr := NewAuctionTransport()
	t.Cleanup(func() { _ = tr.Close() })
	opts := ClientOptions{Prefer: proto}
	if pair != nil {
		opts.TLS = pair.Client
	}
	var agents []coordination.AgentDescriptor
	for id, p := range ps {
		s := participantServer(t, id, p, proto == spec.TransportProtocolGRPC, pair)
		if err := tr.AddParticipant(context.Background(), id, s.BaseURL, opts); err != nil {
			t.Fatal(err)
		}
		agents = append(agents, coordination.AgentDescriptor{ID: id, Capabilities: []string{"pump"}})
	}
	sa := coordination.NewSealedBidAuctioneer(tr, cfg)
	return coordination.NewAuctionBasedMechanism(sa, agents...), sa, tr
}

func silentAck(ctx context.Context, n *coordination.AwardNotice) error {
	<-ctx.Done()
	return ctx.Err()
}

// Полный цикл по A2A (JSON-RPC, gRPC, с TLS и без): задача победителю, подтверждение;
// молчащий победитель — присуждение следующему; отказ — тоже следующему.
func TestFullCycleOverA2A(t *testing.T) {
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
			var got *coordination.AwardNotice
			mech, sa, _ := fullCycleOver(t, tc.proto, tc.tls, coordination.AuctionConfig{AckTimeout: 40 * time.Millisecond}, map[string]participant{
				"a": {fixed(10), func(ctx context.Context, n *coordination.AwardNotice) error { got = n; return nil }},
				"b": {fixed(12), nil},
			})
			res, err := mech.Coordinate(context.Background(), &coordination.Task{ID: "T1", Requirements: coordination.TaskRequirements{Capabilities: []string{"pump"}}})
			if err != nil || res.Status != "awarded" || res.Agreements[0].Participants[0] != "a" {
				t.Fatalf("res %+v err %v", res, err)
			}
			if got == nil || got.TaskID != "T1" || got.AgentID != "a" || got.Agreement.WinningBid.Amount != 10 || got.Deadline.IsZero() {
				t.Fatalf("notice %+v", got)
			}
			rep, _ := sa.Report(res.Message)
			if rep.AckedAt.IsZero() {
				t.Fatal("no ack recorded")
			}

			// Сценарий требует ставок от всех троих. Если под нагрузкой кто-то не
			// успел со ставкой по новому соединению, сценарий повторяется.
			for attempt := 0; ; attempt++ {
				mech, sa, _ = fullCycleOver(t, tc.proto, tc.tls, coordination.AuctionConfig{AckTimeout: 30 * time.Millisecond}, map[string]participant{
					"a": {fixed(10), silentAck},
					"b": {fixed(12), func(ctx context.Context, n *coordination.AwardNotice) error { return errors.New("busy") }},
					"c": {fixed(14), nil},
				})
				res, err = mech.Coordinate(context.Background(), &coordination.Task{ID: "T2", Requirements: coordination.TaskRequirements{Capabilities: []string{"pump"}}})
				if err != nil || res == nil {
					break
				}
				rep, _ = sa.Report(res.Message)
				if rep != nil && len(rep.Bids) < 3 && attempt < 3 {
					continue
				}
				break
			}
			if err != nil || res.Status != "awarded" || res.Agreements[0].Participants[0] != "c" {
				t.Fatalf("fallback: res %+v err %v", res, err)
			}
			if len(rep.Declined) != 2 || rep.Declined[0] != "a" || rep.Declined[1] != "b" {
				t.Fatalf("declined %v", rep.Declined)
			}
		})
	}
}

// Ping и прогрев: соединение устанавливается при регистрации.
func TestPingWarm(t *testing.T) {
	_, _, tr := fullCycleOver(t, spec.TransportProtocolGRPC, nil, coordination.AuctionConfig{}, map[string]participant{"a": {fixed(1), nil}, "b": {fixed(2), nil}})
	if errs := tr.Warm(context.Background()); len(errs) != 0 {
		t.Fatal(errs)
	}
	if err := tr.Ping(context.Background(), "zzz"); !errors.Is(err, coordination.ErrUnknownParticipant) {
		t.Fatal(err)
	}
}

// Heartbeat: агенты шлют maif.heartbeat реестру по A2A; аукционист зовёт только живых;
// агент замолчал дольше порога — не зовётся; вернулся — снова участвует; все мертвы —
// тендер закрывается без победителя сразу.
func TestHeartbeatFilter(t *testing.T) {
	dir := NewDirectory(nil)
	dir.SetHeartbeatTTL(150 * time.Millisecond)
	regSrv, err := NewServer(ServerConfig{Executor: NewRegistryExecutor(dir), Card: &agent.AgentCard{ID: "registry", Name: "registry", Type: "registry"}})
	if err != nil {
		t.Fatal(err)
	}
	defer regSrv.Close()
	regCl, err := Dial(context.Background(), regSrv.BaseURL, ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer regCl.Close()

	var asked = map[string]int{}
	var mu = make(chan struct{}, 1)
	mu <- struct{}{}
	count := func(id string, h coordination.BidHandler) coordination.BidHandler {
		return func(ctx context.Context, r *coordination.BidRequest) (*coordination.Proposal, error) {
			<-mu
			asked[id]++
			mu <- struct{}{}
			return h(ctx, r)
		}
	}
	mech, _, _ := fullCycleOver(t, spec.TransportProtocolJSONRPC, nil, coordination.AuctionConfig{}, map[string]participant{
		"a": {count("a", fixed(10)), nil}, "b": {count("b", fixed(12)), nil}, "x": {count("x", silentBidder), nil},
	})
	for _, id := range []string{"a", "b", "x"} {
		if err := dir.Register(&agent.AgentCard{ID: id, Name: id, Type: "executor", Endpoints: []agent.A2AEndpoint{{Protocol: "jsonrpc", Address: "127.0.0.1", Port: 1}}}); err != nil {
			t.Fatal(err)
		}
	}
	mech.SetLiveness(dir.Alive)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartHeartbeat(ctx, regCl, "a", 30*time.Millisecond)
	StartHeartbeat(ctx, regCl, "b", 30*time.Millisecond)
	time.Sleep(250 * time.Millisecond) // x молчит дольше порога 150 мс
	if dir.Alive("x") || !dir.Alive("a") {
		t.Fatalf("alive a=%v x=%v", dir.Alive("a"), dir.Alive("x"))
	}
	if c, _ := dir.Get("a"); c.Status.LastActive.IsZero() {
		t.Fatal("LastActive not set")
	}
	tk := func(id string) *coordination.Task {
		return &coordination.Task{ID: id, Requirements: coordination.TaskRequirements{Capabilities: []string{"pump"}}}
	}
	t0 := time.Now()
	res, err := mech.Coordinate(context.Background(), tk("T1"))
	if err != nil || res.Status != "awarded" || time.Since(t0) > 60*time.Millisecond {
		t.Fatalf("res %+v err %v in %v", res, err, time.Since(t0))
	}
	<-mu
	xAsked := asked["x"]
	mu <- struct{}{}
	if xAsked != 0 {
		t.Fatal("dead agent x was asked for a bid")
	}
	// x вернулся
	if err := SendHeartbeat(context.Background(), regCl, "x"); err != nil {
		t.Fatal(err)
	}
	_, _ = mech.Coordinate(context.Background(), tk("T2"))
	<-mu
	xAsked = asked["x"]
	mu <- struct{}{}
	if xAsked != 1 {
		t.Fatalf("x came back but was asked %d times", xAsked)
	}
	// все мертвы
	cancel()
	time.Sleep(200 * time.Millisecond)
	t0 = time.Now()
	res, err = mech.Coordinate(context.Background(), tk("T3"))
	if err != nil || res.Status != "no_winner" || time.Since(t0) > 5*time.Millisecond {
		t.Fatalf("all dead: res %+v err %v in %v", res, err, time.Since(t0))
	}
}
