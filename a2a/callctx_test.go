package a2a

import (
	"context"
	"errors"
	"iter"
	"sync/atomic"
	"testing"
	"time"

	spec "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"go.opentelemetry.io/otel/trace"

	"github.com/ciriycpro/maif/agent"
	"github.com/ciriycpro/maif/coordination"
	"github.com/ciriycpro/maif/internal/tlsutil"
)

var bothProtos = []spec.TransportProtocol{spec.TransportProtocolJSONRPC, spec.TransportProtocolGRPC}

func ctxParticipant(t *testing.T, id string, bid coordination.BidHandler, award coordination.AwardHandler, grpcOn bool, tlsCfg *tlsutil.MutualSet) *Server {
	t.Helper()
	cfg := ServerConfig{Executor: NewParticipantExecutor(bid, award), Card: &agent.AgentCard{ID: id, Name: id, Type: "executor",
		Capabilities: []agent.A2ACapability{{ID: "pump", Name: "pump"}}}}
	if grpcOn {
		cfg.GRPCAddr = "127.0.0.1:0"
	}
	if tlsCfg != nil {
		cfg.TLS = tlsCfg.Server
	}
	s, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func testTask() *coordination.Task {
	return &coordination.Task{ID: "T-1", Type: "setpoint", Requirements: coordination.TaskRequirements{Capabilities: []string{"pump"}}}
}

// Трасса вызывающего доходит до обработчиков ставки и назначения
// (traceparent в заголовках HTTP и в metadata gRPC).
func TestTraceparentReachesHandlers(t *testing.T) {
	tid, _ := trace.TraceIDFromHex("0af7651916cd43dd8448eb211c80319c")
	sid, _ := trace.SpanIDFromHex("b7ad6b7169203331")
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: tid, SpanID: sid, TraceFlags: trace.FlagsSampled})
	for _, proto := range bothProtos {
		t.Run(string(proto), func(t *testing.T) {
			var bidSC, awardSC atomic.Value
			bid := func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
				bidSC.Store(trace.SpanContextFromContext(ctx))
				return &coordination.Proposal{ID: "p", Bid: coordination.Bid{Amount: 1}}, nil
			}
			award := func(ctx context.Context, n *coordination.AwardNotice) error {
				awardSC.Store(trace.SpanContextFromContext(ctx))
				return nil
			}
			s := ctxParticipant(t, "a1", bid, award, proto == spec.TransportProtocolGRPC, nil)
			tr := NewAuctionTransport()
			t.Cleanup(func() { _ = tr.Close() })
			if err := tr.AddParticipant(context.Background(), "a1", s.BaseURL, ClientOptions{Prefer: proto}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(trace.ContextWithSpanContext(context.Background(), sc), 5*time.Second)
			defer cancel()
			if _, err := tr.RequestBid(ctx, &coordination.BidRequest{AuctionID: "au-1", AgentID: "a1", Task: testTask()}); err != nil {
				t.Fatal(err)
			}
			if err := tr.NotifyAward(ctx, &coordination.AwardNotice{AuctionID: "au-1", AgentID: "a1", TaskID: "T-1", Task: testTask()}); err != nil {
				t.Fatal(err)
			}
			for name, v := range map[string]*atomic.Value{"bid": &bidSC, "award": &awardSC} {
				got, _ := v.Load().(trace.SpanContext)
				if got.TraceID() != tid || got.SpanID() != sid || !got.IsRemote() || !got.IsSampled() {
					t.Fatalf("%s handler: trace context %s/%s remote=%v, want %s/%s remote", name, got.TraceID(), got.SpanID(), got.IsRemote(), tid, sid)
				}
			}
			// без span'а в ctx заголовок не выдумывается
			bidSC.Store(trace.SpanContext{})
			if _, err := tr.RequestBid(context.Background(), &coordination.BidRequest{AuctionID: "au-2", AgentID: "a1", Task: testTask()}); err != nil {
				t.Fatal(err)
			}
			if got := bidSC.Load().(trace.SpanContext); got.IsValid() {
				t.Fatalf("trace context without caller span: %v", got)
			}
		})
	}
}

// mTLS: обработчик видит личность из клиентского сертификата; клиент без
// сертификата до обработчика не доходит.
func TestMTLSPeerIdentity(t *testing.T) {
	set, err := tlsutil.Mutual("planner-1", "intruder")
	if err != nil {
		t.Fatal(err)
	}
	for _, proto := range bothProtos {
		t.Run(string(proto), func(t *testing.T) {
			var calls atomic.Int64
			var seen atomic.Value
			bid := func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
				calls.Add(1)
				p, ok := PeerFromContext(ctx)
				if !ok {
					return nil, errors.New("no peer")
				}
				seen.Store(*p)
				if p.CommonName != "planner-1" { // право на операцию — решение обработчика
					return nil, errors.New("forbidden")
				}
				return &coordination.Proposal{ID: "p", Bid: coordination.Bid{Amount: 1}}, nil
			}
			s := ctxParticipant(t, "a1", bid, nil, proto == spec.TransportProtocolGRPC, set)
			dial := func(cfg ClientOptions) (*AuctionTransport, error) {
				tr := NewAuctionTransport()
				t.Cleanup(func() { _ = tr.Close() })
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				return tr, tr.AddParticipant(ctx, "a1", s.BaseURL, cfg)
			}
			req := &coordination.BidRequest{AuctionID: "au-1", AgentID: "a1", Task: testTask()}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			tr, err := dial(ClientOptions{Prefer: proto, TLS: set.Clients["planner-1"]})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tr.RequestBid(ctx, req); err != nil {
				t.Fatalf("permitted client: %v", err)
			}
			p := seen.Load().(Peer)
			if p.CommonName != "planner-1" || len(p.Fingerprint) != 64 {
				t.Fatalf("peer = %+v", p)
			}

			tr2, err := dial(ClientOptions{Prefer: proto, TLS: set.Clients["intruder"]})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tr2.RequestBid(ctx, req); err == nil {
				t.Fatal("client with another identity got a bid")
			}
			if p := seen.Load().(Peer); p.CommonName != "intruder" {
				t.Fatalf("handler saw %q, want intruder", p.CommonName)
			}

			before := calls.Load()
			tr3, err := dial(ClientOptions{Prefer: proto, TLS: set.NoCert})
			if err == nil {
				_, err = tr3.RequestBid(ctx, req)
			}
			if err == nil {
				t.Fatal("client without certificate was served")
			}
			if calls.Load() != before {
				t.Fatal("handler was called for a client without certificate")
			}
		})
	}
}

// Без mTLS личности нет — обработчик это видит.
func TestNoPeerWithoutClientCert(t *testing.T) {
	var ok atomic.Bool
	ok.Store(true)
	bid := func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
		_, has := PeerFromContext(ctx)
		ok.Store(has)
		return &coordination.Proposal{Empty: true}, nil
	}
	s := ctxParticipant(t, "a1", bid, nil, false, nil)
	tr := NewAuctionTransport()
	t.Cleanup(func() { _ = tr.Close() })
	if err := tr.AddParticipant(context.Background(), "a1", s.BaseURL, ClientOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := tr.RequestBid(context.Background(), &coordination.BidRequest{AuctionID: "au", AgentID: "a1", Task: testTask()}); err != nil {
		t.Fatal(err)
	}
	if ok.Load() {
		t.Fatal("peer identity without client certificate")
	}
}

// maif.type сверяется с data.kind на сервере и на клиенте.
func TestMetaTypeChecked(t *testing.T) {
	for _, proto := range bothProtos {
		t.Run(string(proto), func(t *testing.T) {
			var calls atomic.Int64
			bid := func(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
				calls.Add(1)
				return &coordination.Proposal{ID: "p", Bid: coordination.Bid{Amount: 1}}, nil
			}
			s := ctxParticipant(t, "a1", bid, nil, proto == spec.TransportProtocolGRPC, nil)
			c, err := Dial(context.Background(), s.BaseURL, ClientOptions{Prefer: proto})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = c.Close() })
			cfp := func() *spec.Message {
				return spec.NewMessage(spec.MessageRoleUser, spec.NewDataPart(JSONValue(wireCFP{Kind: KindCallForBids, AuctionID: "au", AgentID: "a1", Task: wireTask{ID: "T-1"}})))
			}
			// расхождение — отказ, обработчик не вызван
			m := cfp()
			m.SetMeta(MetaType, KindPing)
			if res, err := c.Send(context.Background(), m); err == nil {
				if _, isMsg := res.(*spec.Message); isMsg {
					t.Fatal("mismatched maif.type was accepted")
				}
			}
			if calls.Load() != 0 {
				t.Fatal("handler called on mismatched maif.type")
			}
			// сторонний клиент без maif.type — принимается по data.kind
			res, err := c.Send(context.Background(), cfp())
			if err != nil {
				t.Fatal(err)
			}
			var b wireBid
			if reply, ok := res.(*spec.Message); !ok || dataOf(reply, &b) != nil || b.Kind != KindBid {
				t.Fatalf("no bid for message without maif.type: %T", res)
			}
		})
	}

	// клиент: ответ участника с расходящимся maif.type отклоняется
	bad := a2asrv.AgentExecutorFunc(func(ctx context.Context, ec *a2asrv.ExecutorContext) iter.Seq2[spec.Event, error] {
		return func(yield func(spec.Event, error) bool) {
			m := spec.NewMessage(spec.MessageRoleAgent, spec.NewDataPart(JSONValue(wireBid{Kind: KindBid, ID: "p", Amount: 1})))
			m.SetMeta(MetaType, KindAwardAck)
			yield(m, nil)
		}
	})
	s, err := NewServer(ServerConfig{Executor: bad, Card: &agent.AgentCard{ID: "bad", Name: "bad", Type: "executor",
		Capabilities: []agent.A2ACapability{{ID: "pump", Name: "pump"}}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	tr := NewAuctionTransport()
	t.Cleanup(func() { _ = tr.Close() })
	if err := tr.AddParticipant(context.Background(), "bad", s.BaseURL, ClientOptions{}); err != nil {
		t.Fatal(err)
	}
	_, err = tr.RequestBid(context.Background(), &coordination.BidRequest{AuctionID: "au", AgentID: "bad", Task: testTask()})
	if !errors.Is(err, ErrTypeMismatch) {
		t.Fatalf("RequestBid error = %v, want ErrTypeMismatch", err)
	}
}
