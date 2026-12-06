package coordination

// МАИФ: транспорт B — gRPC unary (loopback/сеть): Bidder.RequestBid как
// unary RPC с дедлайном.
//
// Чтобы не тянуть protoc в сборку, сообщения кодируются JSON через
// собственный grpc-кодек, ServiceDesc описан вручную. Переход на
// protobuf-схему — отдельная задача.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	bidderServiceName = "maif.coordination.v1.Bidder"
	requestBidMethod  = "/" + bidderServiceName + "/RequestBid"
)

// jsonCodec — grpc-кодек JSON.
type jsonCodec struct{}

func (jsonCodec) Marshal(v interface{}) ([]byte, error)      { return json.Marshal(v) }
func (jsonCodec) Unmarshal(data []byte, v interface{}) error { return json.Unmarshal(data, v) }
func (jsonCodec) Name() string                               { return "maif-json" }

type wireTask struct {
	ID           string                 `json:"id"`
	Type         string                 `json:"type,omitempty"`
	Description  string                 `json:"description,omitempty"`
	Capabilities []string               `json:"capabilities,omitempty"`
	MaxCost      float64                `json:"max_cost,omitempty"`
	MinQuality   float64                `json:"min_quality,omitempty"`
	DeadlineNs   int64                  `json:"deadline_ns,omitempty"`
	Priority     int                    `json:"priority,omitempty"`
	Payload      interface{}            `json:"payload,omitempty"`
	Metadata     map[string]interface{} `json:"metadata,omitempty"`
}

type wireBidRequest struct {
	AuctionID  string   `json:"auction_id"`
	AgentID    string   `json:"agent_id"`
	Task       wireTask `json:"task"`
	DeadlineNs int64    `json:"deadline_ns"`
}

type wireProposal struct {
	ID                  string                 `json:"id,omitempty"`
	Empty               bool                   `json:"empty,omitempty"`
	Amount              float64                `json:"amount,omitempty"`
	Currency            string                 `json:"currency,omitempty"`
	EstimatedDurationNs int64                  `json:"estimated_duration_ns,omitempty"`
	QualityEstimate     float64                `json:"quality_estimate,omitempty"`
	Conditions          map[string]interface{} `json:"conditions,omitempty"`
	ExpiresAtNs         int64                  `json:"expires_at_ns,omitempty"`
}

func unixNs(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

func fromNs(ns int64) time.Time {
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

func toWireRequest(r *BidRequest) *wireBidRequest {
	w := &wireBidRequest{AuctionID: r.AuctionID, AgentID: r.AgentID, DeadlineNs: unixNs(r.Deadline)}
	if t := r.Task; t != nil {
		w.Task = wireTask{
			ID: t.ID, Type: t.Type, Description: t.Description,
			Capabilities: t.Requirements.Capabilities,
			MaxCost:      t.Requirements.MaxCost, MinQuality: t.Requirements.MinQuality,
			DeadlineNs: unixNs(t.Deadline), Priority: t.Priority,
			Payload: t.Payload, Metadata: t.Metadata,
		}
	}
	return w
}

func fromWireRequest(w *wireBidRequest) *BidRequest {
	return &BidRequest{
		AuctionID: w.AuctionID,
		AgentID:   w.AgentID,
		Deadline:  fromNs(w.DeadlineNs),
		Task: &Task{
			ID: w.Task.ID, Type: w.Task.Type, Description: w.Task.Description,
			Requirements: TaskRequirements{
				Capabilities: w.Task.Capabilities,
				MaxCost:      w.Task.MaxCost, MinQuality: w.Task.MinQuality,
			},
			Deadline: fromNs(w.Task.DeadlineNs), Priority: w.Task.Priority,
			Payload: w.Task.Payload, Metadata: w.Task.Metadata,
		},
	}
}

func toWireProposal(p *Proposal) *wireProposal {
	if p == nil || p.Empty {
		return &wireProposal{Empty: true}
	}
	return &wireProposal{
		ID: p.ID, Amount: p.Bid.Amount, Currency: p.Bid.Currency,
		EstimatedDurationNs: int64(p.EstimatedDuration),
		QualityEstimate:     p.QualityEstimate,
		Conditions:          p.Conditions,
		ExpiresAtNs:         unixNs(p.ExpiresAt),
	}
}

func fromWireProposal(w *wireProposal) *Proposal {
	if w.Empty {
		return &Proposal{Empty: true}
	}
	return &Proposal{
		ID:                w.ID,
		Bid:               Bid{Amount: w.Amount, Currency: w.Currency},
		EstimatedDuration: time.Duration(w.EstimatedDurationNs),
		QualityEstimate:   w.QualityEstimate,
		Conditions:        w.Conditions,
		ExpiresAt:         fromNs(w.ExpiresAtNs),
	}
}

// bidderService — интерфейс для ServiceDesc.
type bidderService interface {
	requestBid(ctx context.Context, req *wireBidRequest) (*wireProposal, error)
}

var bidderServiceDesc = grpc.ServiceDesc{
	ServiceName: bidderServiceName,
	HandlerType: (*bidderService)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "RequestBid",
		Handler: func(srv interface{}, ctx context.Context, dec func(interface{}) error, _ grpc.UnaryServerInterceptor) (interface{}, error) {
			in := new(wireBidRequest)
			if err := dec(in); err != nil {
				return nil, err
			}
			return srv.(bidderService).requestBid(ctx, in)
		},
	}},
	Streams:  []grpc.StreamDesc{},
	Metadata: "maif/coordination/transport_grpc.go",
}

// BidderServer — gRPC-сервер участника(ов). Один сервер может обслуживать
// нескольких агентов (маршрутизация по AgentID).
type BidderServer struct {
	mu       sync.RWMutex
	handlers map[string]BidHandler
	srv      *grpc.Server
}

// NewBidderServer создаёт сервер.
func NewBidderServer(opts ...grpc.ServerOption) *BidderServer {
	b := &BidderServer{handlers: make(map[string]BidHandler)}
	opts = append([]grpc.ServerOption{grpc.ForceServerCodec(jsonCodec{})}, opts...)
	b.srv = grpc.NewServer(opts...)
	b.srv.RegisterService(&bidderServiceDesc, b)
	return b
}

// Register регистрирует обработчик агента.
func (b *BidderServer) Register(agentID string, h BidHandler) {
	b.mu.Lock()
	b.handlers[agentID] = h
	b.mu.Unlock()
}

// Serve обслуживает соединения (блокирует).
func (b *BidderServer) Serve(lis net.Listener) error { return b.srv.Serve(lis) }

// Stop останавливает сервер.
func (b *BidderServer) Stop() { b.srv.Stop() }

func (b *BidderServer) requestBid(ctx context.Context, in *wireBidRequest) (*wireProposal, error) {
	b.mu.RLock()
	h := b.handlers[in.AgentID]
	b.mu.RUnlock()
	if h == nil {
		return nil, status.Errorf(codes.NotFound, "unknown participant %q", in.AgentID)
	}
	p, err := h(ctx, fromWireRequest(in))
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, status.Error(codes.DeadlineExceeded, err.Error())
		}
		if errors.Is(err, context.Canceled) {
			return nil, status.Error(codes.Canceled, err.Error())
		}
		return nil, status.Error(codes.Unknown, err.Error())
	}
	return toWireProposal(p), nil
}

// GRPCTransport — клиентская сторона: соединение на участника.
type GRPCTransport struct {
	mu    sync.RWMutex
	conns map[string]*grpc.ClientConn
}

// NewGRPCTransport создаёт транспорт.
func NewGRPCTransport() *GRPCTransport {
	return &GRPCTransport{conns: make(map[string]*grpc.ClientConn)}
}

// AddParticipant регистрирует адрес участника (без TLS — loopback/стенд).
func (t *GRPCTransport) AddParticipant(agentID, addr string, opts ...grpc.DialOption) error {
	opts = append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(jsonCodec{})),
	}, opts...)
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return fmt.Errorf("dial %s: %w", addr, err)
	}
	conn.Connect()
	t.mu.Lock()
	if old := t.conns[agentID]; old != nil {
		_ = old.Close()
	}
	t.conns[agentID] = conn
	t.mu.Unlock()
	return nil
}

// Close закрывает соединения.
func (t *GRPCTransport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	var first error
	for id, c := range t.conns {
		if err := c.Close(); err != nil && first == nil {
			first = err
		}
		delete(t.conns, id)
	}
	return first
}

// RequestBid — unary RPC; дедлайн ставки передаётся через ctx (grpc-timeout).
func (t *GRPCTransport) RequestBid(ctx context.Context, req *BidRequest) (*Proposal, error) {
	t.mu.RLock()
	conn := t.conns[req.AgentID]
	t.mu.RUnlock()
	if conn == nil {
		return nil, ErrUnknownParticipant
	}
	out := new(wireProposal)
	if err := conn.Invoke(ctx, requestBidMethod, toWireRequest(req), out); err != nil {
		switch status.Code(err) {
		case codes.DeadlineExceeded:
			return nil, context.DeadlineExceeded
		case codes.Canceled:
			return nil, context.Canceled
		}
		return nil, err
	}
	return fromWireProposal(out), nil
}
