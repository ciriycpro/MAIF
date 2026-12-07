package a2a

// МАИФ: транспорт C аукциона — запрос ставки и ставка ходят A2A-сообщениями
// (SendMessage) через биндинг A2A v1.0: JSON-RPC/HTTP(S) или gRPC.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"sync"
	"time"

	spec "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"

	"github.com/ciriycpro/maif/coordination"
)

// Типы сообщений аукциона (metadata maif.type и поле kind в DataPart).
const (
	KindCallForBids = "maif.call_for_bids"
	KindBid         = "maif.bid"
	// v3.2: полный цикл — задача победителю и подтверждение приёма;
	// ping — прогрев и проверка живости соединения с участником.
	KindAward    = "maif.award"
	KindAwardAck = "maif.award_ack"
	KindPing     = "maif.ping"
	KindPong     = "maif.pong"
)

type wireAward struct {
	Kind        string   `json:"kind"`
	AuctionID   string   `json:"auction_id"`
	AgentID     string   `json:"agent_id"`
	AgreementID string   `json:"agreement_id,omitempty"`
	Amount      float64  `json:"amount,omitempty"`
	Currency    string   `json:"currency,omitempty"`
	DeadlineNs  int64    `json:"deadline_ns"`
	Task        wireTask `json:"task"`
}

type wireAwardAck struct {
	Kind     string `json:"kind"`
	Accepted bool   `json:"accepted"`
	Reason   string `json:"reason,omitempty"`
}

type wireKind struct {
	Kind string `json:"kind"`
}

type wireTask struct {
	ID           string                 `json:"id"`
	Type         string                 `json:"type,omitempty"`
	Description  string                 `json:"description,omitempty"`
	Capabilities []string               `json:"capabilities,omitempty"`
	MaxCost      float64                `json:"max_cost,omitempty"`
	MinQuality   float64                `json:"min_quality,omitempty"`
	DeadlineNs   int64                  `json:"deadline_ns,omitempty"`
	Priority     int                    `json:"priority,omitempty"`
	Metadata     map[string]interface{} `json:"metadata,omitempty"`
}

type wireCFP struct {
	Kind       string   `json:"kind"`
	AuctionID  string   `json:"auction_id"`
	AgentID    string   `json:"agent_id"`
	DeadlineNs int64    `json:"deadline_ns"`
	Task       wireTask `json:"task"`
}

type wireBid struct {
	Kind                string  `json:"kind"`
	ID                  string  `json:"id,omitempty"`
	Empty               bool    `json:"empty,omitempty"`
	Amount              float64 `json:"amount,omitempty"`
	Currency            string  `json:"currency,omitempty"`
	EstimatedDurationNs int64   `json:"estimated_duration_ns,omitempty"`
	QualityEstimate     float64 `json:"quality_estimate,omitempty"`
	ExpiresAtNs         int64   `json:"expires_at_ns,omitempty"`
}

func ns(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

func fromNs(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.Unix(0, v)
}

// ErrTypeMismatch — metadata maif.type не совпадает с data.kind.
var ErrTypeMismatch = errors.New("a2a: maif.type does not match data.kind")

// checkMetaType сверяет metadata["maif.type"] с типом из тела (v0.3.3).
// Сообщение без maif.type (сторонний клиент A2A) допустимо: тип берётся
// из data.kind; заданный, но другой maif.type — отказ.
func checkMetaType(m *spec.Message, kind string) error {
	if m == nil || m.Metadata == nil {
		return nil
	}
	v, ok := m.Metadata[MetaType]
	if !ok {
		return nil
	}
	if s, _ := v.(string); s != kind {
		return fmt.Errorf("%w: maif.type=%v, kind=%q", ErrTypeMismatch, v, kind)
	}
	return nil
}

func dataOf(m *spec.Message, dst any) error {
	if m == nil {
		return errors.New("a2a: nil message")
	}
	for _, p := range m.Parts {
		if p != nil && p.Data() != nil {
			b, err := json.Marshal(p.Data())
			if err != nil {
				return err
			}
			return json.Unmarshal(b, dst)
		}
	}
	return errors.New("a2a: message has no data part")
}

// AuctionTransport — coordination.BidTransport поверх A2A: участник —
// A2A-агент, клиент на участника создаётся по его карточке.
type AuctionTransport struct {
	mu      sync.RWMutex
	clients map[string]*Client
	// RetryOnConnError — один повтор запроса ставки или присуждения, если
	// запрос упал не по дедлайну (обрыв соединения, участник перезапущен);
	// повтор — в пределах того же дедлайна (v3.2, S10). Участник отвечает
	// идемпотентно: тот же тендер — та же ставка.
	RetryOnConnError bool
}

// NewAuctionTransport создаёт транспорт.
func NewAuctionTransport() *AuctionTransport {
	return &AuctionTransport{clients: map[string]*Client{}}
}

// AddParticipant — участник по базовому URL (карточка /.well-known/agent-card.json).
func (t *AuctionTransport) AddParticipant(ctx context.Context, agentID, baseURL string, opts ClientOptions) error {
	c, err := Dial(ctx, baseURL, opts)
	if err != nil {
		return err
	}
	t.AddClient(agentID, c)
	return nil
}

// AddClient — участник по готовому клиенту.
func (t *AuctionTransport) AddClient(agentID string, c *Client) {
	t.mu.Lock()
	if old := t.clients[agentID]; old != nil {
		_ = old.Close()
	}
	t.clients[agentID] = c
	t.mu.Unlock()
}

// Close закрывает клиентов.
func (t *AuctionTransport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, c := range t.clients {
		_ = c.Close()
		delete(t.clients, id)
	}
	return nil
}

func toWireTask(tk *coordination.Task) wireTask {
	if tk == nil {
		return wireTask{}
	}
	return wireTask{ID: tk.ID, Type: tk.Type, Description: tk.Description, Capabilities: tk.Requirements.Capabilities,
		MaxCost: tk.Requirements.MaxCost, MinQuality: tk.Requirements.MinQuality, DeadlineNs: ns(tk.Deadline),
		Priority: tk.Priority, Metadata: tk.Metadata}
}

func fromWireTask(w wireTask) *coordination.Task {
	return &coordination.Task{ID: w.ID, Type: w.Type, Description: w.Description, Priority: w.Priority,
		Deadline: fromNs(w.DeadlineNs), Metadata: w.Metadata,
		Requirements: coordination.TaskRequirements{Capabilities: w.Capabilities, MaxCost: w.MaxCost, MinQuality: w.MinQuality}}
}

// send — SendMessage с одним повтором после обрыва (RetryOnConnError).
func (t *AuctionTransport) send(ctx context.Context, c *Client, m *spec.Message) (spec.SendMessageResult, error) {
	res, err := c.Send(ctx, m)
	if err != nil && t.RetryOnConnError && ctx.Err() == nil {
		res, err = c.Send(ctx, m)
	}
	return res, err
}

func (t *AuctionTransport) client(agentID string) *Client {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.clients[agentID]
}

// NotifyAward — coordination.AwardNotifier (v3.2): SendMessage maif.award
// победителю; ответ maif.award_ack — подтверждение приёма (accepted) или
// отказ. Дедлайн подтверждения — дедлайн ctx.
func (t *AuctionTransport) NotifyAward(ctx context.Context, n *coordination.AwardNotice) error {
	c := t.client(n.AgentID)
	if c == nil {
		return coordination.ErrUnknownParticipant
	}
	w := wireAward{Kind: KindAward, AuctionID: n.AuctionID, AgentID: n.AgentID, DeadlineNs: ns(n.Deadline), Task: toWireTask(n.Task)}
	if ag := n.Agreement; ag != nil {
		w.AgreementID = ag.ID
		if ag.WinningBid != nil {
			w.Amount, w.Currency = ag.WinningBid.Amount, ag.WinningBid.Currency
		}
	}
	m := spec.NewMessage(spec.MessageRoleUser, spec.NewDataPart(JSONValue(w)))
	m.ContextID = n.AuctionID
	m.SetMeta(MetaType, KindAward)
	res, err := t.send(ctx, c, m)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	reply, ok := res.(*spec.Message)
	if !ok {
		return fmt.Errorf("a2a: winner %s answered %T, want Message", n.AgentID, res)
	}
	var a wireAwardAck
	if err := dataOf(reply, &a); err != nil {
		return err
	}
	if a.Kind != KindAwardAck {
		return fmt.Errorf("a2a: unexpected reply kind %q", a.Kind)
	}
	if err := checkMetaType(reply, a.Kind); err != nil {
		return err
	}
	if !a.Accepted {
		return fmt.Errorf("%w: %s", coordination.ErrAwardDeclined, a.Reason)
	}
	return nil
}

// Ping — maif.ping → maif.pong: проверка живости участника и прогрев
// соединения (HTTP/2, TLS, gRPC) до первого тендера.
func (t *AuctionTransport) Ping(ctx context.Context, agentID string) error {
	c := t.client(agentID)
	if c == nil {
		return coordination.ErrUnknownParticipant
	}
	m := spec.NewMessage(spec.MessageRoleUser, spec.NewDataPart(JSONValue(wireKind{Kind: KindPing})))
	m.SetMeta(MetaType, KindPing)
	res, err := c.Send(ctx, m)
	if err != nil {
		return err
	}
	reply, ok := res.(*spec.Message)
	var k wireKind
	if !ok || dataOf(reply, &k) != nil || k.Kind != KindPong || checkMetaType(reply, k.Kind) != nil {
		return fmt.Errorf("a2a: participant %s: bad pong", agentID)
	}
	return nil
}

// Participants — идентификаторы участников.
func (t *AuctionTransport) Participants() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]string, 0, len(t.clients))
	for id := range t.clients {
		out = append(out, id)
	}
	return out
}

// Warm пингует всех участников (соединения устанавливаются при регистрации,
// а не на первом тендере). Возвращает ошибки по участникам.
func (t *AuctionTransport) Warm(ctx context.Context) map[string]error {
	ids := t.Participants()
	out := map[string]error{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if err := t.Ping(ctx, id); err != nil {
				mu.Lock()
				out[id] = err
				mu.Unlock()
			}
		}(id)
	}
	wg.Wait()
	return out
}

// KeepAlive — постоянные соединения с проверкой живости: пинг всех
// участников каждые interval (таймаут пинга — timeout). onResult (может
// быть nil) получает итог каждого пинга — например, для heartbeat реестра
// (Directory.Heartbeat при успехе). Останавливается отменой ctx.
func (t *AuctionTransport) KeepAlive(ctx context.Context, interval, timeout time.Duration, onResult func(agentID string, err error)) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		for _, id := range t.Participants() {
			go func(id string) {
				pctx, cancel := context.WithTimeout(ctx, timeout)
				err := t.Ping(pctx, id)
				cancel()
				if onResult != nil && ctx.Err() == nil {
					onResult(id, err)
				}
			}(id)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// RequestBid — SendMessage с call-for-bids; дедлайн ставки — дедлайн ctx.
func (t *AuctionTransport) RequestBid(ctx context.Context, req *coordination.BidRequest) (*coordination.Proposal, error) {
	t.mu.RLock()
	c := t.clients[req.AgentID]
	t.mu.RUnlock()
	if c == nil {
		return nil, coordination.ErrUnknownParticipant
	}
	cfp := wireCFP{Kind: KindCallForBids, AuctionID: req.AuctionID, AgentID: req.AgentID, DeadlineNs: ns(req.Deadline), Task: toWireTask(req.Task)}
	m := spec.NewMessage(spec.MessageRoleUser, spec.NewDataPart(JSONValue(cfp)))
	m.ContextID = req.AuctionID
	m.SetMeta(MetaType, KindCallForBids)
	res, err := t.send(ctx, c, m)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	reply, ok := res.(*spec.Message)
	if !ok {
		return nil, fmt.Errorf("a2a: participant %s answered %T, want Message", req.AgentID, res)
	}
	var b wireBid
	if err := dataOf(reply, &b); err != nil {
		return nil, err
	}
	if b.Kind != KindBid {
		return nil, fmt.Errorf("a2a: unexpected reply kind %q", b.Kind)
	}
	if err := checkMetaType(reply, b.Kind); err != nil {
		return nil, err
	}
	if b.Empty {
		return &coordination.Proposal{Empty: true}, nil
	}
	return &coordination.Proposal{
		ID: b.ID, Bid: coordination.Bid{Amount: b.Amount, Currency: b.Currency},
		EstimatedDuration: time.Duration(b.EstimatedDurationNs), QualityEstimate: b.QualityEstimate,
		ExpiresAt: fromNs(b.ExpiresAtNs),
	}, nil
}

// NewBidderExecutor — A2A-исполнитель участника аукциона: call-for-bids →
// coordination.BidHandler → ставка (или пустая ставка) A2A-сообщением.
// Присуждение (maif.award) подтверждается сразу, ping — pong.
func NewBidderExecutor(h coordination.BidHandler) a2asrv.AgentExecutor {
	return NewParticipantExecutor(h, nil)
}

// NewParticipantExecutor — участник аукциона с логикой приёма задачи
// (v3.2): award == nil — присуждение подтверждается сразу; иначе ответ
// обработчика: nil — принято, ошибка — отказ (accepted=false). Дедлайн
// подтверждения из сообщения ограничивает обработчик.
func NewParticipantExecutor(h coordination.BidHandler, award coordination.AwardHandler) a2asrv.AgentExecutor {
	return a2asrv.AgentExecutorFunc(func(ctx context.Context, ec *a2asrv.ExecutorContext) iter.Seq2[spec.Event, error] {
		return func(yield func(spec.Event, error) bool) {
			var k wireKind
			if err := dataOf(ec.Message, &k); err != nil {
				yield(nil, fmt.Errorf("a2a: participant: %v", err))
				return
			}
			if err := checkMetaType(ec.Message, k.Kind); err != nil {
				yield(nil, fmt.Errorf("a2a: participant: %w", err))
				return
			}
			ctx := callContext(ctx, ec) // трасса и личность вызывающего
			reply := func(kind string, v any) {
				m := spec.NewMessage(spec.MessageRoleAgent, spec.NewDataPart(JSONValue(v)))
				m.ContextID = ec.ContextID
				m.SetMeta(MetaType, kind)
				yield(m, nil)
			}
			switch k.Kind {
			case KindPing:
				reply(KindPong, wireKind{Kind: KindPong})
				return
			case KindAward:
				var w wireAward
				if err := dataOf(ec.Message, &w); err != nil {
					yield(nil, err)
					return
				}
				ack := wireAwardAck{Kind: KindAwardAck, Accepted: true}
				if award != nil {
					n := &coordination.AwardNotice{AuctionID: w.AuctionID, TaskID: w.Task.ID, AgentID: w.AgentID, Task: fromWireTask(w.Task), Deadline: fromNs(w.DeadlineNs),
						Agreement: &coordination.Agreement{ID: w.AgreementID, TaskID: w.Task.ID, Participants: []string{w.AgentID}, WinningBid: &coordination.Bid{Amount: w.Amount, Currency: w.Currency}}}
					actx := ctx
					if d := n.Deadline; !d.IsZero() {
						var cancel context.CancelFunc
						actx, cancel = context.WithDeadline(ctx, d)
						defer cancel()
					}
					if err := award(actx, n); err != nil {
						ack.Accepted, ack.Reason = false, err.Error()
					}
				}
				reply(KindAwardAck, ack)
				return
			case KindCallForBids:
			default:
				yield(nil, fmt.Errorf("a2a: participant: unexpected message kind %q", k.Kind))
				return
			}
			var cfp wireCFP
			if err := dataOf(ec.Message, &cfp); err != nil {
				yield(nil, err)
				return
			}
			req := &coordination.BidRequest{AuctionID: cfp.AuctionID, AgentID: cfp.AgentID, Deadline: fromNs(cfp.DeadlineNs), Task: fromWireTask(cfp.Task)}
			if d := req.Deadline; !d.IsZero() {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, d)
				defer cancel()
			}
			p, err := h(ctx, req)
			if err != nil {
				yield(nil, err)
				return
			}
			b := wireBid{Kind: KindBid, Empty: p == nil || p.Empty}
			if !b.Empty {
				b.ID, b.Amount, b.Currency = p.ID, p.Bid.Amount, p.Bid.Currency
				b.EstimatedDurationNs, b.QualityEstimate, b.ExpiresAtNs = int64(p.EstimatedDuration), p.QualityEstimate, ns(p.ExpiresAt)
			}
			reply(KindBid, b)
		}
	})
}

var (
	_ coordination.BidTransport  = (*AuctionTransport)(nil)
	_ coordination.AwardNotifier = (*AuctionTransport)(nil)
)
