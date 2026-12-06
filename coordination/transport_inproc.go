package coordination

// МАИФ: транспорт A — in-process (горутины и каналы). Измеряет чистую
// стоимость логики аукциона без сети и сериализации.

import (
	"context"
	"sync"
)

// InProcTransport — участники в том же процессе.
type InProcTransport struct {
	mu       sync.RWMutex
	handlers map[string]BidHandler
	awards   map[string]AwardHandler
}

// NewInProcTransport создаёт транспорт.
func NewInProcTransport() *InProcTransport {
	return &InProcTransport{handlers: make(map[string]BidHandler)}
}

// Register регистрирует участника.
func (t *InProcTransport) Register(agentID string, h BidHandler) {
	t.mu.Lock()
	t.handlers[agentID] = h
	t.mu.Unlock()
}

// RegisterAward задаёт обработчик присуждения участника (v3.2); без него
// присуждение подтверждается сразу.
func (t *InProcTransport) RegisterAward(agentID string, h AwardHandler) {
	t.mu.Lock()
	if t.awards == nil {
		t.awards = make(map[string]AwardHandler)
	}
	t.awards[agentID] = h
	t.mu.Unlock()
}

// NotifyAward — AwardNotifier: задача победителю, ожидание подтверждения
// (ответ обработчика) или дедлайна ctx.
func (t *InProcTransport) NotifyAward(ctx context.Context, n *AwardNotice) error {
	t.mu.RLock()
	_, known := t.handlers[n.AgentID]
	h := t.awards[n.AgentID]
	t.mu.RUnlock()
	if !known {
		return ErrUnknownParticipant
	}
	if h == nil {
		return ctx.Err()
	}
	reply := make(chan error, 1)
	go func() { reply <- h(ctx, n) }()
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Unregister удаляет участника.
func (t *InProcTransport) Unregister(agentID string) {
	t.mu.Lock()
	delete(t.handlers, agentID)
	delete(t.awards, agentID)
	t.mu.Unlock()
}

type bidResult struct {
	p   *Proposal
	err error
}

// RequestBid передаёт запрос участнику (его горутине) и ждёт ответа по
// каналу либо отмены ctx (дедлайн ставки).
func (t *InProcTransport) RequestBid(ctx context.Context, req *BidRequest) (*Proposal, error) {
	t.mu.RLock()
	h := t.handlers[req.AgentID]
	t.mu.RUnlock()
	if h == nil {
		return nil, ErrUnknownParticipant
	}
	reply := make(chan bidResult, 1) // буфер: опоздавший участник не зависает
	go func() {
		p, err := h(ctx, req)
		reply <- bidResult{p, err}
	}()
	select {
	case r := <-reply:
		return r.p, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

var _ AwardNotifier = (*InProcTransport)(nil)
