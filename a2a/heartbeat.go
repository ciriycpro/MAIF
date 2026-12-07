package a2a

// МАИФ v3.2: heartbeat реестра агентов и фильтр участников тендера.
//
// Реестр (Directory) хранит время последнего отклика каждого агента
// (регистрация, heartbeat агента, успешный ping) и порог свежести TTL.
// Аукционист зовёт в тендер только агентов со свежим heartbeat:
//
//	mech.SetLiveness(dir.Alive)
//
// Агент, переставший отвечать внутри порога, остаётся обычным «молчащим»
// участником — его закрывает дедлайн ставки.
//
// Источники heartbeat:
//   - агент сам шлёт maif.heartbeat реестру по A2A (StartHeartbeat →
//     NewRegistryExecutor) — «push», по умолчанию каждые 5 с;
//   - аукционист пингует участников (AuctionTransport.KeepAlive) и отмечает
//     успешные пинги (Directory.Heartbeat) — «pull».

import (
	"context"
	"fmt"
	"iter"
	"time"

	spec "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
)

// Параметры по умолчанию.
const (
	DefaultHeartbeatInterval = 5 * time.Second
	// DefaultHeartbeatTTL — порог свежести: три пропущенных heartbeat.
	DefaultHeartbeatTTL = 3 * DefaultHeartbeatInterval
	KindHeartbeat       = "maif.heartbeat"
	KindHeartbeatAck    = "maif.heartbeat_ack"
)

// SetHeartbeatTTL задаёт порог свежести (≤ 0 — по умолчанию).
func (d *Directory) SetHeartbeatTTL(ttl time.Duration) {
	if ttl <= 0 {
		ttl = DefaultHeartbeatTTL
	}
	d.mu.Lock()
	d.ttl = ttl
	d.mu.Unlock()
}

// HeartbeatTTL — текущий порог свежести.
func (d *Directory) HeartbeatTTL() time.Duration {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.ttl
}

// Heartbeat отмечает отклик агента сейчас; в карточке — Status.LastActive.
func (d *Directory) Heartbeat(agentID string) error {
	return d.HeartbeatAt(agentID, time.Now())
}

// HeartbeatAt — отклик агента в момент at (для тестов и ретрансляции).
func (d *Directory) HeartbeatAt(agentID string, at time.Time) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	c, ok := d.cards[agentID]
	if !ok {
		return fmt.Errorf("a2a: agent %s not registered", agentID)
	}
	if at.After(d.seen[agentID]) {
		d.seen[agentID] = at
		cp := *c // карточку отдаём наружу по указателю — не мутируем её
		cp.Status.LastActive = at
		d.cards[agentID] = &cp
	}
	return nil
}

// LastSeen — время последнего отклика агента.
func (d *Directory) LastSeen(agentID string) (time.Time, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	t, ok := d.seen[agentID]
	return t, ok
}

// Alive — агент зарегистрирован и его heartbeat свежее порога. Подходит
// как фильтр участников тендера: coordination.AuctionBasedMechanism.SetLiveness(dir.Alive).
func (d *Directory) Alive(agentID string) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	t, ok := d.seen[agentID]
	return ok && time.Since(t) <= d.ttl
}

type wireHeartbeat struct {
	Kind    string `json:"kind"`
	AgentID string `json:"agent_id"`
	AtNs    int64  `json:"at_ns"`
}

// NewRegistryExecutor — A2A-исполнитель реестра: принимает maif.heartbeat
// агентов и отвечает maif.heartbeat_ack (известен ли агент реестру).
func NewRegistryExecutor(d *Directory) a2asrv.AgentExecutor {
	return a2asrv.AgentExecutorFunc(func(ctx context.Context, ec *a2asrv.ExecutorContext) iter.Seq2[spec.Event, error] {
		return func(yield func(spec.Event, error) bool) {
			var hb wireHeartbeat
			if err := dataOf(ec.Message, &hb); err != nil || hb.Kind != KindHeartbeat {
				yield(nil, fmt.Errorf("a2a: registry: not a heartbeat: %v", err))
				return
			}
			if err := checkMetaType(ec.Message, hb.Kind); err != nil {
				yield(nil, fmt.Errorf("a2a: registry: %w", err))
				return
			}
			err := d.Heartbeat(hb.AgentID) // время реестра, не часы агента
			m := spec.NewMessage(spec.MessageRoleAgent, spec.NewDataPart(JSONValue(map[string]any{"kind": KindHeartbeatAck, "known": err == nil})))
			m.SetMeta(MetaType, KindHeartbeatAck)
			yield(m, nil)
		}
	})
}

// SendHeartbeat — один heartbeat агента реестру по A2A.
func SendHeartbeat(ctx context.Context, registry *Client, agentID string) error {
	m := spec.NewMessage(spec.MessageRoleUser, spec.NewDataPart(JSONValue(wireHeartbeat{Kind: KindHeartbeat, AgentID: agentID, AtNs: time.Now().UnixNano()})))
	m.SetMeta(MetaType, KindHeartbeat)
	_, err := registry.Send(ctx, m)
	return err
}

// StartHeartbeat — агент шлёт heartbeat реестру каждые interval (≤ 0 —
// DefaultHeartbeatInterval) до отмены ctx; первый — сразу.
func StartHeartbeat(ctx context.Context, registry *Client, agentID string, interval time.Duration) {
	if interval <= 0 {
		interval = DefaultHeartbeatInterval
	}
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			hctx, cancel := context.WithTimeout(ctx, interval)
			_ = SendHeartbeat(hctx, registry, agentID)
			cancel()
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()
}
