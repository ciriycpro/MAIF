// Package a2a — биндинг МАИФ на спецификацию Agent2Agent (A2A) v1.0.
//
// Абстракции МАИФ (messaging.A2AEnvelope, agent.AgentCard) остаются
// внутренним форматом; пакет — адаптер к спецификации поверх официального
// Go SDK github.com/a2aproject/a2a-go/v2 (v2.9.0, протокол "1.0").
// Транспорты: JSON-RPC 2.0 поверх HTTP (+ SSE для потока), gRPC (a2agrpc/v1),
// совместимость с A2A v0.3 (JSON-RPC message/send, message/stream,
// tasks/get, tasks/cancel) через a2acompat/a2av0.
package a2a

import (
	"encoding/json"
	"fmt"
	"time"

	spec "github.com/a2aproject/a2a-go/v2/a2a"

	"github.com/ciriycpro/maif/messaging"
	"github.com/ciriycpro/maif/orchestration"
)

// SpecVersion — версия спецификации A2A, на которую сделан биндинг.
const SpecVersion = string(spec.Version)

// Ключи метаданных A2A-сообщения, в которых переносятся поля конверта МАИФ,
// не имеющие прямого аналога в спецификации.
const (
	metaPrefix      = "maif."
	MetaType        = metaPrefix + "type"
	MetaSubject     = metaPrefix + "subject"
	MetaFrom        = metaPrefix + "from"
	MetaTo          = metaPrefix + "to"
	MetaReplyTo     = metaPrefix + "reply_to"
	MetaCorrelation = metaPrefix + "correlation_id"
	MetaCausation   = metaPrefix + "causation_id"
	MetaPriority    = metaPrefix + "priority"
	MetaTimestamp   = metaPrefix + "timestamp"
	MetaExpiration  = metaPrefix + "expiration"
	MetaVersion     = metaPrefix + "envelope_version"
	MetaEncoding    = metaPrefix + "content_encoding"
	MetaTrace       = metaPrefix + "trace"
	MetaSecurity    = metaPrefix + "security"
	MetaHeaderMeta  = metaPrefix + "metadata"
)

// EnvelopeToMessage переводит конверт МАИФ в A2A Message.
// Payload → DataPart (если JSON) с mediaType = ContentType;
// ConversationID → contextId; Header.Metadata["a2a.task_id"] → taskId;
// роль: ответ (IsReply) — agent, иначе user. Прочие поля — в metadata.
func EnvelopeToMessage(env *messaging.A2AEnvelope) (*spec.Message, error) {
	if env == nil {
		return nil, fmt.Errorf("a2a: nil envelope")
	}
	h := env.Header
	var part *spec.Part
	if len(env.Payload) > 0 {
		var v any
		if err := json.Unmarshal(env.Payload, &v); err != nil {
			return nil, fmt.Errorf("a2a: payload is not JSON: %w", err)
		}
		part = spec.NewDataPart(v)
	} else {
		part = spec.NewDataPart(map[string]any{})
	}
	if h.ContentType != "" {
		part.MediaType = h.ContentType
	}
	role := spec.MessageRoleUser
	if env.IsReply() {
		role = spec.MessageRoleAgent
	}
	m := spec.NewMessage(role, part)
	if h.MessageID != "" {
		m.ID = h.MessageID
	}
	m.ContextID = h.ConversationID
	if tid, ok := h.Metadata["a2a.task_id"].(string); ok {
		m.TaskID = spec.TaskID(tid)
	}
	set := func(k string, v any) { m.SetMeta(k, v) }
	set(MetaType, h.Type)
	set(MetaFrom, h.From)
	set(MetaTo, h.To)
	set(MetaVersion, h.Version)
	set(MetaPriority, h.Priority)
	set(MetaTimestamp, h.Timestamp.UTC().Format(time.RFC3339Nano))
	if h.Subject != "" {
		set(MetaSubject, h.Subject)
	}
	if h.ReplyTo != nil {
		set(MetaReplyTo, h.ReplyTo)
	}
	if h.CorrelationID != "" {
		set(MetaCorrelation, h.CorrelationID)
	}
	if h.CausationID != "" {
		set(MetaCausation, h.CausationID)
	}
	if h.Expiration != nil {
		set(MetaExpiration, h.Expiration.UTC().Format(time.RFC3339Nano))
	}
	if h.ContentEncoding != "" {
		set(MetaEncoding, h.ContentEncoding)
	}
	if len(h.Metadata) > 0 {
		set(MetaHeaderMeta, h.Metadata)
	}
	if env.Trace != nil {
		set(MetaTrace, env.Trace)
	}
	if env.Security != nil {
		set(MetaSecurity, env.Security)
	}
	// Метаданные проходят JSON (по проводу); нормализуем сразу, чтобы
	// локальный и удалённый маппинг совпадали.
	if err := normalizeMeta(m); err != nil {
		return nil, err
	}
	return m, nil
}

func normalizeMeta(m *spec.Message) error {
	b, err := json.Marshal(m.Metadata)
	if err != nil {
		return fmt.Errorf("a2a: metadata: %w", err)
	}
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		return err
	}
	m.Metadata = out
	return nil
}

// MessageToEnvelope переводит A2A Message в конверт МАИФ (обратный маппинг).
// Сообщение, пришедшее не от МАИФ (без maif.* метаданных), тоже
// принимается: тип "a2a.message", отправитель по роли.
func MessageToEnvelope(m *spec.Message) (*messaging.A2AEnvelope, error) {
	if m == nil {
		return nil, fmt.Errorf("a2a: nil message")
	}
	env := &messaging.A2AEnvelope{Header: messaging.A2AHeader{
		MessageID:      m.ID,
		ConversationID: m.ContextID,
		Type:           "a2a.message",
		Version:        "1.0",
		ContentType:    "application/json",
		Timestamp:      time.Now(),
	}}
	h := &env.Header
	get := func(k string, dst any) bool {
		v, ok := m.Metadata[k]
		if !ok {
			return false
		}
		b, err := json.Marshal(v)
		if err != nil {
			return false
		}
		return json.Unmarshal(b, dst) == nil
	}
	get(MetaType, &h.Type)
	get(MetaFrom, &h.From)
	get(MetaTo, &h.To)
	get(MetaVersion, &h.Version)
	get(MetaPriority, &h.Priority)
	get(MetaSubject, &h.Subject)
	get(MetaCorrelation, &h.CorrelationID)
	get(MetaCausation, &h.CausationID)
	get(MetaEncoding, &h.ContentEncoding)
	var ts string
	if get(MetaTimestamp, &ts) {
		if t, err := time.Parse(time.RFC3339Nano, ts); err == nil {
			h.Timestamp = t
		}
	}
	var exp string
	if get(MetaExpiration, &exp) {
		if t, err := time.Parse(time.RFC3339Nano, exp); err == nil {
			h.Expiration = &t
		}
	}
	var rt messaging.A2AAgent
	if get(MetaReplyTo, &rt) {
		h.ReplyTo = &rt
	}
	get(MetaHeaderMeta, &h.Metadata)
	var tr messaging.A2ATrace
	if get(MetaTrace, &tr) {
		env.Trace = &tr
	}
	var sec messaging.A2ASecurity
	if get(MetaSecurity, &sec) {
		env.Security = &sec
	}
	if h.From.ID == "" {
		h.From = messaging.A2AAgent{ID: string(m.Role)}
	}
	if m.TaskID != "" {
		if h.Metadata == nil {
			h.Metadata = map[string]interface{}{}
		}
		h.Metadata["a2a.task_id"] = string(m.TaskID)
	}
	// Payload: первая data-часть; иначе текст целиком как JSON-строка.
	for _, p := range m.Parts {
		if p == nil {
			continue
		}
		if d := p.Data(); d != nil {
			b, err := json.Marshal(d)
			if err != nil {
				return nil, err
			}
			env.Payload = b
			if p.MediaType != "" {
				h.ContentType = p.MediaType
			}
			break
		}
		if t := p.Text(); t != "" {
			b, _ := json.Marshal(t)
			env.Payload = b
			h.ContentType = "text/plain"
			break
		}
	}
	h.ContentLength = int64(len(env.Payload))
	return env, nil
}

// TaskStateFromApproval — статус HITL → статус задачи A2A.
func TaskStateFromApproval(s orchestration.ApprovalStatus) spec.TaskState {
	switch s {
	case orchestration.StatusApprovalPending:
		return spec.TaskStateInputRequired
	case orchestration.StatusApprovalApproved:
		return spec.TaskStateCompleted
	case orchestration.StatusApprovalRejected:
		return spec.TaskStateRejected
	case orchestration.StatusApprovalExpired:
		return spec.TaskStateFailed
	case orchestration.StatusApprovalCanceled:
		return spec.TaskStateCanceled
	}
	return spec.TaskStateUnspecified
}

// TaskStateFromExecution — статус исполнения графа → статус задачи A2A.
func TaskStateFromExecution(s orchestration.ExecutionStatus) spec.TaskState {
	switch s {
	case orchestration.StatusPending:
		return spec.TaskStateSubmitted
	case orchestration.StatusRunning:
		return spec.TaskStateWorking
	case orchestration.StatusWaiting, orchestration.StatusHumanApproval:
		return spec.TaskStateInputRequired
	case orchestration.StatusCompleted:
		return spec.TaskStateCompleted
	case orchestration.StatusFailed:
		return spec.TaskStateFailed
	case orchestration.StatusCancelled:
		return spec.TaskStateCanceled
	}
	return spec.TaskStateUnspecified
}
