package a2a

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"

	spec "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"

	"github.com/ciriycpro/maif/messaging"
	"github.com/ciriycpro/maif/orchestration"
)

// EnvelopeHandler — логика агента МАИФ над конвертами: входящий конверт →
// ответный конверт (nil — пустой ответ).
type EnvelopeHandler func(ctx context.Context, in *messaging.A2AEnvelope) (*messaging.A2AEnvelope, error)

// NewEnvelopeExecutor — исполнитель A2A для «запрос-ответ» без задачи:
// ответ уходит как A2A Message (role agent). Ошибка обработчика → Task в
// статусе failed с текстом ошибки.
func NewEnvelopeExecutor(h EnvelopeHandler) a2asrv.AgentExecutor {
	return a2asrv.AgentExecutorFunc(func(ctx context.Context, ec *a2asrv.ExecutorContext) iter.Seq2[spec.Event, error] {
		return func(yield func(spec.Event, error) bool) {
			in, err := MessageToEnvelope(ec.Message)
			if err != nil {
				yield(nil, err)
				return
			}
			out, err := h(callContext(ctx, ec), in) // v0.3.3: трасса и личность вызывающего
			if err != nil {
				if !yield(spec.NewSubmittedTask(ec, ec.Message), nil) {
					return
				}
				yield(spec.NewStatusUpdateEvent(ec, spec.TaskStateFailed,
					spec.NewMessageForTask(spec.MessageRoleAgent, ec, spec.NewTextPart(err.Error()))), nil)
				return
			}
			if out == nil {
				out = &messaging.A2AEnvelope{Header: messaging.A2AHeader{Type: "reply", Version: "1.0", ContentType: "application/json"}, Payload: []byte("{}")}
			}
			if out.Header.CorrelationID == "" {
				out.Header.CorrelationID = in.Header.MessageID
			}
			m, err := EnvelopeToMessage(out)
			if err != nil {
				yield(nil, err)
				return
			}
			m.Role = spec.MessageRoleAgent
			m.ContextID = ec.ContextID
			yield(m, nil)
		}
	})
}

// JSONValue приводит значение к JSON-типам (map[string]any, []any,
// float64, string, bool): DataPart по gRPC-биндингу передаётся как
// google.protobuf.Value, и типизированные срезы ([]string) он не принимает.
func JSONValue(v any) any {
	b, err := json.Marshal(v)
	if err != nil {
		return v
	}
	var out any
	if json.Unmarshal(b, &out) != nil {
		return v
	}
	return out
}

// Decision — ответ человека на запрос input-required (DataPart сообщения).
type Decision struct {
	ApproverID string `json:"approver"`
	Decision   string `json:"decision"` // approve | reject
	Comments   string `json:"comments,omitempty"`
}

// ApprovalRequestData — данные запроса, которые агент отдаёт в статусе
// input-required.
type ApprovalRequestData struct {
	RequestID string   `json:"request_id"`
	Title     string   `json:"title"`
	Approvers []string `json:"approvers"`
	Required  int      `json:"required_approvals"`
}

// HITLConfig — как превращать входящее сообщение в запрос HITL.
type HITLConfig struct {
	HITL      *orchestration.HumanInTheLoop
	Approvers []string
	Required  int
	// Title — заголовок запроса по сообщению (по умолчанию maif.subject или тип).
	Title func(env *messaging.A2AEnvelope) string
}

// NewHITLExecutor — стык A2A input-required ↔ orchestration.HumanInTheLoop.
// Первое сообщение создаёт задачу (submitted) и запрос утверждения HITL
// (ID запроса = ID задачи), задача переходит в input-required. Следующее
// сообщение в ту же задачу с DataPart Decision передаётся в
// HITL.SubmitResponse; итог: approved → completed, rejected → rejected,
// expired → failed. CancelTask → HITL.CancelApproval → canceled.
func NewHITLExecutor(cfg HITLConfig) a2asrv.AgentExecutor {
	return &hitlExecutor{cfg: cfg}
}

type hitlExecutor struct{ cfg HITLConfig }

func (x *hitlExecutor) Execute(ctx context.Context, ec *a2asrv.ExecutorContext) iter.Seq2[spec.Event, error] {
	return func(yield func(spec.Event, error) bool) {
		h := x.cfg.HITL
		reqID := string(ec.TaskID)
		if ec.StoredTask == nil {
			env, err := MessageToEnvelope(ec.Message)
			if err != nil {
				yield(nil, err)
				return
			}
			title := env.Header.Subject
			if x.cfg.Title != nil {
				title = x.cfg.Title(env)
			}
			if title == "" {
				title = env.Header.Type
			}
			req := orchestration.NewApprovalBuilder(reqID, title).
				WithType(orchestration.ApprovalTypeDecision).
				WithApprovers(x.cfg.Approvers...).
				RequireApprovals(x.cfg.Required).Build()
			req.Context["a2a_context_id"] = ec.ContextID
			req.Context["payload"] = json.RawMessage(env.Payload)
			if !yield(spec.NewSubmittedTask(ec, ec.Message), nil) {
				return
			}
			if err := h.RequestApproval(context.WithoutCancel(ctx), req); err != nil {
				yield(spec.NewStatusUpdateEvent(ec, spec.TaskStateFailed,
					spec.NewMessageForTask(spec.MessageRoleAgent, ec, spec.NewTextPart(err.Error()))), nil)
				return
			}
			yield(x.status(ec, reqID), nil)
			return
		}
		// продолжение задачи: решение человека
		var d Decision
		for _, p := range ec.Message.Parts {
			if p != nil && p.Data() != nil {
				b, _ := json.Marshal(p.Data())
				_ = json.Unmarshal(b, &d)
				break
			}
		}
		dec := orchestration.DecisionReject
		if d.Decision == "approve" {
			dec = orchestration.DecisionApprove
		}
		if err := h.SubmitResponse(ctx, &orchestration.ApprovalResponse{
			ApprovalID: reqID, ApproverID: d.ApproverID, Decision: dec, Comments: d.Comments,
		}); err != nil {
			// неверный утверждающий и т.п. — задача остаётся в input-required
			ev := x.status(ec, reqID)
			ev.Status.Message = spec.NewMessageForTask(spec.MessageRoleAgent, ec, spec.NewTextPart("rejected input: "+err.Error()))
			yield(ev, nil)
			return
		}
		yield(x.status(ec, reqID), nil)
	}
}

// status — событие статуса задачи по текущему статусу запроса HITL.
func (x *hitlExecutor) status(ec *a2asrv.ExecutorContext, reqID string) *spec.TaskStatusUpdateEvent {
	st, err := x.cfg.HITL.GetApprovalStatus(reqID)
	if err != nil {
		return spec.NewStatusUpdateEvent(ec, spec.TaskStateFailed,
			spec.NewMessageForTask(spec.MessageRoleAgent, ec, spec.NewTextPart(err.Error())))
	}
	state := TaskStateFromApproval(st)
	var msg *spec.Message
	if state == spec.TaskStateInputRequired {
		msg = spec.NewMessageForTask(spec.MessageRoleAgent, ec, spec.NewDataPart(JSONValue(map[string]any{
			"request_id": reqID, "approvers": x.cfg.Approvers, "required_approvals": x.cfg.Required,
			"expected": "DataPart {approver, decision: approve|reject, comments}",
		})))
	} else {
		msg = spec.NewMessageForTask(spec.MessageRoleAgent, ec, spec.NewTextPart(fmt.Sprintf("approval %s", st)))
	}
	return spec.NewStatusUpdateEvent(ec, state, msg)
}

func (x *hitlExecutor) Cancel(ctx context.Context, ec *a2asrv.ExecutorContext) iter.Seq2[spec.Event, error] {
	return func(yield func(spec.Event, error) bool) {
		if err := x.cfg.HITL.CancelApproval(ctx, string(ec.TaskID)); err != nil {
			// Повторная отмена: запрос уже отменён прежним вызовом CancelTask,
			// задача должна получить тот же итог, а не ошибку.
			if st, serr := x.cfg.HITL.GetApprovalStatus(string(ec.TaskID)); serr != nil || st != orchestration.StatusApprovalCanceled {
				yield(nil, err)
				return
			}
		}
		yield(spec.NewStatusUpdateEvent(ec, spec.TaskStateCanceled, nil), nil)
	}
}
