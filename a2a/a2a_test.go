package a2a

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	spec "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2acompat/a2av0"
	a2apb "github.com/a2aproject/a2a-go/v2/a2apb/v1"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/ciriycpro/maif/agent"
	"github.com/ciriycpro/maif/internal/tlsutil"
	"github.com/ciriycpro/maif/messaging"
	"github.com/ciriycpro/maif/orchestration"
)

func card(id string) *agent.AgentCard {
	return &agent.AgentCard{
		ID: id, Name: "Agent " + id, Type: "planner", Version: "1.0.0", Description: "МАИФ test agent",
		Capabilities: []agent.A2ACapability{{ID: "plan", Name: "plan", Description: "planning", Category: "coordination", Tags: []string{"auction"}}},
		Endpoints:    []agent.A2AEndpoint{{Protocol: "kafka", Address: "127.0.0.1", Port: 9092}},
		Metadata:     map[string]interface{}{"site": "test"},
	}
}

func echo() a2asrv.AgentExecutor {
	return NewEnvelopeExecutor(func(ctx context.Context, in *messaging.A2AEnvelope) (*messaging.A2AEnvelope, error) {
		var p map[string]any
		_ = json.Unmarshal(in.Payload, &p)
		return in.CreateReply(messaging.A2AAgent{ID: "echo"}, map[string]any{"echo": p, "type": in.Header.Type})
	})
}

func newServer(t testing.TB, exec a2asrv.AgentExecutor, grpcOn bool, tlsOn *tlsutil.Pair) *Server {
	t.Helper()
	cfg := ServerConfig{Card: card("a1"), Executor: exec}
	if grpcOn {
		cfg.GRPCAddr = "127.0.0.1:0"
	}
	if tlsOn != nil {
		cfg.TLS = tlsOn.Server
	}
	s, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func envelope(t testing.TB) *messaging.A2AEnvelope {
	env, err := messaging.NewA2AEnvelope(messaging.A2AAgent{ID: "planner", Type: "planner"},
		messaging.A2AAgent{ID: "a1"}, "call_for_bids", map[string]any{"task": "T-1", "amount": 42.5})
	if err != nil {
		t.Fatal(err)
	}
	env.Header.ConversationID = "conv-1"
	env.Header.Subject = "pump schedule"
	exp := time.Now().Add(time.Minute).UTC().Truncate(time.Millisecond)
	env.Header.Expiration = &exp
	env.WithTrace("trace-1", "span-1", "")
	return env
}

// --- маппинг ---

func TestMapping_EnvelopeRoundTrip(t *testing.T) {
	env := envelope(t)
	m, err := EnvelopeToMessage(env)
	if err != nil {
		t.Fatal(err)
	}
	if m.ID != env.Header.MessageID || m.ContextID != "conv-1" || m.Role != spec.MessageRoleUser {
		t.Fatalf("message %+v", m)
	}
	// через провод (JSON v1.0) и обратно
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	var m2 spec.Message
	if err := json.Unmarshal(b, &m2); err != nil {
		t.Fatal(err)
	}
	back, err := MessageToEnvelope(&m2)
	if err != nil {
		t.Fatal(err)
	}
	h, h0 := back.Header, env.Header
	if h.MessageID != h0.MessageID || h.Type != h0.Type || h.From.ID != "planner" || len(h.To) != 1 || h.To[0].ID != "a1" ||
		h.Subject != h0.Subject || h.ConversationID != h0.ConversationID || h.Priority != h0.Priority ||
		!h.Expiration.Equal(*h0.Expiration) || back.Trace == nil || back.Trace.TraceID != "trace-1" {
		t.Fatalf("round trip lost fields:\n%+v\n%+v", h, h0)
	}
	if !bytes.Equal(compactJSON(t, back.Payload), compactJSON(t, env.Payload)) {
		t.Fatalf("payload %s vs %s", back.Payload, env.Payload)
	}
	if err := back.Validate(); err != nil {
		t.Fatal(err)
	}
	reply, _ := env.CreateReply(messaging.A2AAgent{ID: "a1"}, map[string]any{"ok": true})
	rm, _ := EnvelopeToMessage(reply)
	if rm.Role != spec.MessageRoleAgent {
		t.Fatal("reply must map to role agent")
	}
	// сообщение стороннего A2A-агента (без maif.* метаданных)
	foreign, err := MessageToEnvelope(spec.NewMessage(spec.MessageRoleAgent, spec.NewTextPart("hello")))
	if err != nil || foreign.Header.Type != "a2a.message" || string(foreign.Payload) != `"hello"` {
		t.Fatalf("foreign %+v %v", foreign, err)
	}
}

func compactJSON(t testing.TB, b []byte) []byte {
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	out, _ := json.Marshal(v)
	return out
}

func TestMapping_States(t *testing.T) {
	cases := map[orchestration.ApprovalStatus]spec.TaskState{
		orchestration.StatusApprovalPending: spec.TaskStateInputRequired, orchestration.StatusApprovalApproved: spec.TaskStateCompleted,
		orchestration.StatusApprovalRejected: spec.TaskStateRejected, orchestration.StatusApprovalExpired: spec.TaskStateFailed,
		orchestration.StatusApprovalCanceled: spec.TaskStateCanceled,
	}
	for in, want := range cases {
		if got := TaskStateFromApproval(in); got != want {
			t.Errorf("%s → %s, want %s", in, got, want)
		}
	}
	ex := map[orchestration.ExecutionStatus]spec.TaskState{
		orchestration.StatusPending: spec.TaskStateSubmitted, orchestration.StatusRunning: spec.TaskStateWorking,
		orchestration.StatusHumanApproval: spec.TaskStateInputRequired, orchestration.StatusCompleted: spec.TaskStateCompleted,
		orchestration.StatusFailed: spec.TaskStateFailed, orchestration.StatusCancelled: spec.TaskStateCanceled,
	}
	for in, want := range ex {
		if got := TaskStateFromExecution(in); got != want {
			t.Errorf("%s → %s, want %s", in, got, want)
		}
	}
}

// --- карточка и обнаружение ---

func TestCard_WellKnownAndDiscovery(t *testing.T) {
	s := newServer(t, echo(), true, nil)
	resp, err := http.Get(s.BaseURL + WellKnownPath)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	// конформанс v1.0: строгий protojson-разбор в тип, сгенерированный из a2a.proto спецификации
	var pb a2apb.AgentCard
	if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(raw, &pb); err != nil {
		t.Fatalf("agent card is not a valid A2A v1.0 AgentCard: %v\n%s", err, raw)
	}
	if len(pb.GetSupportedInterfaces()) != 3 || pb.GetName() != "Agent a1" || len(pb.GetSkills()) != 1 {
		t.Fatalf("card %v", &pb)
	}
	d := NewDirectory(nil)
	w, _ := d.Watch()
	c, err := d.Discover(context.Background(), s.BaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if c.ID != "a1" || c.Type != "planner" || c.Metadata["site"] != "test" || !c.HasCapability("plan") {
		t.Fatalf("discovered %+v", c)
	}
	kafka := false
	for _, e := range c.Endpoints {
		if e.Protocol == "kafka" && e.Port == 9092 {
			kafka = true
		}
	}
	if !kafka {
		t.Fatalf("non-A2A endpoint lost: %+v", c.Endpoints)
	}
	if ev := <-w; ev.Type != "added" {
		t.Fatal(ev)
	}
	found, _ := d.Find(map[string]interface{}{"type": "planner", "capabilities": []string{"plan"}})
	if len(found) != 1 {
		t.Fatal(found)
	}
}

// --- клиент↔сервер ---

func TestClientServer_JSONRPC_GRPC_REST(t *testing.T) {
	s := newServer(t, echo(), true, nil)
	for _, proto := range []spec.TransportProtocol{spec.TransportProtocolJSONRPC, spec.TransportProtocolGRPC, spec.TransportProtocolHTTPJSON} {
		t.Run(string(proto), func(t *testing.T) {
			c, err := Dial(context.Background(), s.BaseURL, ClientOptions{Prefer: proto})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			env := envelope(t)
			out, task, err := c.SendEnvelope(context.Background(), env)
			if err != nil || task != nil || out == nil {
				t.Fatalf("out=%v task=%v err=%v", out, task, err)
			}
			if out.Header.CorrelationID != env.Header.MessageID || out.Header.Type != "reply" || out.Header.From.ID != "echo" {
				t.Fatalf("reply header %+v", out.Header)
			}
			var p map[string]any
			_ = json.Unmarshal(out.Payload, &p)
			if p["type"] != "call_for_bids" {
				t.Fatalf("payload %s", out.Payload)
			}
		})
	}
}

func TestClientServer_TLS(t *testing.T) {
	pair, err := tlsutil.SelfSigned()
	if err != nil {
		t.Fatal(err)
	}
	s := newServer(t, echo(), true, pair)
	if !strings.HasPrefix(s.BaseURL, "https://") {
		t.Fatal(s.BaseURL)
	}
	for _, proto := range []spec.TransportProtocol{spec.TransportProtocolJSONRPC, spec.TransportProtocolGRPC} {
		c, err := Dial(context.Background(), s.BaseURL, ClientOptions{Prefer: proto, TLS: pair.Client})
		if err != nil {
			t.Fatal(proto, err)
		}
		if out, _, err := c.SendEnvelope(context.Background(), envelope(t)); err != nil || out == nil {
			t.Fatal(proto, err)
		}
		c.Close()
	}
	// клиент без доверия к сертификату — отказ
	if _, err := Dial(context.Background(), s.BaseURL, ClientOptions{}); err == nil {
		t.Fatal("untrusted TLS accepted")
	}
}

// --- поток (SSE / gRPC stream) ---

func streamer(n int) a2asrv.AgentExecutor {
	return a2asrv.AgentExecutorFunc(func(ctx context.Context, ec *a2asrv.ExecutorContext) iter.Seq2[spec.Event, error] {
		return func(yield func(spec.Event, error) bool) {
			if !yield(spec.NewSubmittedTask(ec, ec.Message), nil) {
				return
			}
			if !yield(spec.NewStatusUpdateEvent(ec, spec.TaskStateWorking, nil), nil) {
				return
			}
			for i := 0; i < n; i++ {
				if !yield(spec.NewArtifactEvent(ec, spec.NewDataPart(map[string]any{"chunk": i})), nil) {
					return
				}
			}
			yield(spec.NewStatusUpdateEvent(ec, spec.TaskStateCompleted, nil), nil)
		}
	})
}

func TestStreaming_SSE_and_GRPC(t *testing.T) {
	s := newServer(t, streamer(3), true, nil)
	for _, proto := range []spec.TransportProtocol{spec.TransportProtocolJSONRPC, spec.TransportProtocolGRPC} {
		c, err := Dial(context.Background(), s.BaseURL, ClientOptions{Prefer: proto})
		if err != nil {
			t.Fatal(err)
		}
		var kinds []string
		var last spec.TaskState
		var taskID spec.TaskID
		for ev, err := range c.Stream(context.Background(), spec.NewMessage(spec.MessageRoleUser, spec.NewTextPart("go"))) {
			if err != nil {
				t.Fatal(proto, err)
			}
			switch e := ev.(type) {
			case *spec.Task:
				kinds, taskID = append(kinds, "task"), e.ID
			case *spec.TaskStatusUpdateEvent:
				kinds, last = append(kinds, "status:"+string(e.Status.State)), e.Status.State
			case *spec.TaskArtifactUpdateEvent:
				kinds = append(kinds, "artifact")
			}
		}
		if len(kinds) != 6 || last != spec.TaskStateCompleted {
			t.Fatalf("%s events %v", proto, kinds)
		}
		task, err := c.GetTask(context.Background(), taskID)
		if err != nil || task.Status.State != spec.TaskStateCompleted || len(task.Artifacts) != 3 {
			t.Fatalf("%s GetTask %+v %v", proto, task, err)
		}
		c.Close()
	}
}

// --- input-required ↔ HITL, отмена ---

func hitlServer(t *testing.T) (*Server, *orchestration.HumanInTheLoop) {
	h := orchestration.NewHumanInTheLoop("hitl", orchestration.HITLConfig{DefaultTimeout: time.Minute})
	_ = h.RegisterApprover(&orchestration.Approver{ID: "operator", MaxConcurrent: 10})
	_ = h.RegisterApprover(&orchestration.Approver{ID: "boss", MaxConcurrent: 10})
	return newServer(t, NewHITLExecutor(HITLConfig{HITL: h, Approvers: []string{"operator"}, Required: 1}), true, nil), h
}

func decision(task *spec.Task, approver, d string) *spec.Message {
	m := spec.NewMessageForTask(spec.MessageRoleUser, task, spec.NewDataPart(map[string]any{"approver": approver, "decision": d}))
	return m
}

func sendTask(t *testing.T, c *Client, m *spec.Message) *spec.Task {
	t.Helper()
	res, err := c.Send(context.Background(), m)
	if err != nil {
		t.Fatal(err)
	}
	task, ok := res.(*spec.Task)
	if !ok {
		t.Fatalf("want task, got %T", res)
	}
	return task
}

func TestHITL_InputRequired(t *testing.T) {
	s, h := hitlServer(t)
	for _, proto := range []spec.TransportProtocol{spec.TransportProtocolJSONRPC, spec.TransportProtocolGRPC} {
		for _, tc := range []struct{ decision, approval string; state spec.TaskState }{
			{"approve", "approved", spec.TaskStateCompleted}, {"reject", "rejected", spec.TaskStateRejected},
		} {
			c, err := Dial(context.Background(), s.BaseURL, ClientOptions{Prefer: proto})
			if err != nil {
				t.Fatal(err)
			}
			env := envelope(t)
			m, _ := EnvelopeToMessage(env)
			task := sendTask(t, c, m)
			if task.Status.State != spec.TaskStateInputRequired {
				t.Fatalf("%s: state %s", proto, task.Status.State)
			}
			if st, _ := h.GetApprovalStatus(string(task.ID)); st != orchestration.StatusApprovalPending {
				t.Fatalf("HITL status %s", st)
			}
			// посторонний утверждающий — задача остаётся input-required
			if tk := sendTask(t, c, decision(task, "boss", tc.decision)); tk.Status.State != spec.TaskStateInputRequired {
				t.Fatalf("unassigned approver changed state to %s", tk.Status.State)
			}
			final := sendTask(t, c, decision(task, "operator", tc.decision))
			if final.Status.State != tc.state {
				t.Fatalf("%s %s: final %s", proto, tc.decision, final.Status.State)
			}
			if st, _ := h.GetApprovalStatus(string(task.ID)); string(st) != tc.approval {
				t.Fatalf("HITL status %s", st)
			}
			got, err := c.GetTask(context.Background(), task.ID)
			if err != nil || got.Status.State != tc.state {
				t.Fatalf("GetTask %v %v", got, err)
			}
			c.Close()
		}
	}
}

func TestHITL_CancelTask(t *testing.T) {
	s, h := hitlServer(t)
	c, err := Dial(context.Background(), s.BaseURL, ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	m, _ := EnvelopeToMessage(envelope(t))
	task := sendTask(t, c, m)
	got, err := c.CancelTask(context.Background(), task.ID)
	// Отмена сразу после ответа input-required может попасть в момент, когда
	// сервер ещё снимает с учёта завершившееся исполнение; тогда она повторяется.
	for i := 0; err != nil && i < 20; i++ {
		time.Sleep(5 * time.Millisecond)
		got, err = c.CancelTask(context.Background(), task.ID)
	}
	if err != nil || got.Status.State != spec.TaskStateCanceled {
		t.Fatalf("cancel %v %v", got, err)
	}
	if st, _ := h.GetApprovalStatus(string(task.ID)); st != orchestration.StatusApprovalCanceled {
		t.Fatalf("HITL status %s", st)
	}
	// повторная отмена терминальной задачи
	again, err := c.CancelTask(context.Background(), task.ID)
	t.Logf("repeated CancelTask: state=%v err=%v", func() any { if again != nil { return again.Status.State }; return nil }(), err)
	if err == nil && again.Status.State != spec.TaskStateCanceled {
		t.Fatalf("repeated cancel changed state to %s", again.Status.State)
	}
	if _, err := c.GetTask(context.Background(), "no-such-task"); err == nil {
		t.Fatal("GetTask of unknown task succeeded")
	}
}

// Отмена задачи, запрос согласования которой уже отменён: итог тот же — canceled.
func TestHITL_CancelAlreadyCanceled(t *testing.T) {
	s, h := hitlServer(t)
	c, err := Dial(context.Background(), s.BaseURL, ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	m, _ := EnvelopeToMessage(envelope(t))
	task := sendTask(t, c, m)
	if err := h.CancelApproval(context.Background(), string(task.ID)); err != nil {
		t.Fatal(err)
	}
	got, err := c.CancelTask(context.Background(), task.ID)
	for i := 0; err != nil && i < 20; i++ {
		time.Sleep(5 * time.Millisecond)
		got, err = c.CancelTask(context.Background(), task.ID)
	}
	if err != nil || got.Status.State != spec.TaskStateCanceled {
		t.Fatalf("cancel %v %v", got, err)
	}
}

// --- конформанс по схемам ---

// rpc — сырой JSON-RPC вызов; возвращает тело ответа.
func rpc(t *testing.T, url, method string, params any) []byte {
	t.Helper()
	req := map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
	b, _ := json.Marshal(req)
	hr, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	hr.Header.Set("Content-Type", "application/json")
	if strings.HasSuffix(url, PathJSONRPC) {
		// v1.0: клиент обязан указать версию (без заголовка сервер считает запрос v0.3)
		hr.Header.Set(spec.SvcParamVersion, string(spec.Version))
	}
	resp, err := http.DefaultClient.Do(hr)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return out
}

func result(t *testing.T, body []byte) json.RawMessage {
	t.Helper()
	var r struct {
		JSONRPC string          `json:"jsonrpc"`
		Result  json.RawMessage `json:"result"`
		Error   json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(body, &r); err != nil || r.JSONRPC != "2.0" {
		t.Fatalf("not a JSON-RPC 2.0 response: %s", body)
	}
	if r.Error != nil {
		t.Fatalf("rpc error: %s", r.Error)
	}
	return r.Result
}

func strictPB(t *testing.T, raw []byte, m proto.Message) {
	t.Helper()
	if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(raw, m); err != nil {
		t.Fatalf("not valid against A2A v1.0 proto (%T): %v\n%s", m, err, raw)
	}
}

// v1.0: запросы и ответы JSON-RPC строго разбираются в типы a2apb,
// сгенерированные из specification/a2a.proto (v1.0.0).
func TestConformance_V1_JSONRPC(t *testing.T) {
	s, _ := hitlServer(t)
	url := s.BaseURL + PathJSONRPC
	m, _ := EnvelopeToMessage(envelope(t))
	params := &spec.SendMessageRequest{Message: m}
	pb, _ := json.Marshal(params)
	strictPB(t, pb, &a2apb.SendMessageRequest{}) // запрос клиента МАИФ соответствует схеме

	res := result(t, rpc(t, url, "SendMessage", json.RawMessage(pb)))
	var smr a2apb.SendMessageResponse
	strictPB(t, res, &smr)
	task := smr.GetTask()
	if task == nil || task.GetStatus().GetState() != a2apb.TaskState_TASK_STATE_INPUT_REQUIRED {
		t.Fatalf("SendMessage result %v", &smr)
	}
	get := result(t, rpc(t, url, "GetTask", map[string]any{"id": task.GetId()}))
	strictPB(t, get, &a2apb.Task{})
	cancel := result(t, rpc(t, url, "CancelTask", map[string]any{"id": task.GetId()}))
	var ct a2apb.Task
	strictPB(t, cancel, &ct)
	if ct.GetStatus().GetState() != a2apb.TaskState_TASK_STATE_CANCELED {
		t.Fatalf("cancel %v", &ct)
	}
	// ошибка: неизвестный метод → JSON-RPC error -32601
	var e struct {
		Error struct{ Code int } `json:"error"`
	}
	_ = json.Unmarshal(rpc(t, url, "NoSuchMethod", map[string]any{}), &e)
	if e.Error.Code != -32601 {
		t.Fatalf("unknown method code %d", e.Error.Code)
	}
}

func loadSchema(t *testing.T) *jsonschema.Compiler {
	t.Helper()
	f, err := os.Open("testdata/a2a-v0.3.0.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	doc, err := jsonschema.UnmarshalJSON(f)
	if err != nil {
		t.Fatal(err)
	}
	c := jsonschema.NewCompiler()
	if err := c.AddResource("a2a.json", doc); err != nil {
		t.Fatal(err)
	}
	return c
}

func validate(t *testing.T, c *jsonschema.Compiler, def string, raw []byte) {
	t.Helper()
	sch, err := c.Compile("a2a.json#/definitions/" + def)
	if err != nil {
		t.Fatal(err)
	}
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if err := sch.Validate(inst); err != nil {
		t.Fatalf("%s: schema violation: %v\n%s", def, err, raw)
	}
}

// v0.3: сырой JSON запросов и ответов (message/send, tasks/get,
// tasks/cancel, message/stream SSE, AgentCard) проверяется по официальной
// JSON-схеме specification/json/a2a.json тега v0.3.0.
func TestConformance_V03_JSONSchema(t *testing.T) {
	sc := loadSchema(t)
	s, _ := hitlServer(t)
	url := s.BaseURL + PathJSONRPCv0
	m, _ := EnvelopeToMessage(envelope(t))
	legacy := a2av0.FromV1SendMessageRequest(&spec.SendMessageRequest{Message: m})
	req := map[string]any{"jsonrpc": "2.0", "id": 1, "method": "message/send", "params": legacy}
	rb, _ := json.Marshal(req)
	validate(t, sc, "SendMessageRequest", rb)

	body := rpc(t, url, "message/send", legacy)
	validate(t, sc, "SendMessageSuccessResponse", body)
	var sm struct {
		Result struct {
			ID     string `json:"id"`
			Status struct{ State string } `json:"status"`
		} `json:"result"`
	}
	_ = json.Unmarshal(body, &sm)
	if sm.Result.Status.State != "input-required" {
		t.Fatalf("state %q: %s", sm.Result.Status.State, body)
	}
	gq := map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tasks/get", "params": map[string]any{"id": sm.Result.ID}}
	gb, _ := json.Marshal(gq)
	validate(t, sc, "GetTaskRequest", gb)
	validate(t, sc, "GetTaskSuccessResponse", rpc(t, url, "tasks/get", map[string]any{"id": sm.Result.ID}))
	cq := map[string]any{"jsonrpc": "2.0", "id": 3, "method": "tasks/cancel", "params": map[string]any{"id": sm.Result.ID}}
	cb, _ := json.Marshal(cq)
	validate(t, sc, "CancelTaskRequest", cb)
	validate(t, sc, "CancelTaskSuccessResponse", rpc(t, url, "tasks/cancel", map[string]any{"id": sm.Result.ID}))
	validate(t, sc, "JSONRPCErrorResponse", rpc(t, url, "tasks/get", map[string]any{"id": "missing"}))

	// AgentCard в формате v0.3
	legacyCard, _ := json.Marshal(a2av0.FromV1AgentCard(s.Card()))
	validate(t, sc, "AgentCard", legacyCard)

	// message/stream → SSE, каждое событие — SendStreamingMessageSuccessResponse
	ss := newServer(t, streamer(2), false, nil)
	sreq, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 7, "method": "message/stream",
		"params": a2av0.FromV1SendMessageRequest(&spec.SendMessageRequest{Message: spec.NewMessage(spec.MessageRoleUser, spec.NewTextPart("go"))})})
	validate(t, sc, "SendStreamingMessageRequest", sreq)
	hr, _ := http.NewRequest(http.MethodPost, ss.BaseURL+PathJSONRPCv0, bytes.NewReader(sreq))
	hr.Header.Set("Content-Type", "application/json")
	hr.Header.Set("Accept", "text/event-stream")
	resp, err := http.DefaultClient.Do(hr)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("content-type %q", ct)
	}
	n := 0
	sc2 := bufio.NewScanner(resp.Body)
	sc2.Buffer(make([]byte, 1<<20), 1<<20)
	for sc2.Scan() {
		line := sc2.Text()
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		validate(t, sc, "SendStreamingMessageSuccessResponse", []byte(strings.TrimSpace(strings.TrimPrefix(line, "data:"))))
		n++
	}
	if n != 5 {
		t.Fatalf("SSE events %d, want 5 (task, working, 2 artifacts, completed)", n)
	}
}

// Параллельные клиенты (-race).
func TestClientServer_Concurrent(t *testing.T) {
	s := newServer(t, echo(), true, nil)
	c, err := Dial(context.Background(), s.BaseURL, ClientOptions{Prefer: spec.TransportProtocolGRPC})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var wg sync.WaitGroup
	errs := make(chan error, 100)
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			env := envelope(t)
			out, _, err := c.SendEnvelope(context.Background(), env)
			if err != nil || out.Header.CorrelationID != env.Header.MessageID {
				errs <- fmt.Errorf("%d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
}
