package orchestration

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// HumanInTheLoop provides mechanisms for human approval and intervention
// in automated workflows. It enables critical decision points where human
// judgment is required before proceeding.
type HumanInTheLoop struct {
	mu sync.RWMutex

	// ID identifies this HITL instance
	ID string

	// Approvers authorized approvers
	Approvers map[string]*Approver

	// PendingApprovals approvals waiting for response
	PendingApprovals map[string]*ApprovalRequest

	// ApprovalHistory completed approvals
	ApprovalHistory []ApprovalRecord

	// Notifier sends approval requests
	Notifier ApprovalNotifier

	// Config HITL configuration
	Config HITLConfig

	// Metrics HITL metrics
	Metrics *HITLMetrics

	// waiters — уведомление ожидающих о завершении запроса (МАИФ: вместо
	// опроса раз в секунду без блокировки истории).
	waiters map[string]chan struct{}
}

// Approver represents a person who can approve requests.
type Approver struct {
	// ID approver identifier
	ID string

	// Name approver name
	Name string

	// Email contact email
	Email string

	// Role approver role
	Role string

	// Capabilities approval capabilities
	Capabilities []string

	// MaxConcurrent maximum concurrent approvals
	MaxConcurrent int

	// CurrentLoad current number of pending approvals
	CurrentLoad int

	// ResponseTime average response time
	ResponseTime time.Duration

	// Metadata approver metadata
	Metadata map[string]interface{}
}

// ApprovalRequest represents a request for human approval.
type ApprovalRequest struct {
	// ID request identifier
	ID string

	// Title request title
	Title string

	// Description request description
	Description string

	// Type request type
	Type ApprovalType

	// Context contextual information
	Context map[string]interface{}

	// Options available approval options
	Options []ApprovalOption

	// RequiredApprovers number of approvals needed
	RequiredApprovers int

	// AssignedApprovers assigned approvers
	AssignedApprovers []string

	// CreatedAt request creation time
	CreatedAt time.Time

	// Deadline approval deadline
	Deadline time.Time

	// Priority request priority (0 = highest)
	Priority int

	// Status current status
	Status ApprovalStatus

	// Responses received responses
	Responses []ApprovalResponse

	// Metadata request metadata
	Metadata map[string]interface{}
}

// ApprovalType categorizes approval requests.
type ApprovalType string

const (
	// ApprovalTypeDecision simple yes/no decision
	ApprovalTypeDecision ApprovalType = "decision"

	// ApprovalTypeSelection choose from multiple options
	ApprovalTypeSelection ApprovalType = "selection"

	// ApprovalTypeReview review and provide feedback
	ApprovalTypeReview ApprovalType = "review"

	// ApprovalTypeVerification verify information
	ApprovalTypeVerification ApprovalType = "verification"

	// ApprovalTypeAuthorization authorize an action
	ApprovalTypeAuthorization ApprovalType = "authorization"
)

// ApprovalOption represents a choice in an approval request.
type ApprovalOption struct {
	// ID option identifier
	ID string

	// Label display label
	Label string

	// Description option description
	Description string

	// Value option value
	Value interface{}

	// Consequences what happens if selected
	Consequences string

	// Recommended indicates if this is the recommended option
	Recommended bool
}

// ApprovalStatus describes the approval request status.
type ApprovalStatus string

const (
	StatusApprovalPending  ApprovalStatus = "pending"
	StatusApprovalApproved ApprovalStatus = "approved"
	StatusApprovalRejected ApprovalStatus = "rejected"
	StatusApprovalExpired  ApprovalStatus = "expired"
	StatusApprovalCanceled ApprovalStatus = "canceled"
)

// ApprovalResponse represents an approver's response.
type ApprovalResponse struct {
	// ApprovalID associated approval request
	ApprovalID string

	// ApproverID who responded
	ApproverID string

	// Decision the decision made
	Decision ApprovalDecision

	// SelectedOption selected option (if applicable)
	SelectedOption string

	// Comments approver comments
	Comments string

	// Timestamp response time
	Timestamp time.Time

	// Metadata response metadata
	Metadata map[string]interface{}
}

// ApprovalDecision represents the approval decision.
type ApprovalDecision string

const (
	DecisionApprove    ApprovalDecision = "approve"
	DecisionReject     ApprovalDecision = "reject"
	DecisionRequestInfo ApprovalDecision = "request_info"
	DecisionDelegate   ApprovalDecision = "delegate"
)

// ApprovalRecord records a completed approval.
type ApprovalRecord struct {
	Request     *ApprovalRequest
	Responses   []ApprovalResponse
	FinalStatus ApprovalStatus
	CompletedAt time.Time
	Duration    time.Duration
}

// HITLConfig holds HITL configuration.
type HITLConfig struct {
	// DefaultTimeout default approval timeout
	DefaultTimeout time.Duration

	// EscalationEnabled enables escalation on timeout
	EscalationEnabled bool

	// EscalationDelay time before escalation
	EscalationDelay time.Duration

	// AutoRejectOnTimeout rejects on timeout if true
	AutoRejectOnTimeout bool

	// RequireConsensus all approvers must agree
	RequireConsensus bool

	// MinimumApprovers minimum number of approvals
	MinimumApprovers int
}

// NewHumanInTheLoop creates a new HITL instance.
func NewHumanInTheLoop(id string, config HITLConfig) *HumanInTheLoop {
	return &HumanInTheLoop{
		ID:               id,
		Approvers:        make(map[string]*Approver),
		PendingApprovals: make(map[string]*ApprovalRequest),
		ApprovalHistory:  make([]ApprovalRecord, 0),
		Config:           config,
		Metrics:          &HITLMetrics{},
		waiters:          make(map[string]chan struct{}),
	}
}

// RegisterApprover registers a new approver.
func (hitl *HumanInTheLoop) RegisterApprover(approver *Approver) error {
	hitl.mu.Lock()
	defer hitl.mu.Unlock()

	if approver.ID == "" {
		return fmt.Errorf("approver ID cannot be empty")
	}

	hitl.Approvers[approver.ID] = approver
	return nil
}

// RequestApproval submits a new approval request.
func (hitl *HumanInTheLoop) RequestApproval(ctx context.Context, request *ApprovalRequest) error {
	hitl.mu.Lock()
	defer hitl.mu.Unlock()

	// Validate request
	if request.ID == "" {
		return fmt.Errorf("request ID cannot be empty")
	}

	// Set defaults
	if request.CreatedAt.IsZero() {
		request.CreatedAt = time.Now()
	}
	// МАИФ: при DefaultTimeout == 0 срок не задаётся.
	if request.Deadline.IsZero() && hitl.Config.DefaultTimeout > 0 {
		request.Deadline = time.Now().Add(hitl.Config.DefaultTimeout)
	}
	if request.Status == "" {
		request.Status = StatusApprovalPending
	}
	// МАИФ: при RequiredApprovers == 0 берётся HITLConfig.MinimumApprovers
	// (не меньше одного).
	if request.RequiredApprovers <= 0 {
		request.RequiredApprovers = hitl.Config.MinimumApprovers
		if request.RequiredApprovers <= 0 {
			request.RequiredApprovers = 1
		}
	}
	if _, dup := hitl.PendingApprovals[request.ID]; dup {
		return fmt.Errorf("approval request %s already pending", request.ID)
	}

	// Assign approvers if not specified
	if len(request.AssignedApprovers) == 0 {
		approvers, err := hitl.selectApprovers(request)
		if err != nil {
			return err
		}
		request.AssignedApprovers = approvers
	}

	// Store request
	hitl.PendingApprovals[request.ID] = request

	// Send notifications (ошибка уведомления не прерывает запрос)
	hitl.notifyLocked(ctx, request, request.AssignedApprovers)

	// Start timeout monitor (МАИФ: по Deadline запроса, а не DefaultTimeout)
	if !request.Deadline.IsZero() {
		go hitl.monitorTimeout(ctx, request.ID, time.Until(request.Deadline))
	}

	// Update metrics
	hitl.Metrics.mu.Lock()
	hitl.Metrics.RequestsCreated++
	hitl.Metrics.mu.Unlock()

	return nil
}

// SubmitResponse submits an approval response.
func (hitl *HumanInTheLoop) SubmitResponse(ctx context.Context, response *ApprovalResponse) error {
	hitl.mu.Lock()
	defer hitl.mu.Unlock()

	// Find request
	request, exists := hitl.PendingApprovals[response.ApprovalID]
	if !exists {
		return fmt.Errorf("approval request %s not found", response.ApprovalID)
	}

	// Verify approver
	isAssigned := false
	for _, approverID := range request.AssignedApprovers {
		if approverID == response.ApproverID {
			isAssigned = true
			break
		}
	}
	if !isAssigned {
		return fmt.Errorf("approver %s not assigned to request %s", 
			response.ApproverID, response.ApprovalID)
	}

	// Check if already responded
	for _, existing := range request.Responses {
		if existing.ApproverID == response.ApproverID {
			return fmt.Errorf("approver %s already responded", response.ApproverID)
		}
	}

	// Add response
	if response.Timestamp.IsZero() {
		response.Timestamp = time.Now()
	}
	request.Responses = append(request.Responses, *response)

	// Check if decision is final
	if hitl.isFinalDecision(request) {
		hitl.finalizeRequest(request)
	}

	return nil
}

// WaitForApproval waits for approval decision.
// МАИФ: ожидание по каналу завершения, без опроса.
func (hitl *HumanInTheLoop) WaitForApproval(ctx context.Context, requestID string) (*ApprovalRequest, error) {
	hitl.mu.Lock()
	if _, pending := hitl.PendingApprovals[requestID]; !pending {
		rec := hitl.findHistoryLocked(requestID)
		hitl.mu.Unlock()
		if rec == nil {
			return nil, fmt.Errorf("approval request %s not found", requestID)
		}
		return rec.Request, nil
	}
	ch, ok := hitl.waiters[requestID]
	if !ok {
		ch = make(chan struct{})
		hitl.waiters[requestID] = ch
	}
	hitl.mu.Unlock()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-ch:
	}

	hitl.mu.RLock()
	defer hitl.mu.RUnlock()
	if rec := hitl.findHistoryLocked(requestID); rec != nil {
		return rec.Request, nil
	}
	return nil, fmt.Errorf("approval request %s not found", requestID)
}

// findHistoryLocked ищет запись в истории (вызывающий держит mu).
func (hitl *HumanInTheLoop) findHistoryLocked(requestID string) *ApprovalRecord {
	for i := len(hitl.ApprovalHistory) - 1; i >= 0; i-- {
		if hitl.ApprovalHistory[i].Request.ID == requestID {
			return &hitl.ApprovalHistory[i]
		}
	}
	return nil
}

// notifyLocked рассылает уведомления указанным утверждающим.
func (hitl *HumanInTheLoop) notifyLocked(ctx context.Context, request *ApprovalRequest, approverIDs []string) {
	if hitl.Notifier == nil {
		return
	}
	for _, approverID := range approverIDs {
		if approver, exists := hitl.Approvers[approverID]; exists {
			_ = hitl.Notifier.Notify(ctx, approver, request)
		}
	}
}

// GetApprovalStatus returns the current status of an approval.
func (hitl *HumanInTheLoop) GetApprovalStatus(requestID string) (ApprovalStatus, error) {
	hitl.mu.RLock()
	defer hitl.mu.RUnlock()

	if request, exists := hitl.PendingApprovals[requestID]; exists {
		return request.Status, nil
	}

	// Check history
	for i := len(hitl.ApprovalHistory) - 1; i >= 0; i-- {
		if hitl.ApprovalHistory[i].Request.ID == requestID {
			return hitl.ApprovalHistory[i].FinalStatus, nil
		}
	}

	return "", fmt.Errorf("approval request %s not found", requestID)
}

// CancelApproval cancels a pending approval request.
func (hitl *HumanInTheLoop) CancelApproval(ctx context.Context, requestID string) error {
	hitl.mu.Lock()
	defer hitl.mu.Unlock()

	request, exists := hitl.PendingApprovals[requestID]
	if !exists {
		return fmt.Errorf("approval request %s not found", requestID)
	}

	request.Status = StatusApprovalCanceled
	hitl.finalizeRequest(request)

	return nil
}

// Helper methods

func (hitl *HumanInTheLoop) selectApprovers(request *ApprovalRequest) ([]string, error) {
	// Simple selection: find approvers with lowest load
	var selectedIDs []string
	for id, approver := range hitl.Approvers {
		if approver.CurrentLoad < approver.MaxConcurrent {
			selectedIDs = append(selectedIDs, id)
			if len(selectedIDs) >= request.RequiredApprovers {
				break
			}
		}
	}

	if len(selectedIDs) < request.RequiredApprovers {
		return nil, fmt.Errorf("insufficient available approvers")
	}

	return selectedIDs, nil
}

func (hitl *HumanInTheLoop) isFinalDecision(request *ApprovalRequest) bool {
	// Check if enough approvals received
	approvals := 0
	rejections := 0

	for _, response := range request.Responses {
		switch response.Decision {
		case DecisionApprove:
			approvals++
		case DecisionReject:
			rejections++
		}
	}

	// If consensus required, all must approve: any rejection is final,
	// otherwise wait for all assigned approvers.
	if hitl.Config.RequireConsensus {
		return rejections > 0 || len(request.Responses) == len(request.AssignedApprovers)
	}

	// Otherwise, check if minimum approvals met
	return approvals >= request.RequiredApprovers || rejections > 0
}

// finalizeRequest переносит запрос в историю.
// МАИФ: заранее выставленный терминальный статус (Expired по таймауту,
// Canceled по CancelApproval) сохраняется; метрики — по фактическому статусу.
func (hitl *HumanInTheLoop) finalizeRequest(request *ApprovalRequest) {
	if request.Status == StatusApprovalPending || request.Status == "" {
		approvals := 0
		for _, response := range request.Responses {
			if response.Decision == DecisionApprove {
				approvals++
			}
		}
		approved := approvals >= request.RequiredApprovers
		if hitl.Config.RequireConsensus {
			approved = approvals == len(request.AssignedApprovers) && approvals > 0
		}
		if approved {
			request.Status = StatusApprovalApproved
		} else {
			request.Status = StatusApprovalRejected
		}
	}

	// Move to history
	record := ApprovalRecord{
		Request:     request,
		Responses:   request.Responses,
		FinalStatus: request.Status,
		CompletedAt: time.Now(),
		Duration:    time.Since(request.CreatedAt),
	}

	hitl.ApprovalHistory = append(hitl.ApprovalHistory, record)
	delete(hitl.PendingApprovals, request.ID)
	if ch, ok := hitl.waiters[request.ID]; ok {
		close(ch)
		delete(hitl.waiters, request.ID)
	}

	// Update metrics
	hitl.Metrics.mu.Lock()
	switch request.Status {
	case StatusApprovalApproved:
		hitl.Metrics.RequestsApproved++
	case StatusApprovalRejected:
		hitl.Metrics.RequestsRejected++
	case StatusApprovalExpired:
		hitl.Metrics.RequestsExpired++
	case StatusApprovalCanceled:
		hitl.Metrics.RequestsCanceled++
	}
	hitl.Metrics.mu.Unlock()
}

func (hitl *HumanInTheLoop) monitorTimeout(ctx context.Context, requestID string, after time.Duration) {
	if after < 0 {
		after = 0
	}
	timer := time.NewTimer(after)
	defer timer.Stop()

	select {
	case <-timer.C:
		hitl.handleTimeout(ctx, requestID)
	case <-ctx.Done():
		return
	}
}

// handleTimeout обрабатывает истечение срока.
// МАИФ: порядок обработки:
//   - EscalationEnabled и эскалации ещё не было: запрос рассылается всем
//     доступным незадействованным утверждающим, срок продлевается на
//     EscalationDelay (или DefaultTimeout), Metadata["escalated"]=true;
//   - иначе при AutoRejectOnTimeout: статус Expired;
//   - иначе запрос остаётся в ожидании (по конфигурации).
func (hitl *HumanInTheLoop) handleTimeout(ctx context.Context, requestID string) {
	hitl.mu.Lock()
	defer hitl.mu.Unlock()

	request, exists := hitl.PendingApprovals[requestID]
	if !exists || request.Status != StatusApprovalPending {
		return
	}

	escalated, _ := request.Metadata["escalated"].(bool)
	if hitl.Config.EscalationEnabled && !escalated {
		var extra []string
		assigned := make(map[string]bool, len(request.AssignedApprovers))
		for _, id := range request.AssignedApprovers {
			assigned[id] = true
		}
		for id, approver := range hitl.Approvers {
			if !assigned[id] && approver.CurrentLoad < approver.MaxConcurrent {
				extra = append(extra, id)
			}
		}
		request.AssignedApprovers = append(request.AssignedApprovers, extra...)
		if request.Metadata == nil {
			request.Metadata = make(map[string]interface{})
		}
		request.Metadata["escalated"] = true
		request.Metadata["escalated_to"] = extra
		delay := hitl.Config.EscalationDelay
		if delay <= 0 {
			delay = hitl.Config.DefaultTimeout
		}
		request.Deadline = time.Now().Add(delay)
		hitl.notifyLocked(ctx, request, extra)
		hitl.Metrics.mu.Lock()
		hitl.Metrics.RequestsEscalated++
		hitl.Metrics.mu.Unlock()
		go hitl.monitorTimeout(ctx, requestID, delay)
		return
	}

	if hitl.Config.AutoRejectOnTimeout {
		request.Status = StatusApprovalExpired
		hitl.finalizeRequest(request)
	}
}

// ApprovalNotifier sends approval notifications.
type ApprovalNotifier interface {
	// Notify sends a notification to an approver
	Notify(ctx context.Context, approver *Approver, request *ApprovalRequest) error
}

// Snapshot возвращает копию счётчиков (МАИФ: чтение под блокировкой).
func (m *HITLMetrics) Snapshot() HITLMetrics {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return HITLMetrics{
		RequestsCreated:     m.RequestsCreated,
		RequestsApproved:    m.RequestsApproved,
		RequestsRejected:    m.RequestsRejected,
		RequestsExpired:     m.RequestsExpired,
		RequestsCanceled:    m.RequestsCanceled,
		RequestsEscalated:   m.RequestsEscalated,
		AverageResponseTime: m.AverageResponseTime,
		P95ResponseTime:     m.P95ResponseTime,
	}
}

// HITLMetrics tracks HITL performance metrics.
type HITLMetrics struct {
	RequestsCreated  int64
	RequestsApproved int64
	RequestsRejected int64
	RequestsExpired  int64
	RequestsCanceled int64
	// RequestsEscalated — МАИФ: число эскалаций по таймауту
	RequestsEscalated int64

	AverageResponseTime time.Duration
	P95ResponseTime     time.Duration

	mu sync.RWMutex
}

// ApprovalBuilder provides a fluent API for building approval requests.
type ApprovalBuilder struct {
	request *ApprovalRequest
}

// NewApprovalBuilder creates a new approval builder.
func NewApprovalBuilder(id, title string) *ApprovalBuilder {
	return &ApprovalBuilder{
		request: &ApprovalRequest{
			ID:       id,
			Title:    title,
			Context:  make(map[string]interface{}),
			Options:  make([]ApprovalOption, 0),
			Metadata: make(map[string]interface{}),
		},
	}
}

// WithDescription sets the description.
func (ab *ApprovalBuilder) WithDescription(description string) *ApprovalBuilder {
	ab.request.Description = description
	return ab
}

// WithType sets the approval type.
func (ab *ApprovalBuilder) WithType(approvalType ApprovalType) *ApprovalBuilder {
	ab.request.Type = approvalType
	return ab
}

// WithOption adds an approval option.
func (ab *ApprovalBuilder) WithOption(option ApprovalOption) *ApprovalBuilder {
	ab.request.Options = append(ab.request.Options, option)
	return ab
}

// WithDeadline sets the deadline.
func (ab *ApprovalBuilder) WithDeadline(deadline time.Time) *ApprovalBuilder {
	ab.request.Deadline = deadline
	return ab
}

// WithApprovers assigns approvers.
func (ab *ApprovalBuilder) WithApprovers(approverIDs ...string) *ApprovalBuilder {
	ab.request.AssignedApprovers = approverIDs
	return ab
}

// RequireApprovals sets the number of required approvals.
func (ab *ApprovalBuilder) RequireApprovals(count int) *ApprovalBuilder {
	ab.request.RequiredApprovers = count
	return ab
}

// Build returns the approval request.
func (ab *ApprovalBuilder) Build() *ApprovalRequest {
	return ab.request
}
