package agent

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
)

// BaseAgent provides a foundational implementation of the Agent interface.
// It handles common concerns like lifecycle management, state persistence,
// and message routing. Concrete agents can embed BaseAgent and override
// specific methods to implement custom behavior.
type BaseAgent struct {
	mu sync.RWMutex

	id           string
	agentType    string
	config       AgentConfig
	capabilities []Capability

	// Lifecycle state
	initialized bool
	running     bool
	stopped     bool

	// Message handling
	messageChan chan *Message
	stopChan    chan struct{}
	doneChan    chan struct{}

	// State management
	state     State
	stateSync sync.RWMutex

	// Health tracking (lastActive и startedAt защищены healthMu)
	health     *HealthStatus
	healthMu   sync.RWMutex
	lastActive time.Time
	startedAt  time.Time

	// handler — прикладная обработка сообщений. МАИФ: в Go встраивание
	// (embedding) не даёт переопределить processMessage «в наследнике»,
	// поэтому обработчик передаётся явно (WithMessageHandler).
	handler MessageHandlerFunc

	// presetCapabilities — возможности, переданные через WithCapabilities.
	presetCapabilities []Capability

	// Dependencies (injected)
	messageBus   MessageBus
	stateManager StateManager
	logger       Logger
	metrics      MetricsCollector
}

// MessageHandlerFunc — прикладной обработчик входящего сообщения агента.
type MessageHandlerFunc func(ctx context.Context, msg *Message) error

// Option — опция конструктора BaseAgent (инъекция зависимостей, МАИФ).
type Option func(*BaseAgent)

// WithMessageBus инжектирует шину сообщений.
func WithMessageBus(bus MessageBus) Option { return func(a *BaseAgent) { a.messageBus = bus } }

// WithStateManager инжектирует хранилище состояния.
func WithStateManager(sm StateManager) Option { return func(a *BaseAgent) { a.stateManager = sm } }

// WithLogger инжектирует логгер.
func WithLogger(l Logger) Option { return func(a *BaseAgent) { a.logger = l } }

// WithMetrics инжектирует сборщик метрик.
func WithMetrics(m MetricsCollector) Option { return func(a *BaseAgent) { a.metrics = m } }

// WithMessageHandler задаёт прикладной обработчик сообщений.
func WithMessageHandler(h MessageHandlerFunc) Option { return func(a *BaseAgent) { a.handler = h } }

// WithCapabilities задаёт возможности агента.
func WithCapabilities(caps ...Capability) Option {
	return func(a *BaseAgent) { a.presetCapabilities = append([]Capability(nil), caps...) }
}

// NewBaseAgent creates a new base agent with the given configuration.
// МАИФ: сигнатура депоната сохранена; зависимости — NewBaseAgentWithOptions.
func NewBaseAgent(config AgentConfig) (*BaseAgent, error) {
	return NewBaseAgentWithOptions(config)
}

// NewBaseAgentWithOptions — МАИФ: NewBaseAgent с инъекцией зависимостей
// (WithMessageBus, WithStateManager, WithLogger, WithMetrics,
// WithMessageHandler, WithCapabilities).
func NewBaseAgentWithOptions(config AgentConfig, opts ...Option) (*BaseAgent, error) {
	if config.ID == "" {
		config.ID = uuid.New().String()
	}

	if config.Type == "" {
		return nil, fmt.Errorf("agent type cannot be empty")
	}

	a := &BaseAgent{
		id:          config.ID,
		agentType:   config.Type,
		config:      config,
		messageChan: make(chan *Message, 100), // buffered channel
		stopChan:    make(chan struct{}),
		doneChan:    make(chan struct{}),
		health: &HealthStatus{
			Healthy:   false,
			Status:    "initializing",
			Details:   make(map[string]interface{}),
			LastCheck: time.Now(),
			Issues:    make([]HealthIssue, 0),
		},
		lastActive: time.Now(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	return a, nil
}

// ID returns the unique identifier for this agent.
func (a *BaseAgent) ID() string {
	return a.id
}

// Type returns the agent type.
func (a *BaseAgent) Type() string {
	return a.agentType
}

// Initialize prepares the agent for operation.
func (a *BaseAgent) Initialize(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.initialized {
		return fmt.Errorf("agent already initialized")
	}

	// Initialize dependencies
	if err := a.initializeDependencies(ctx); err != nil {
		a.recordHealthIssue("initialization", "critical", 
			fmt.Sprintf("failed to initialize dependencies: %v", err))
		return err
	}

	// Load persisted state if available
	if a.stateManager != nil {
		if savedState, err := a.stateManager.Load(ctx, a.id); err == nil {
			a.state = savedState
		}
	}

	// Initialize capabilities
	a.capabilities = a.discoverCapabilities()

	a.initialized = true
	a.updateHealthStatus(true, "initialized", nil)
	
	if a.logger != nil {
		a.logger.Info("agent initialized", "id", a.id, "type", a.agentType)
	}

	return nil
}

// Start begins the agent's main execution loop.
func (a *BaseAgent) Start(ctx context.Context) error {
	a.mu.Lock()
	if !a.initialized {
		a.mu.Unlock()
		return fmt.Errorf("agent not initialized")
	}
	if a.running {
		a.mu.Unlock()
		return fmt.Errorf("agent already running")
	}
	a.running = true
	a.mu.Unlock()

	a.healthMu.Lock()
	a.startedAt = time.Now()
	a.lastActive = a.startedAt
	a.healthMu.Unlock()

	// МАИФ: если инжектирована шина — подписка на входящий топик агента.
	if a.messageBus != nil {
		inbox, err := a.messageBus.Subscribe(ctx, a.InboxTopic())
		if err != nil {
			a.mu.Lock()
			a.running = false
			a.mu.Unlock()
			return fmt.Errorf("subscribe inbox %s: %w", a.InboxTopic(), err)
		}
		go a.forwardInbox(ctx, inbox)
	}

	// Start the message processing loop
	go a.processMessages(ctx)

	// Start health check loop
	go a.healthCheckLoop(ctx)

	a.updateHealthStatus(true, "running", nil)

	if a.logger != nil {
		a.logger.Info("agent started", "id", a.id)
	}

	return nil
}

// Stop gracefully shuts down the agent.
func (a *BaseAgent) Stop(ctx context.Context) error {
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return nil
	}
	a.stopped = true
	wasRunning := a.running
	a.running = false
	a.mu.Unlock()

	// Signal stop
	close(a.stopChan)

	// Wait for graceful shutdown or timeout.
	// МАИФ: если агент не запускался, цикл обработки не существует и
	// doneChan никогда не закроется — ждать нечего (иначе вечное ожидание
	// при ctx без дедлайна).
	if wasRunning {
		select {
		case <-a.doneChan:
			// Clean shutdown
		case <-ctx.Done():
			// Timeout
			if a.logger != nil {
				a.logger.Warn("agent stop timed out", "id", a.id)
			}
		}
	}

	// Persist state before shutdown
	if a.stateManager != nil && a.state != nil {
		if err := a.stateManager.Save(ctx, a.id, a.state); err != nil {
			if a.logger != nil {
				a.logger.Error("failed to save state on stop", "error", err)
			}
		}
	}

	a.updateHealthStatus(false, "stopped", nil)

	if a.logger != nil {
		a.logger.Info("agent stopped", "id", a.id)
	}

	return nil
}

// Health returns the current health status.
func (a *BaseAgent) Health(ctx context.Context) (*HealthStatus, error) {
	a.healthMu.RLock()
	defer a.healthMu.RUnlock()

	// Clone to avoid mutations
	health := *a.health
	health.Details = make(map[string]interface{}, len(a.health.Details))
	for k, v := range a.health.Details {
		health.Details[k] = v
	}
	health.Issues = append([]HealthIssue(nil), a.health.Issues...)

	return &health, nil
}

// Capabilities returns the agent's capabilities.
func (a *BaseAgent) Capabilities() []Capability {
	a.mu.RLock()
	defer a.mu.RUnlock()

	caps := make([]Capability, len(a.capabilities))
	copy(caps, a.capabilities)
	return caps
}

// HandleMessage processes an incoming message.
func (a *BaseAgent) HandleMessage(ctx context.Context, msg *Message) error {
	a.mu.RLock()
	if !a.running {
		a.mu.RUnlock()
		return fmt.Errorf("agent not running")
	}
	a.mu.RUnlock()

	select {
	case a.messageChan <- msg:
		a.healthMu.Lock()
		a.lastActive = time.Now()
		a.healthMu.Unlock()
		if a.metrics != nil {
			a.metrics.IncCounter("messages_received", map[string]string{
				"agent_id":   a.id,
				"agent_type": a.agentType,
				"msg_type":   msg.Type,
			})
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// GetState retrieves the agent's current state.
func (a *BaseAgent) GetState(ctx context.Context) (State, error) {
	a.stateSync.RLock()
	defer a.stateSync.RUnlock()

	if a.state == nil {
		return nil, fmt.Errorf("no state available")
	}

	return a.state, nil
}

// SetState restores the agent to a previous state.
func (a *BaseAgent) SetState(ctx context.Context, state State) error {
	a.stateSync.Lock()
	defer a.stateSync.Unlock()

	a.state = state

	if a.stateManager != nil {
		if err := a.stateManager.Save(ctx, a.id, state); err != nil {
			return fmt.Errorf("failed to persist state: %w", err)
		}
	}

	return nil
}

// processMessages is the main message processing loop.
func (a *BaseAgent) processMessages(ctx context.Context) {
	defer close(a.doneChan)

	for {
		select {
		case msg := <-a.messageChan:
			if err := a.processMessage(ctx, msg); err != nil {
				if a.logger != nil {
					a.logger.Error("failed to process message",
						"error", err, "msg_id", msg.ID)
				}
				if a.metrics != nil {
					a.metrics.IncCounter("message_errors", map[string]string{
						"agent_id": a.id,
						"error":    err.Error(),
					})
				}
			}

		case <-a.stopChan:
			// Drain remaining messages
			for {
				select {
				case msg := <-a.messageChan:
					_ = a.processMessage(ctx, msg)
				default:
					return
				}
			}

		case <-ctx.Done():
			return
		}
	}
}

// processMessage handles a single message.
// МАИФ: вызывает обработчик из WithMessageHandler; без него — только лог.
func (a *BaseAgent) processMessage(ctx context.Context, msg *Message) error {
	if a.logger != nil {
		a.logger.Debug("processing message", "msg_id", msg.ID, "type", msg.Type)
	}
	if a.handler != nil {
		return a.handler(ctx, msg)
	}
	return nil
}

// InboxTopic — топик входящих сообщений агента на шине
// (AgentConfig.Properties["inbox_topic"], по умолчанию "agent.<id>").
func (a *BaseAgent) InboxTopic() string {
	if t, ok := a.config.Properties["inbox_topic"].(string); ok && t != "" {
		return t
	}
	return "agent." + a.id
}

// Send публикует сообщение через инжектированную шину.
func (a *BaseAgent) Send(ctx context.Context, topic string, msg *Message) error {
	if a.messageBus == nil {
		return fmt.Errorf("agent %s: message bus not configured", a.id)
	}
	if msg.From == "" {
		msg.From = a.id
	}
	if msg.Timestamp.IsZero() {
		msg.Timestamp = time.Now()
	}
	return a.messageBus.Publish(ctx, topic, msg)
}

// forwardInbox передаёт сообщения из шины в очередь агента.
func (a *BaseAgent) forwardInbox(ctx context.Context, inbox <-chan *Message) {
	for {
		select {
		case msg, ok := <-inbox:
			if !ok {
				return
			}
			if err := a.HandleMessage(ctx, msg); err != nil && a.logger != nil {
				a.logger.Warn("inbox message rejected", "error", err)
			}
		case <-a.stopChan:
			return
		case <-ctx.Done():
			return
		}
	}
}

// healthCheckLoop periodically checks agent health.
func (a *BaseAgent) healthCheckLoop(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			a.performHealthCheck(ctx)
		case <-a.stopChan:
			return
		case <-ctx.Done():
			return
		}
	}
}

// performHealthCheck evaluates agent health.
func (a *BaseAgent) performHealthCheck(ctx context.Context) {
	a.healthMu.Lock()
	defer a.healthMu.Unlock()

	a.health.LastCheck = time.Now()

	// Check if agent is active
	if time.Since(a.lastActive) > 5*time.Minute {
		a.health.Healthy = false
		a.health.Status = "inactive"
		// МАИФ: healthMu уже захвачен — вызывать блокирующую версию нельзя
		// (нужна версия без повторного захвата).
		a.clearHealthIssues("activity")
		a.recordHealthIssueLocked("activity", "warning", "no recent activity")
	} else {
		a.health.Healthy = true
		a.health.Status = "healthy"
		// Clear activity-related issues
		a.clearHealthIssues("activity")
	}

	a.health.Details["last_active"] = a.lastActive
	// МАИФ: idle — время простоя от lastActive, uptime — от момента запуска.
	a.health.Details["idle"] = time.Since(a.lastActive)
	if !a.startedAt.IsZero() {
		a.health.Details["uptime"] = time.Since(a.startedAt)
	}
}

// initializeDependencies sets up required services.
// МАИФ: зависимости передаются опциями конструктора (WithMessageBus,
// WithStateManager, WithLogger, WithMetrics). Создание по
// AgentConfig.MessageBusConfig/StateManagerConfig не поддерживается —
// фабрик в ядре нет; если такая конфигурация задана, а зависимость не
// инжектирована, возвращается ошибка, а не молчаливый nil.
func (a *BaseAgent) initializeDependencies(ctx context.Context) error {
	if len(a.config.MessageBusConfig) > 0 && a.messageBus == nil {
		return fmt.Errorf("MessageBusConfig is set but no MessageBus injected (use WithMessageBus)")
	}
	if len(a.config.StateManagerConfig) > 0 && a.stateManager == nil {
		return fmt.Errorf("StateManagerConfig is set but no StateManager injected (use WithStateManager)")
	}
	return ctx.Err()
}

// discoverCapabilities detects agent capabilities.
func (a *BaseAgent) discoverCapabilities() []Capability {
	return append([]Capability{}, a.presetCapabilities...)
}

// updateHealthStatus updates the health status.
func (a *BaseAgent) updateHealthStatus(healthy bool, status string, details map[string]interface{}) {
	a.healthMu.Lock()
	defer a.healthMu.Unlock()

	a.health.Healthy = healthy
	a.health.Status = status
	a.health.LastCheck = time.Now()

	for k, v := range details {
		a.health.Details[k] = v
	}
}

// recordHealthIssue adds a health issue.
func (a *BaseAgent) recordHealthIssue(component, severity, message string) {
	a.healthMu.Lock()
	defer a.healthMu.Unlock()
	a.recordHealthIssueLocked(component, severity, message)
}

// recordHealthIssueLocked — то же, вызывающий уже держит healthMu.
func (a *BaseAgent) recordHealthIssueLocked(component, severity, message string) {
	issue := HealthIssue{
		Component:  component,
		Severity:   severity,
		Message:    message,
		DetectedAt: time.Now(),
	}

	a.health.Issues = append(a.health.Issues, issue)
}

// clearHealthIssues removes issues for a component (вызывающий держит healthMu).
func (a *BaseAgent) clearHealthIssues(component string) {
	filtered := make([]HealthIssue, 0)
	for _, issue := range a.health.Issues {
		if issue.Component != component {
			filtered = append(filtered, issue)
		}
	}
	a.health.Issues = filtered
}

// Supporting interfaces (would be in separate packages in real implementation)

type MessageBus interface {
	Publish(ctx context.Context, topic string, msg *Message) error
	Subscribe(ctx context.Context, topic string) (<-chan *Message, error)
}

type StateManager interface {
	Save(ctx context.Context, key string, state State) error
	Load(ctx context.Context, key string) (State, error)
}

type Logger interface {
	Debug(msg string, args ...interface{})
	Info(msg string, args ...interface{})
	Warn(msg string, args ...interface{})
	Error(msg string, args ...interface{})
}

type MetricsCollector interface {
	IncCounter(name string, labels map[string]string)
	ObserveHistogram(name string, value float64, labels map[string]string)
}
