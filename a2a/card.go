package a2a

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	spec "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient/agentcard"

	"github.com/ciriycpro/maif/agent"
)

// ExtensionURI — расширение A2A, в котором карточка спецификации несёт поля
// AgentCard МАИФ, которых нет в схеме (id, type, статус, ограничения, метаданные).
const ExtensionURI = "https://ciriycpro.org/maif/ext/agent-card/v1"

// WellKnownPath — путь публикации карточки по спецификации.
const WellKnownPath = "/.well-known/agent-card.json"

// ToSpecCard переводит AgentCard МАИФ в AgentCard спецификации A2A v1.0.
// Endpoints с протоколами jsonrpc/http, grpc, rest → supportedInterfaces
// (прочие — kafka, mqtt — в расширении МАИФ); Capabilities → skills.
func ToSpecCard(c *agent.AgentCard) (*spec.AgentCard, error) {
	if c == nil {
		return nil, fmt.Errorf("a2a: nil card")
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	out := &spec.AgentCard{
		Name:               c.Name,
		Description:        c.Description,
		Version:            c.Version,
		DefaultInputModes:  []string{"application/json", "text/plain"},
		DefaultOutputModes: []string{"application/json", "text/plain"},
		Capabilities:       spec.AgentCapabilities{Streaming: true},
	}
	if out.Version == "" {
		out.Version = "0.0.0"
	}
	if out.Description == "" {
		out.Description = c.Name
	}
	var other []agent.A2AEndpoint
	for _, e := range c.Endpoints {
		var proto spec.TransportProtocol
		switch strings.ToLower(e.Protocol) {
		case "jsonrpc", "http", "https", "json-rpc":
			proto = spec.TransportProtocolJSONRPC
		case "grpc":
			proto = spec.TransportProtocolGRPC
		case "rest", "http+json":
			proto = spec.TransportProtocolHTTPJSON
		default:
			other = append(other, e)
			continue
		}
		out.SupportedInterfaces = append(out.SupportedInterfaces, &spec.AgentInterface{
			URL: endpointURL(e, proto), ProtocolBinding: proto, ProtocolVersion: spec.Version,
		})
	}
	if len(out.SupportedInterfaces) == 0 {
		return nil, fmt.Errorf("a2a: card %s has no jsonrpc/grpc/rest endpoint", c.ID)
	}
	for _, cap := range c.Capabilities {
		sk := spec.AgentSkill{ID: cap.ID, Name: cap.Name, Description: cap.Description, Tags: cap.Tags}
		if sk.ID == "" {
			sk.ID = cap.Name
		}
		if sk.Description == "" {
			sk.Description = cap.Name
		}
		if cap.Category != "" {
			sk.Tags = append(sk.Tags, "category:"+cap.Category)
		}
		if len(sk.Tags) == 0 {
			sk.Tags = []string{"maif"}
		}
		out.Skills = append(out.Skills, sk)
	}
	if out.Skills == nil {
		out.Skills = []spec.AgentSkill{}
	}
	params := map[string]any{
		"id": c.ID, "type": c.Type, "protocols": c.Protocols,
		"status": c.Status, "constraints": c.Constraints, "metadata": c.Metadata,
		"capabilities": c.Capabilities, "services": c.Services, "other_endpoints": other,
		"created_at": c.CreatedAt, "updated_at": c.UpdatedAt,
	}
	b, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	var norm map[string]any
	_ = json.Unmarshal(b, &norm)
	out.Capabilities.Extensions = []spec.AgentExtension{{
		URI: ExtensionURI, Description: "МАИФ AgentCard fields", Params: norm,
	}}
	if org, ok := c.Metadata["provider"].(string); ok && org != "" {
		out.Provider = &spec.AgentProvider{Org: org, URL: "https://ciriycpro.org"}
	}
	return out, nil
}

func endpointURL(e agent.A2AEndpoint, proto spec.TransportProtocol) string {
	if strings.Contains(e.Address, "://") {
		return strings.TrimRight(e.Address, "/") + e.Path
	}
	host := e.Address
	if e.Port != 0 {
		host = fmt.Sprintf("%s:%d", e.Address, e.Port)
	}
	if proto == spec.TransportProtocolGRPC {
		return host
	}
	scheme := "http"
	if e.Secure {
		scheme = "https"
	}
	return scheme + "://" + host + e.Path
}

// FromSpecCard восстанавливает AgentCard МАИФ из карточки спецификации.
// Если карточка опубликована МАИФ — поля берутся из расширения; иначе
// (сторонний A2A-агент) id = имя, type = "a2a".
func FromSpecCard(sc *spec.AgentCard) (*agent.AgentCard, error) {
	if sc == nil {
		return nil, fmt.Errorf("a2a: nil card")
	}
	c := &agent.AgentCard{
		ID: sc.Name, Name: sc.Name, Type: "a2a", Version: sc.Version,
		Description: sc.Description, Metadata: map[string]interface{}{},
	}
	for _, ext := range sc.Capabilities.Extensions {
		if ext.URI != ExtensionURI {
			continue
		}
		b, _ := json.Marshal(ext.Params)
		var p struct {
			ID           string                 `json:"id"`
			Type         string                 `json:"type"`
			Protocols    []string               `json:"protocols"`
			Status       agent.A2AStatus        `json:"status"`
			Constraints  agent.A2AConstraints   `json:"constraints"`
			Metadata     map[string]interface{} `json:"metadata"`
			Capabilities []agent.A2ACapability  `json:"capabilities"`
			Services     []agent.A2AService     `json:"services"`
			Other        []agent.A2AEndpoint    `json:"other_endpoints"`
			CreatedAt    time.Time              `json:"created_at"`
			UpdatedAt    time.Time              `json:"updated_at"`
		}
		if err := json.Unmarshal(b, &p); err != nil {
			return nil, fmt.Errorf("a2a: maif extension: %w", err)
		}
		c.ID, c.Type, c.Protocols, c.Status, c.Constraints = p.ID, p.Type, p.Protocols, p.Status, p.Constraints
		c.Capabilities, c.Services, c.CreatedAt, c.UpdatedAt = p.Capabilities, p.Services, p.CreatedAt, p.UpdatedAt
		if p.Metadata != nil {
			c.Metadata = p.Metadata
		}
		c.Endpoints = append(c.Endpoints, p.Other...)
	}
	if len(c.Capabilities) == 0 {
		for _, sk := range sc.Skills {
			c.Capabilities = append(c.Capabilities, agent.A2ACapability{ID: sk.ID, Name: sk.Name, Description: sk.Description, Tags: sk.Tags})
		}
	}
	for _, i := range sc.SupportedInterfaces {
		proto := map[spec.TransportProtocol]string{
			spec.TransportProtocolJSONRPC: "jsonrpc", spec.TransportProtocolGRPC: "grpc", spec.TransportProtocolHTTPJSON: "rest",
		}[i.ProtocolBinding]
		c.Endpoints = append(c.Endpoints, agent.A2AEndpoint{
			Protocol: proto, Address: i.URL, Secure: strings.HasPrefix(i.URL, "https://"),
		})
	}
	return c, nil
}

// Directory — реестр агентов по карточкам A2A; реализует интерфейс
// депоната agent.A2ARegistry.
// Discover — обнаружение агента по базовому URL (/.well-known/agent-card.json).
type Directory struct {
	mu       sync.RWMutex
	cards    map[string]*agent.AgentCard
	specs    map[string]*spec.AgentCard
	watchers []chan agent.RegistryChange
	resolver *agentcard.Resolver
	// v3.2: heartbeat — время последнего отклика агента и порог свежести
	seen map[string]time.Time
	ttl  time.Duration
}

// NewDirectory создаёт реестр; httpClient — для обнаружения (nil — по умолчанию).
func NewDirectory(httpClient *http.Client) *Directory {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 5 * time.Second}
	}
	return &Directory{
		cards: map[string]*agent.AgentCard{}, specs: map[string]*spec.AgentCard{},
		resolver: agentcard.NewResolver(httpClient),
		seen:     map[string]time.Time{}, ttl: DefaultHeartbeatTTL,
	}
}

// Discover загружает карточку агента по базовому URL и регистрирует её.
func (d *Directory) Discover(ctx context.Context, baseURL string) (*agent.AgentCard, error) {
	sc, err := d.resolver.Resolve(ctx, baseURL)
	if err != nil {
		return nil, fmt.Errorf("a2a: discover %s: %w", baseURL, err)
	}
	c, err := FromSpecCard(sc)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.specs[c.ID] = sc
	d.mu.Unlock()
	return c, d.put(c, "added")
}

// SpecCard возвращает исходную карточку спецификации (для клиента A2A).
func (d *Directory) SpecCard(agentID string) (*spec.AgentCard, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	sc, ok := d.specs[agentID]
	return sc, ok
}

func (d *Directory) put(c *agent.AgentCard, kind string) error {
	d.mu.Lock()
	d.cards[c.ID] = c
	if kind == "added" {
		d.seen[c.ID] = time.Now() // регистрация — первый отклик
	}
	ws := append([]chan agent.RegistryChange(nil), d.watchers...)
	d.mu.Unlock()
	for _, w := range ws {
		select {
		case w <- agent.RegistryChange{Type: kind, AgentCard: c, Timestamp: time.Now()}:
		default:
		}
	}
	return nil
}

// Register — agent.A2ARegistry.
func (d *Directory) Register(card *agent.AgentCard) error {
	if err := card.Validate(); err != nil {
		return err
	}
	return d.put(card, "added")
}

// Deregister — agent.A2ARegistry.
func (d *Directory) Deregister(agentID string) error {
	d.mu.Lock()
	_, ok := d.cards[agentID]
	delete(d.cards, agentID)
	delete(d.specs, agentID)
	delete(d.seen, agentID)
	ws := append([]chan agent.RegistryChange(nil), d.watchers...)
	d.mu.Unlock()
	if !ok {
		return fmt.Errorf("a2a: agent %s not registered", agentID)
	}
	for _, w := range ws {
		select {
		case w <- agent.RegistryChange{Type: "removed", Timestamp: time.Now()}:
		default:
		}
	}
	return nil
}

// Get — agent.A2ARegistry.
func (d *Directory) Get(agentID string) (*agent.AgentCard, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	c, ok := d.cards[agentID]
	if !ok {
		return nil, fmt.Errorf("a2a: agent %s not registered", agentID)
	}
	return c, nil
}

// Find — agent.A2ARegistry (критерии — AgentCard.MatchesCriteria).
func (d *Directory) Find(criteria map[string]interface{}) ([]*agent.AgentCard, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var out []*agent.AgentCard
	for _, c := range d.cards {
		if c.MatchesCriteria(criteria) {
			out = append(out, c)
		}
	}
	return out, nil
}

// Update — agent.A2ARegistry.
func (d *Directory) Update(card *agent.AgentCard) error {
	if _, err := d.Get(card.ID); err != nil {
		return err
	}
	return d.put(card, "updated")
}

// Watch — agent.A2ARegistry.
func (d *Directory) Watch() (<-chan agent.RegistryChange, error) {
	ch := make(chan agent.RegistryChange, 64)
	d.mu.Lock()
	d.watchers = append(d.watchers, ch)
	d.mu.Unlock()
	return ch, nil
}

// Health — agent.A2ARegistry.
func (d *Directory) Health() error { return nil }

var _ agent.A2ARegistry = (*Directory)(nil)
