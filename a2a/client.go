package a2a

import (
	"context"
	"crypto/tls"
	"fmt"
	"iter"
	"net"
	"net/http"
	"time"

	spec "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2aclient/agentcard"
	a2agrpc "github.com/a2aproject/a2a-go/v2/a2agrpc/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/ciriycpro/maif/messaging"
)

// ClientOptions — параметры клиента A2A.
type ClientOptions struct {
	// Prefer — предпочтительный транспорт: JSONRPC (по умолчанию), GRPC, HTTP+JSON.
	Prefer spec.TransportProtocol
	// TLS — для https/gRPC-TLS (RootCAs стенда); nil — без TLS. Для mTLS —
	// Certificates с клиентским сертификатом.
	TLS *tls.Config
	// HTTPClient — свой http.Client (иначе создаётся с TLS и пулом соединений).
	HTTPClient *http.Client
	// Dialer — свой установщик TCP-соединений (HTTP и gRPC); nil — системный.
	// Для учёта новых соединений в бенчмарке и для тестов обрыва.
	Dialer func(ctx context.Context, network, addr string) (net.Conn, error)
	// GRPCDialOptions — дополнительные опции gRPC-клиента (keepalive и т. п.).
	GRPCDialOptions []grpc.DialOption
}

func (o ClientOptions) httpClient() *http.Client {
	if o.HTTPClient != nil {
		return o.HTTPClient
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 256
	if o.Dialer != nil {
		tr.DialContext = o.Dialer
	}
	if o.TLS != nil {
		// копия: net/http дописывает NextProtos в конфиг при первом соединении
		tr.TLSClientConfig = o.TLS.Clone()
	}
	return &http.Client{Transport: tr, Timeout: 30 * time.Second}
}

func (o ClientOptions) grpcDial() []grpc.DialOption {
	out := append([]grpc.DialOption(nil), o.GRPCDialOptions...)
	if o.Dialer != nil {
		d := o.Dialer
		out = append(out, grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) { return d(ctx, "tcp", addr) }))
	}
	return out
}

// Client — клиент A2A для агентов МАИФ (поверх a2aclient SDK).
type Client struct {
	c    *a2aclient.Client
	card *spec.AgentCard
}

// Dial обнаруживает агента по базовому URL (карточка на
// /.well-known/agent-card.json) и создаёт клиента.
func Dial(ctx context.Context, baseURL string, opts ClientOptions) (*Client, error) {
	hc := opts.httpClient()
	card, err := agentcard.NewResolver(hc).Resolve(ctx, baseURL)
	if err != nil {
		return nil, fmt.Errorf("a2a: resolve card: %w", err)
	}
	return NewClientFromCard(ctx, card, opts)
}

// NewClientFromCard создаёт клиента по карточке спецификации.
func NewClientFromCard(ctx context.Context, card *spec.AgentCard, opts ClientOptions) (*Client, error) {
	hc := opts.httpClient()
	creds := insecure.NewCredentials()
	if opts.TLS != nil {
		creds = credentials.NewTLS(opts.TLS.Clone())
	}
	prefer := opts.Prefer
	if prefer == "" {
		prefer = spec.TransportProtocolJSONRPC
	}
	c, err := a2aclient.NewFromCard(ctx, card,
		a2aclient.WithJSONRPCTransport(hc),
		a2aclient.WithRESTTransport(hc),
		a2agrpc.WithGRPCTransport(append([]grpc.DialOption{grpc.WithTransportCredentials(creds)}, opts.grpcDial()...)...),
		a2aclient.WithConfig(a2aclient.Config{PreferredTransports: []spec.TransportProtocol{prefer}}),
		a2aclient.WithCallInterceptors(traceInjector{}), // v0.3.3: traceparent из ctx
	)
	if err != nil {
		return nil, err
	}
	return &Client{c: c, card: card}, nil
}

// Card — карточка агента.
func (c *Client) Card() *spec.AgentCard { return c.card }

// SDK — исходный клиент SDK (для операций без обёртки).
func (c *Client) SDK() *a2aclient.Client { return c.c }

// Send отправляет A2A Message.
func (c *Client) Send(ctx context.Context, m *spec.Message) (spec.SendMessageResult, error) {
	return c.c.SendMessage(ctx, &spec.SendMessageRequest{Message: m})
}

// SendEnvelope отправляет конверт МАИФ; ответ — конверт (если агент вернул
// Message) и/или задача (если агент создал Task).
func (c *Client) SendEnvelope(ctx context.Context, env *messaging.A2AEnvelope) (*messaging.A2AEnvelope, *spec.Task, error) {
	m, err := EnvelopeToMessage(env)
	if err != nil {
		return nil, nil, err
	}
	res, err := c.Send(ctx, m)
	if err != nil {
		return nil, nil, err
	}
	switch r := res.(type) {
	case *spec.Message:
		out, err := MessageToEnvelope(r)
		return out, nil, err
	case *spec.Task:
		return nil, r, nil
	}
	return nil, nil, fmt.Errorf("a2a: unexpected result %T", res)
}

// Stream — SendStreamingMessage (JSON-RPC: SSE; gRPC: server stream).
func (c *Client) Stream(ctx context.Context, m *spec.Message) iter.Seq2[spec.Event, error] {
	return c.c.SendStreamingMessage(ctx, &spec.SendMessageRequest{Message: m})
}

// GetTask — GetTask (v0.3: tasks/get).
func (c *Client) GetTask(ctx context.Context, id spec.TaskID) (*spec.Task, error) {
	return c.c.GetTask(ctx, &spec.GetTaskRequest{ID: id})
}

// CancelTask — CancelTask (v0.3: tasks/cancel).
func (c *Client) CancelTask(ctx context.Context, id spec.TaskID) (*spec.Task, error) {
	return c.c.CancelTask(ctx, &spec.CancelTaskRequest{ID: id})
}

// Close освобождает соединения.
func (c *Client) Close() error { return c.c.Destroy() }
