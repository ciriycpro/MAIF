package a2a

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"

	spec "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2acompat/a2av0"
	a2agrpc "github.com/a2aproject/a2a-go/v2/a2agrpc/v1"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/ciriycpro/maif/agent"
)

// Пути HTTP-сервера A2A МАИФ.
const (
	PathJSONRPC   = "/a2a"      // JSON-RPC 2.0, A2A v1.0 (SendMessage, SendStreamingMessage, GetTask, CancelTask)
	PathJSONRPCv0 = "/a2a/v0.3" // JSON-RPC 2.0, A2A v0.3 (message/send, message/stream, tasks/get, tasks/cancel)
	PathREST      = "/a2a/rest" // HTTP+JSON (REST) биндинг v1.0
)

// ServerConfig — параметры A2A-сервера агента МАИФ.
type ServerConfig struct {
	// Card — карточка агента МАИФ. Endpoints заполняются сервером
	// фактическими адресами (jsonrpc, rest, grpc), заданные — сохраняются.
	Card *agent.AgentCard
	// Executor — логика агента (см. NewEnvelopeExecutor, NewHITLExecutor).
	Executor a2asrv.AgentExecutor
	// Addr — адрес HTTP (по умолчанию 127.0.0.1:0).
	Addr string
	// GRPCAddr — адрес gRPC; пусто — gRPC не поднимается.
	GRPCAddr string
	// TLS — если задан, HTTP и gRPC работают по TLS. Для mTLS задайте
	// ClientAuth: tls.RequireAndVerifyClientCert и ClientCAs — личность
	// вызывающего доступна обработчику через PeerFromContext.
	TLS *tls.Config
	// HandlerOptions — дополнительные опции a2asrv.NewHandler.
	HandlerOptions []a2asrv.RequestHandlerOption
}

// Server — A2A-сервер: JSON-RPC v1.0 и v0.3, REST, gRPC, карточка на
// /.well-known/agent-card.json.
type Server struct {
	BaseURL  string // http(s)://host:port
	GRPCAddr string // host:port или пусто
	card     *spec.AgentCard
	maifCard *agent.AgentCard
	httpSrv  *http.Server
	grpcSrv  *grpc.Server
	handler  a2asrv.RequestHandler
}

// NewServer поднимает сервер (слушает сразу).
func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.Executor == nil || cfg.Card == nil {
		return nil, errors.New("a2a: Card and Executor are required")
	}
	if cfg.TLS != nil {
		// копия: net/http (HTTP/2) дописывает NextProtos в конфиг сервера —
		// общий *tls.Config нескольких серверов давал гонку данных (v3.2)
		cfg.TLS = cfg.TLS.Clone()
	}
	addr := cfg.Addr
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s := &Server{}
	scheme := "http"
	if cfg.TLS != nil {
		scheme = "https"
	}
	host, portStr, _ := net.SplitHostPort(lis.Addr().String())
	port, _ := strconv.Atoi(portStr)
	s.BaseURL = fmt.Sprintf("%s://%s", scheme, lis.Addr().String())

	card := *cfg.Card
	card.Endpoints = append([]agent.A2AEndpoint{
		{Protocol: "jsonrpc", Address: host, Port: port, Path: PathJSONRPC, Secure: cfg.TLS != nil, Priority: 1},
		{Protocol: "rest", Address: host, Port: port, Path: PathREST, Secure: cfg.TLS != nil, Priority: 3},
	}, card.Endpoints...)

	var glis net.Listener
	if cfg.GRPCAddr != "" {
		glis, err = net.Listen("tcp", cfg.GRPCAddr)
		if err != nil {
			lis.Close()
			return nil, err
		}
		s.GRPCAddr = glis.Addr().String()
		gh, gp, _ := net.SplitHostPort(s.GRPCAddr)
		gport, _ := strconv.Atoi(gp)
		card.Endpoints = append(card.Endpoints, agent.A2AEndpoint{Protocol: "grpc", Address: gh, Port: gport, Secure: cfg.TLS != nil, Priority: 2})
	}
	if card.UpdatedAt.IsZero() {
		card.UpdatedAt = time.Now()
	}
	sc, err := ToSpecCard(&card)
	if err != nil {
		lis.Close()
		return nil, err
	}
	s.card, s.maifCard = sc, &card

	// v0.3.3: личность вызывающего из проверенного клиентского сертификата
	hopts := append([]a2asrv.RequestHandlerOption{a2asrv.WithCallInterceptors(peerInterceptor{})}, cfg.HandlerOptions...)
	s.handler = a2asrv.NewHandler(cfg.Executor, hopts...)
	mux := http.NewServeMux()
	mux.Handle(PathJSONRPC, a2asrv.NewJSONRPCHandler(s.handler))
	mux.Handle(PathJSONRPCv0, a2av0.NewJSONRPCHandler(s.handler))
	mux.Handle(PathREST+"/", http.StripPrefix(PathREST, a2asrv.NewRESTHandler(s.handler)))
	mux.Handle(a2asrv.WellKnownAgentCardPath, a2asrv.NewStaticAgentCardHandler(sc))
	s.httpSrv = &http.Server{Handler: withHTTPPeer(mux), ReadHeaderTimeout: 5 * time.Second}
	if cfg.TLS != nil {
		s.httpSrv.TLSConfig = cfg.TLS.Clone() // до запуска горутины: без гонки с gRPC ниже
	}
	go func() {
		if s.httpSrv.TLSConfig != nil {
			_ = s.httpSrv.ServeTLS(lis, "", "")
		} else {
			_ = s.httpSrv.Serve(lis)
		}
	}()
	if glis != nil {
		var opts []grpc.ServerOption
		if cfg.TLS != nil {
			opts = append(opts, grpc.Creds(credentials.NewTLS(cfg.TLS.Clone())))
		}
		s.grpcSrv = grpc.NewServer(opts...)
		a2agrpc.NewHandler(s.handler).RegisterWith(s.grpcSrv)
		go func() { _ = s.grpcSrv.Serve(glis) }()
	}
	return s, nil
}

// Card возвращает опубликованную карточку спецификации.
func (s *Server) Card() *spec.AgentCard { return s.card }

// AgentCard возвращает карточку МАИФ с фактическими адресами.
func (s *Server) AgentCard() *agent.AgentCard { return s.maifCard }

// Abort — аварийная остановка (как падение процесса): листенеры и все
// соединения закрываются сразу, без ожидания запросов в работе.
func (s *Server) Abort() {
	if s.grpcSrv != nil {
		s.grpcSrv.Stop()
	}
	_ = s.httpSrv.Close()
}

// Close останавливает сервер.
func (s *Server) Close() error {
	if s.grpcSrv != nil {
		s.grpcSrv.Stop()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return s.httpSrv.Shutdown(ctx)
}
