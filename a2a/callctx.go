package a2a

// МАИФ v0.3.3: контекст вызова A2A — трассировка W3C и личность
// вызывающего по клиентскому сертификату (mTLS).
//
//   - клиент дописывает traceparent / tracestate в параметры вызова
//     (заголовки HTTP, metadata gRPC) из span'а в ctx;
//   - сервер восстанавливает контекст трассы для обработчика
//     (TraceContext) и передаёт личность из проверенного сертификата
//     (PeerFromContext, ExecutorContext.User).

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc/credentials"
	grpcpeer "google.golang.org/grpc/peer"
)

// Имена параметров вызова W3C Trace Context.
const (
	HeaderTraceparent = "traceparent"
	HeaderTracestate  = "tracestate"
)

var tracePropagator = propagation.TraceContext{}

// traceCarrier — параметры вызова как носитель W3C Trace Context.
type traceCarrier map[string]string

func (c traceCarrier) Get(k string) string { return c[strings.ToLower(k)] }
func (c traceCarrier) Set(k, v string)     { c[strings.ToLower(k)] = v }
func (c traceCarrier) Keys() []string {
	out := make([]string, 0, len(c))
	for k := range c {
		out = append(out, k)
	}
	return out
}

// traceInjector — перехватчик клиента: traceparent и tracestate из ctx.
type traceInjector struct {
	a2aclient.PassthroughInterceptor
}

func (traceInjector) Before(ctx context.Context, req *a2aclient.Request) (context.Context, any, error) {
	c := traceCarrier{}
	tracePropagator.Inject(ctx, c)
	for k, v := range c {
		if v != "" && len(req.ServiceParams.Get(k)) == 0 {
			req.ServiceParams.Append(k, v)
		}
	}
	return ctx, nil, nil
}

// TraceContext возвращает ctx с удалённым контекстом трассы из параметров
// вызова (traceparent, tracestate). Span, начатый в обработчике от этого
// ctx, продолжает трассу вызывающего. Параметров нет — ctx без изменений.
func TraceContext(ctx context.Context, ec *a2asrv.ExecutorContext) context.Context {
	if ec == nil || ec.ServiceParams == nil {
		return ctx
	}
	c := traceCarrier{}
	for _, k := range []string{HeaderTraceparent, HeaderTracestate} {
		if v, ok := ec.ServiceParams.Get(k); ok && len(v) > 0 {
			c[k] = v[0]
		}
	}
	if len(c) == 0 {
		return ctx
	}
	return tracePropagator.Extract(ctx, c)
}

// Peer — личность вызывающего, удостоверенная транспортом: поля листового
// клиентского сертификата, прошедшего проверку цепочки (mTLS).
type Peer struct {
	// CommonName — Subject CN сертификата.
	CommonName string
	// DNSNames, URIs — SAN сертификата (URI — например, SPIFFE ID).
	DNSNames []string
	URIs     []string
	// Fingerprint — SHA-256 сертификата (hex).
	Fingerprint string
}

// Атрибуты a2asrv.User, в которых сервер МАИФ передаёт личность.
const (
	UserAttrPeer   = "maif.peer"
	UserAttrSource = "maif.auth"
	AuthMTLS       = "mtls"
)

func peerFromCert(cert *x509.Certificate) *Peer {
	sum := sha256.Sum256(cert.Raw)
	p := &Peer{CommonName: cert.Subject.CommonName, DNSNames: append([]string(nil), cert.DNSNames...), Fingerprint: hex.EncodeToString(sum[:])}
	for _, u := range cert.URIs {
		p.URIs = append(p.URIs, u.String())
	}
	return p
}

type peerKey struct{}

// PeerFromContext — личность вызывающего в обработчике (BidHandler,
// AwardHandler, EnvelopeHandler). ok == false — вызов без проверенного
// клиентского сертификата.
func PeerFromContext(ctx context.Context) (*Peer, bool) {
	p, ok := ctx.Value(peerKey{}).(*Peer)
	return p, ok && p != nil
}

// PeerOf — личность вызывающего из контекста исполнителя A2A.
func PeerOf(ec *a2asrv.ExecutorContext) (*Peer, bool) {
	if ec == nil || ec.User == nil || !ec.User.Authenticated {
		return nil, false
	}
	switch v := ec.User.Attributes[UserAttrPeer].(type) {
	case *Peer:
		return v, v != nil
	case map[string]any: // контекст исполнителя прошёл через JSON (очередь задач)
		b, err := json.Marshal(v)
		if err != nil {
			return nil, false
		}
		p := &Peer{}
		if json.Unmarshal(b, p) != nil || p.Fingerprint == "" {
			return nil, false
		}
		return p, true
	}
	return nil, false
}

// callContext — ctx обработчика: трасса вызывающего и его личность.
func callContext(ctx context.Context, ec *a2asrv.ExecutorContext) context.Context {
	ctx = TraceContext(ctx, ec)
	if p, ok := PeerOf(ec); ok {
		ctx = context.WithValue(ctx, peerKey{}, p)
	}
	return ctx
}

type httpPeerKey struct{}

// withHTTPPeer кладёт в ctx запроса проверенный клиентский сертификат.
func withHTTPPeer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS != nil && len(r.TLS.VerifiedChains) > 0 && len(r.TLS.VerifiedChains[0]) > 0 {
			r = r.WithContext(context.WithValue(r.Context(), httpPeerKey{}, peerFromCert(r.TLS.VerifiedChains[0][0])))
		}
		next.ServeHTTP(w, r)
	})
}

// peerInterceptor — перехватчик сервера: личность из проверенного
// сертификата (HTTP или gRPC) → CallContext.User. Уже заданного
// пользователя (другая аутентификация) не заменяет.
type peerInterceptor struct{}

func (peerInterceptor) Before(ctx context.Context, callCtx *a2asrv.CallContext, _ *a2asrv.Request) (context.Context, any, error) {
	if callCtx == nil || (callCtx.User != nil && callCtx.User.Authenticated) {
		return ctx, nil, nil
	}
	p, _ := ctx.Value(httpPeerKey{}).(*Peer)
	if p == nil {
		if gp, ok := grpcpeer.FromContext(ctx); ok {
			if ti, ok := gp.AuthInfo.(credentials.TLSInfo); ok && len(ti.State.VerifiedChains) > 0 && len(ti.State.VerifiedChains[0]) > 0 {
				p = peerFromCert(ti.State.VerifiedChains[0][0])
			}
		}
	}
	if p != nil {
		name := p.CommonName
		if name == "" && len(p.URIs) > 0 {
			name = p.URIs[0]
		}
		callCtx.User = a2asrv.NewAuthenticatedUser(name, map[string]any{UserAttrPeer: p, UserAttrSource: AuthMTLS})
	}
	return ctx, nil, nil
}

func (peerInterceptor) After(context.Context, *a2asrv.CallContext, *a2asrv.Response) error {
	return nil
}
