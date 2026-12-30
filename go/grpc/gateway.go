package grpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/textproto"
	"reflect"
	"strings"
	"time"

	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	grpc_selector "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/selector"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	grpcpb "github.com/malonaz/core/genproto/grpc/v1"
	"github.com/malonaz/core/go/certs"
	"github.com/malonaz/core/go/grpc/middleware"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/lifecycle"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/prometheus"
)

const (
	HeaderXForwardedProto = "X-Forwarded-Proto"
	HeaderXForwardedHost  = "X-Forwarded-Host"
	HeaderXOriginalURL    = "X-Original-Url"
	HeaderXRequestBody    = "X-Request-Body-Bin"
	HeaderXHTTPMethod     = "X-Http-Method"
)

// RegisterHandler is syntactice sugar for a gRPC gateway handler.
type RegisterHandler = func(ctx context.Context, mux *runtime.ServeMux, endpoint string, opts []grpc.DialOption) (err error)

// Gateway is a gRPC gateway.
type Gateway struct {
	log *slog.Logger
	// Opts for this gateway.
	opts *GatewayOpts
	// Opts for the grpc server this gateway is connecting to.
	grpcOpts *ClientOpts
	// Opts for certs.
	certsOpts *certs.Opts
	// Opts for prometheus.
	prometheusOpts *prometheus.Opts

	// HTTP Server.
	httpServer *http.Server
	lifecycle  lifecycle.State

	// Handlers.
	registerHandlers []RegisterHandler

	// HTTP.
	options []runtime.ServeMuxOption

	// GRPC Client.
	dialOptions []grpc.DialOption

	// First interceptor is executed first.
	unaryInterceptors  []grpc.UnaryClientInterceptor
	streamInterceptors []grpc.StreamClientInterceptor

	// Gateway options.
	rpcMethodToGatewayOptions map[string]*grpcpb.GatewayOptions

	// Allowed headers.
	allowedOutgoingHeaderSet map[string]struct{}
	allowedIncomingHeaderSet map[string]struct{}
}

func (g *Gateway) WithLogger(logger *slog.Logger) *Gateway {
	g.log = logger.WithGroup("grpc_gateway_server").With(
		"port", g.opts.Port, "host", g.opts.Host,
		slog.Group("grpc_server",
			"port", g.grpcOpts.Port, "host", g.grpcOpts.Host, "socket_path", g.grpcOpts.SocketPath,
			"disable_tls", g.grpcOpts.DisableTLS,
		),
	)
	return g
}

// NewGateway creates and returns a new Gateway.
func NewGateway(opts *GatewayOpts, grpcOpts *ClientOpts, certsOpts *certs.Opts, prometheusOpts *prometheus.Opts, registerHandlers []RegisterHandler) *Gateway {
	allowedOutgoingHeaderSet := make(map[string]struct{}, len(opts.AllowedOutgoingHeaders))
	for _, h := range opts.AllowedOutgoingHeaders {
		allowedOutgoingHeaderSet[textproto.CanonicalMIMEHeaderKey(h)] = struct{}{}
	}
	allowedIncomingHeaderSet := make(map[string]struct{}, len(opts.AllowedIncomingHeaders))
	for _, h := range opts.AllowedIncomingHeaders {
		allowedIncomingHeaderSet[textproto.CanonicalMIMEHeaderKey(h)] = struct{}{}
	}
	g := &Gateway{
		opts:                     opts,
		grpcOpts:                 grpcOpts,
		certsOpts:                certsOpts,
		prometheusOpts:           prometheusOpts,
		registerHandlers:         registerHandlers,
		allowedOutgoingHeaderSet: allowedOutgoingHeaderSet,
		allowedIncomingHeaderSet: allowedIncomingHeaderSet,
		httpServer:               &http.Server{Addr: fmt.Sprintf(":%d", opts.Port)},
	}
	return g.WithLogger(slog.Default())
}

// WithOptions adds options to this gRPC gateway.
func (g *Gateway) WithOptions(options ...runtime.ServeMuxOption) *Gateway {
	g.options = append(g.options, options...)
	return g
}

// WithDialOptions adds dial options to this gRPC gateway.
func (g *Gateway) WithDialOptions(options ...grpc.DialOption) *Gateway {
	g.dialOptions = append(g.dialOptions, options...)
	return g
}

// WithClientUnaryInterceptors adds interceptors to this gateway's gRPC client..
func (g *Gateway) WithClientUnaryInterceptors(interceptors ...grpc.UnaryClientInterceptor) *Gateway {
	g.unaryInterceptors = append(g.unaryInterceptors, interceptors...)
	return g
}

// WithClientStreamInterceptors adds interceptors to this gateway's gRPC client..
func (g *Gateway) WithClientStreamInterceptors(interceptors ...grpc.StreamClientInterceptor) *Gateway {
	g.streamInterceptors = append(g.streamInterceptors, interceptors...)
	return g
}

// Listen binds the gateway's address; Serve does so itself when not already bound.
func (g *Gateway) Listen(ctx context.Context) error {
	_, err := g.listen()
	return err
}

func (g *Gateway) listen() (net.Listener, error) {
	return g.lifecycle.Listen(func() (net.Listener, error) {
		listener, err := net.Listen("tcp", g.httpServer.Addr)
		if err != nil {
			return nil, fmt.Errorf("listening on port [%d]: %w", g.opts.Port, err)
		}
		return listener, nil
	})
}

// Serve serves this gRPC gateway. Blocking call.
func (g *Gateway) Serve(ctx context.Context) error {
	gatewayCookie := &GatewayCookie{log: g.log}
	// Some default options.
	g.options = append(
		g.options,
		runtime.WithOutgoingHeaderMatcher(g.outgoingHeaderMatcher),
		runtime.WithIncomingHeaderMatcher(g.incomingHeaderMatcher),
		runtime.WithForwardResponseOption(gatewayCookie.forwardOutOption),
		runtime.WithForwardResponseOption(forwardResponseOptionHTTPHeadersForwarder),
		runtime.WithMetadata(gatewayCookie.forwardInOption),
		runtime.WithMetadata(g.gatewayOptionsMetadata),
		runtime.WithMetadata(httpMethodMetadata),
		runtime.WithMetadata(func(_ context.Context, r *http.Request) metadata.MD {
			token := r.URL.Query().Get("access_token")
			if token == "" {
				return nil
			}
			return metadata.Pairs("authorization", "Bearer "+token)
		}),
	)
	g.options = append(g.options, withCustomMarshalers()...)
	g.options = append(g.options, withSecurityOptions()...)
	g.options = append(g.options, runtime.WithRoutingErrorHandler(routingErrorHandler))

	// Default dial options.
	messageSizeDialOptions := grpc.WithDefaultCallOptions(
		grpc.MaxCallRecvMsgSize(MaximumMessageSize),
		grpc.MaxCallSendMsgSize(MaximumMessageSize),
	)
	g.dialOptions = append(g.dialOptions, messageSizeDialOptions)
	// If we use sockets, we do not use the load balancer. Note that we basically always hit localhost so not very useful.
	if !g.grpcOpts.useSocket() {
		g.dialOptions = append(g.dialOptions, WithDNSBalancer())
	}

	// Handle TLS / Plaintext configuration.
	clientTransportCredentialsOptions, err := getClientTransportCredentialsOptions(g.grpcOpts, g.certsOpts)
	if err != nil {
		return err
	}
	g.dialOptions = append(g.dialOptions, clientTransportCredentialsOptions)

	// Default interceptors.
	g.unaryInterceptors = append(g.unaryInterceptors, middleware.UnaryClientRetry())
	if g.prometheusOpts.Enabled() {
		metrics := grpc_prometheus.NewClientMetrics(
			grpc_prometheus.WithClientHandlingTimeHistogram(
				grpc_prometheus.WithHistogramBuckets(prometheusDefaultHistogramBuckets),
			),
		)
		g.unaryInterceptors = append(g.unaryInterceptors, grpc_selector.UnaryClientInterceptor(metrics.UnaryClientInterceptor(), middleware.AllButHealth))
		g.streamInterceptors = append(g.streamInterceptors, grpc_selector.StreamClientInterceptor(metrics.StreamClientInterceptor(), middleware.AllButHealth))
	}

	// Chain interceptors.
	if len(g.unaryInterceptors) > 0 {
		g.dialOptions = append(g.dialOptions, grpc.WithChainUnaryInterceptor(g.unaryInterceptors...))
	}
	if len(g.streamInterceptors) > 0 {
		g.dialOptions = append(g.dialOptions, grpc.WithChainStreamInterceptor(g.streamInterceptors...))
	}
	mux := runtime.NewServeMux(g.options...)
	endpoint := g.grpcOpts.Endpoint()
	for _, registerHandler := range g.registerHandlers {
		if err := registerHandler(ctx, mux, endpoint, g.dialOptions); err != nil {
			return fmt.Errorf("registering handler: %w", err)
		}
	}

	// Get the gateway options.
	g.rpcMethodToGatewayOptions, err = getMethodNameToGatewayOptions()
	if err != nil {
		return fmt.Errorf("getting gateway options: %w", err)
	}

	listener, err := g.listen()
	if err != nil {
		return err
	}
	g.httpServer.Handler = noIndex(allowCORS(mux))
	g.log.InfoContext(ctx, "serving")
	// Stopped before serving: a clean exit, like a stop during Serve.
	if err := g.httpServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("exited unexpectedly: %w", err)
	}
	return nil
}

// Stop closes the gateway server immediately. A no-op once stopped.
func (g *Gateway) Stop() error {
	if !g.lifecycle.Stop() {
		return nil
	}
	defer g.lifecycle.Done()
	g.log.Info("stopping")
	return g.httpServer.Close()
}

// GracefulStop stops the gateway server, waiting for in-flight requests up to the graceful stop
// timeout. A no-op once a stop has been requested.
func (g *Gateway) GracefulStop() error {
	if !g.lifecycle.GracefulStop() {
		return nil
	}
	defer g.lifecycle.Done()
	g.log.Info("gracefully stopping")
	duration := time.Duration(g.opts.GracefulStopTimeout) * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()
	if err := g.httpServer.Shutdown(ctx); err != nil {
		g.log.Warn("graceful shutdown failed, forcing", "error", err)
		return g.httpServer.Close()
	}
	return nil
}

// /////////////////////////////////////////////////////////////////////////////////////////
// //////////////////////////// VARIOUS GATEWAY OPTIONS BELOW //////////////////////////////
// /////////////////////////////////////////////////////////////////////////////////////////
func (g *Gateway) outgoingHeaderMatcher(key string) (string, bool) {
	if _, ok := g.allowedOutgoingHeaderSet[textproto.CanonicalMIMEHeaderKey(key)]; ok {
		return key, true
	}
	// Default: prefix with Grpc-Metadata- to prevent clashing with http internal headers.
	return runtime.MetadataHeaderPrefix + key, true
}

func (g *Gateway) incomingHeaderMatcher(key string) (string, bool) {
	// Fallback to the default matcher.
	replacement, ok := runtime.DefaultHeaderMatcher(key)
	if ok {
		return replacement, true
	}

	canonicalKey := textproto.CanonicalMIMEHeaderKey(key)
	if _, ok := g.allowedIncomingHeaderSet[canonicalKey]; ok {
		return canonicalKey, true
	}

	return "", false
}

// noIndex keeps search engines from indexing gRPC gateway endpoints.
func noIndex(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Robots-Tag", "noindex, nofollow, noarchive")
		h.ServeHTTP(w, r)
	})
}

// allowCORS allows Cross Origin Resource Sharing from any origin.
func allowCORS(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if origin := r.Header.Get("Origin"); origin != "" {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			if r.Method == "OPTIONS" && r.Header.Get("Access-Control-Request-Method") != "" {
				preflightHandler(w, r)
				return
			}
		}
		if allowCredentials := r.Header.Get("Access-Control-Allow-Credentials"); allowCredentials == "true" {
			w.Header().Set("Access-Control-Allow-Credentials", "true")
		}
		h.ServeHTTP(w, r)
	})
}

func (g *Gateway) gatewayOptionsMetadata(ctx context.Context, r *http.Request) metadata.MD {
	// Get the rpc method.
	rpcMethod, ok := runtime.RPCMethod(ctx)
	if !ok {
		return nil
	}

	// Get the gateway options.
	gatewayOptions, ok := g.rpcMethodToGatewayOptions[rpcMethod]
	if !ok {
		return nil
	}

	// Process the options.
	md := metadata.MD{}
	if gatewayOptions.GetRequireOriginalUrl() {
		scheme := r.Header.Get(HeaderXForwardedProto)
		if scheme == "" {
			scheme = "http"
			if r.TLS != nil {
				scheme = "https"
			}
		}
		host := r.Header.Get(HeaderXForwardedHost)
		if host == "" {
			host = r.Host
		}
		md.Set(HeaderXOriginalURL, scheme+"://"+host+r.URL.String())
	}
	if gatewayOptions.GetRequireRequestBody() && r.Body != nil {
		body, _ := io.ReadAll(r.Body)
		md.Set(HeaderXRequestBody, string(body))
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	return md
}

func preflightHandler(w http.ResponseWriter, r *http.Request) {
	// Allow whatever headers the client is requesting
	if requestHeaders := r.Header.Get("Access-Control-Request-Headers"); requestHeaders != "" {
		w.Header().Set("Access-Control-Allow-Headers", requestHeaders)
	}

	methods := []string{"GET", "HEAD", "POST", "PUT", "DELETE", "PATCH"}
	w.Header().Set("Access-Control-Allow-Methods", strings.Join(methods, ","))
	w.Header().Set("Access-Control-Allow-Credentials", "true")
}

var grpcGatewayMarshalerOptions = &runtime.JSONPb{
	MarshalOptions:   pbutil.JsonMarshalOptions,
	UnmarshalOptions: pbutil.JsonUnmarshalOptions,
}

var grpcGatewayMarshalerCamelCaseOptions = &runtime.JSONPb{
	MarshalOptions:   pbutil.JsonCamelCaseMarshalOptions,
	UnmarshalOptions: pbutil.JsonUnmarshalOptions,
}

// withSecurityOptions hardens the ServeMux: X-HTTP-Method-Override on a form POST would otherwise
// rewrite the request's method (CVE-2026-37236), so a POST could reach a DELETE or PATCH handler.
func withSecurityOptions() []runtime.ServeMuxOption {
	return []runtime.ServeMuxOption{
		runtime.WithDisableHTTPMethodOverride(),
	}
}

// routingErrorHandler answers a path called with the wrong method 405: grpc-gateway maps it to Unimplemented, a 501,
// which counts a client's error as the server's.
func routingErrorHandler(
	ctx context.Context, mux *runtime.ServeMux, marshaler runtime.Marshaler, w http.ResponseWriter, r *http.Request, httpStatus int,
) {
	if httpStatus != http.StatusMethodNotAllowed {
		runtime.DefaultRoutingErrorHandler(ctx, mux, marshaler, w, r, httpStatus)
		return
	}
	err := &runtime.HTTPStatusError{
		HTTPStatus: httpStatus,
		// Not Errorf: its stack trace would reach the caller.
		Err: status.ErrorProto(&spb.Status{Code: int32(codes.Unimplemented), Message: http.StatusText(httpStatus)}),
	}
	runtime.HTTPError(ctx, mux, marshaler, w, r, err)
}

func withCustomMarshalers() []runtime.ServeMuxOption {
	return []runtime.ServeMuxOption{
		runtime.WithMarshalerOption(runtime.MIMEWildcard, &runtime.HTTPBodyMarshaler{
			Marshaler: grpcGatewayMarshalerOptions,
		}),
		runtime.WithMarshalerOption("application/json+camel", &runtime.HTTPBodyMarshaler{
			Marshaler: grpcGatewayMarshalerCamelCaseOptions,
		}),
		runtime.WithMarshalerOption("application/x-www-form-urlencoded", &runtime.HTTPBodyMarshaler{
			Marshaler: &urlEncodedMarshaler{},
		}),
		runtime.WithMarshalerOption("application/raw-webhook", &runtime.HTTPBodyMarshaler{
			Marshaler: &rawJSONPb{grpcGatewayMarshalerOptions},
		}),
	}
}

// /////////////  FORWARD RESPONSE OPTIONS //////////////
const (
	HTTPHeaderLocation     = "Location"
	HTTPHeaderCacheControl = "Cache-Control"
)

var (
	httpHeaderSet = map[string]struct{}{
		HTTPHeaderLocation:     {},
		HTTPHeaderCacheControl: {},
	}
)

func SetHTTPHeader(ctx context.Context, key, value string) error {
	md := metadata.MD{}
	md.Append(key, value)
	return grpc.SetHeader(ctx, md)
}

func forwardResponseOptionHTTPHeadersForwarder(ctx context.Context, w http.ResponseWriter, resp proto.Message) error {
	headers := w.Header()
	for key := range httpHeaderSet {
		if values, ok := headers[runtime.MetadataHeaderPrefix+key]; ok {
			headers.Set(key, values[0])
		}
	}
	// WriteHeader freezes the headers: redirect only once every header is copied.
	if _, ok := headers[runtime.MetadataHeaderPrefix+HTTPHeaderLocation]; ok {
		w.WriteHeader(http.StatusFound)
	}
	return nil
}

func httpMethodMetadata(_ context.Context, r *http.Request) metadata.MD {
	return metadata.Pairs(HeaderXHTTPMethod, r.Method)
}

// /////////////  WEBHOOK UNMARSHALER //////////////
var typeOfBytes = reflect.TypeOf([]byte(nil))

type rawJSONPb struct {
	*runtime.JSONPb
}

func (*rawJSONPb) NewDecoder(r io.Reader) runtime.Decoder {
	return runtime.DecoderFunc(func(v any) error {
		rawData, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		rv := reflect.ValueOf(v)

		if rv.Kind() != reflect.Ptr {
			return fmt.Errorf("%T is not a pointer", v)
		}

		rv = rv.Elem()
		if rv.Type() != typeOfBytes {
			return fmt.Errorf("Type must be []byte but got %T", v)
		}

		rv.Set(reflect.ValueOf(rawData))
		return nil
	})
}
