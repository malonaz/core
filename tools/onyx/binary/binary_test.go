package binary

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/tools/onyx/manifest"
)

func load(t *testing.T, filename string) (*Binary, error) {
	t.Helper()
	m, err := manifest.LoadMain("tools/onyx/binary/testdata/"+filename, "")
	require.NoError(t, err)
	return Load(m, "example.com/repo")
}

func names(servers []*Server) []string {
	out := make([]string, len(servers))
	for i, server := range servers {
		out[i] = server.GetName()
	}
	return out
}

func TestLoad(t *testing.T) {
	b, err := load(t, "main.yaml")
	require.NoError(t, err)

	// b-service is dialed by a-service, so it starts first; the rest keep manifest order.
	require.Equal(t, []string{"b-service", "a-service", "a-processor", "d-processor", "d-http", "web"}, names(b.Servers))

	// One a-service instance is shared by the grpc server and the processor.
	require.Len(t, b.Services, 4)
	require.Equal(t, []string{"a-service", "a-processor"}, names(b.Services[0].Servers))

	require.Len(t, b.GRPCClients, 3)
	inProcess, remote, processorOnly := b.GRPCClients[0], b.GRPCClients[1], b.GRPCClients[2]
	require.Equal(t, "b-service", inProcess.Name)
	require.Equal(t, "b-service", inProcess.Server.GetName())
	require.Equal(t, "b-service", inProcess.Service.GetName())
	require.Equal(t, "c-service", remote.Name)
	require.Nil(t, remote.Server)
	require.Equal(t, "a-service", processorOnly.Name)

	source, err := Generate(b)
	require.NoError(t, err)
	// h-service asks to stop before the servers: with the processor, ahead of the servers' graceful stops.
	require.Contains(t, string(source), "hServiceStop := sync.OnceFunc(hServiceCleanup)")
	require.Contains(t, string(source), "lifecycle.CloseAll(dProcessorStop, hServiceStop)")
	golden := "tools/onyx/binary/testdata/main.golden"
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(golden, source, 0o644))
	}
	expected, err := os.ReadFile(golden)
	require.NoError(t, err)
	require.Equal(t, string(expected), string(source))
}

func TestGenerateProcessorOnly(t *testing.T) {
	// Nothing listens, so runServer would be declared and not used.
	b, err := load(t, "processor_only.yaml")
	require.NoError(t, err)
	source, err := Generate(b)
	require.NoError(t, err)
	require.NotContains(t, string(source), "runServer")
	require.Contains(t, string(source), "dProcessorCleanup, err := dProcessor.Start(ctx, nil)")
}

func TestGenerateNats(t *testing.T) {
	// The nats client verifies TLS servers with the binary's certs, as its gRPC connections do.
	b, err := load(t, "nats.yaml")
	require.NoError(t, err)
	source, err := Generate(b)
	require.NoError(t, err)
	require.Contains(t, string(source), "natsClient, err := nats.NewClient(opts.Nats, opts.Certs)")
}

func TestGenerateCerts(t *testing.T) {
	// A certs dependency is the binary's own certs opts.
	b, err := load(t, "certs.yaml")
	require.NoError(t, err)
	source, err := Generate(b)
	require.NoError(t, err)
	require.Contains(t, string(source), "jprocessor.New(opts.JProcessor, opts.Certs)")
}

func TestGenerateHTTPOnly(t *testing.T) {
	// No gRPC server or client: core's grpc package would be imported and not used.
	b, err := load(t, "http_only.yaml")
	require.NoError(t, err)
	source, err := Generate(b)
	require.NoError(t, err)
	require.NotContains(t, string(source), `"github.com/malonaz/core/go/grpc"`)
	require.Contains(t, string(source), "IHttpHTTP *http.Opts")
}

func TestGenerateDeployment(t *testing.T) {
	// A ServiceManifest's deployment is the http_only binary serving that service.
	m, err := manifest.LoadMain("tools/onyx/binary/testdata/i_deployment.yaml", "//i/i_service:manifest")
	require.NoError(t, err)
	b, err := Load(m, "example.com/repo")
	require.NoError(t, err)
	source, err := Generate(b)
	require.NoError(t, err)

	expected, err := load(t, "http_only.yaml")
	require.NoError(t, err)
	expectedSource, err := Generate(expected)
	require.NoError(t, err)
	require.Equal(t, string(expectedSource), string(source))
}

func TestLoadRejectsMainWithoutServiceManifest(t *testing.T) {
	_, err := manifest.LoadMain("tools/onyx/binary/testdata/http_no_service.yaml", "")
	require.ErrorContains(t, err, "servers[0].http.services: must contain at least 1 item")
}

func TestLoadRejectsNeitherManifest(t *testing.T) {
	// A file that is neither reports why it is no MainManifest.
	_, err := manifest.LoadMain("tools/onyx/binary/testdata/neither.yaml", "//i/i_service:manifest")
	require.ErrorContains(t, err, `unknown field "codegen"`)
}

func TestLoadRejectsServiceWithoutDeployment(t *testing.T) {
	_, err := manifest.LoadMain("tools/onyx/binary/testdata/i_service.yaml", "//i/i_service:manifest")
	require.ErrorContains(t, err, "service i-service has no deployment")
}

func TestLoadRejectsServiceCycle(t *testing.T) {
	_, err := load(t, "cyclic.yaml")
	require.ErrorContains(t, err, "services depend on each other: a-service -> b-service -> a-service")
}

func TestLoadRejectsIdentifierCollision(t *testing.T) {
	// A server named c-service claims opts.CServiceGRPC, as does the remote c-service client.
	_, err := load(t, "collision.yaml")
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "opts.CServiceGRPC"), err.Error())
}

func TestLoadRejectsSameNameClients(t *testing.T) {
	// Two c-service clients on different protos would both be cServiceClient.
	_, err := load(t, "same_name_clients.yaml")
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "cServiceClient"), err.Error())
}

func TestLoadNamedClient(t *testing.T) {
	// Naming one of them tells the two apart.
	b, err := load(t, "named_clients.yaml")
	require.NoError(t, err)
	require.Len(t, b.GRPCClients, 2)
	require.Equal(t, "c-service", b.GRPCClients[0].Name)
	require.Equal(t, "c2-service", b.GRPCClients[1].Name)
	require.Equal(t, "CService", b.GRPCClients[1].GoName)
}

// A proxy serving b-service forwards to another deployment of it: its client dials the flags, not itself.
func TestLoadRemoteClient(t *testing.T) {
	b, err := load(t, "remote.yaml")
	require.NoError(t, err)
	require.Len(t, b.GRPCClients, 1)
	require.Nil(t, b.GRPCClients[0].Server)
	require.Nil(t, b.GRPCClients[0].Service)
	source, err := Generate(b)
	require.NoError(t, err)
	require.Contains(t, string(source), "BServiceGRPC *grpc.ClientOpts")
	require.Contains(t, string(source), "connect(opts.BServiceGRPC)")
}

func TestLoadRejectsRemoteMismatch(t *testing.T) {
	_, err := load(t, "remote_mismatch.yaml")
	require.ErrorContains(t, err, "grpc_client b-service is remote in one manifest and not in another")
}

func TestLoadLongrunning(t *testing.T) {
	b, err := load(t, "lro.yaml")
	require.NoError(t, err)
	server := b.Servers[0]
	// A gateway method's jobs are the proxied method's.
	require.Equal(t, []string{"/test.lro.v1.LroService/Import", "/test.other.v1.OtherService/Import"}, server.LongrunningMethods)
	require.Equal(t, "scheduler-service", server.SchedulerClient.Name)
	source, err := Generate(b)
	require.NoError(t, err)
	require.Contains(t, string(source), "longrunningpb.RegisterOperationsServer(server.Raw, longrunning.NewServer(schedulerServiceClient, []string{")
	// lro-client asked for lro-service's operations: the Operations client shares its connection.
	require.Contains(t, string(source), "lroServiceOperationsClient := longrunningpb.NewOperationsClient(lroServiceConnection.Get())")
	require.Contains(t, string(source), "lroclient.New(opts.LroClient, lroServiceClient, lroServiceOperationsClient)")
}

func TestLoadRejectsOperationsWithoutLongrunning(t *testing.T) {
	_, err := load(t, "lro_c_client.yaml")
	require.ErrorContains(t, err, "asks for operations but test.c.v1.CService has no method returning google.longrunning.Operation")
}

func TestLoadLongrunningGateway(t *testing.T) {
	b, err := load(t, "lro_gateway.yaml")
	require.NoError(t, err)
	gateway := b.Servers[1]
	require.Equal(t, "lro-gateway", gateway.GetName())
	// The gateway proxies lro-service's method and reads its operations through the binary's
	// scheduler client, which only lro-service declares.
	require.Equal(t, []string{"/test.lro.v1.LroService/Import"}, gateway.LongrunningMethods)
	require.Equal(t, "scheduler-service", gateway.SchedulerClient.Name)
}

func TestLoadRejectsLongrunningWithoutScheduler(t *testing.T) {
	_, err := load(t, "lro_unscheduled.yaml")
	require.ErrorContains(t, err, "no service of the binary has a grpc_client on malonaz.scheduler.scheduler_service.v1.SchedulerService")
}

// A binary on go/authentication/v2: one interceptor built before anything dials, the account serving each gRPC
// service named before any server serves, and As handed to every service's Start.
func TestGenerateAuthentication(t *testing.T) {
	b, err := load(t, "authentication.yaml")
	require.NoError(t, err)
	source, err := Generate(b)
	require.NoError(t, err)
	golden := "tools/onyx/binary/testdata/authentication.golden"
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(golden, source, 0o644))
	}
	expected, err := os.ReadFile(golden)
	require.NoError(t, err)
	require.Equal(t, string(expected), string(source))

	main := string(source)
	require.Contains(t, main, `Authentication *authentication.Opts `+"`"+`group:"Authentication" namespace:"authentication" env-namespace:"AUTHENTICATION"`+"`")
	construct := strings.Index(main, "authentication.NewInterceptor(ctx, opts.Authentication)")
	firstConnect := strings.Index(main, ":= connect(")
	firstListen := strings.Index(main, ".Listen(ctx)")
	require.True(t, construct >= 0 && construct < firstConnect, "the interceptor is built before anything dials")
	for _, serve := range []string{
		`authenticationInterceptor.Serve("a-service", aservicepb.AService_ServiceDesc.ServiceName)`,
		`authenticationInterceptor.Serve("b-service", bservicepb.BService_ServiceDesc.ServiceName)`,
		`authenticationInterceptor.Serve("lro-service", lroservicepb.LroService_ServiceDesc.ServiceName)`,
		`authenticationInterceptor.Serve("scheduler-service", schedulerservicepb.SchedulerService_ServiceDesc.ServiceName)`,
		`authenticationInterceptor.Serve("scheduler-service", longrunningpb.Operations_ServiceDesc.ServiceName)`,
	} {
		index := strings.Index(main, serve)
		require.True(t, index >= 0 && index < firstListen, "%s, before any server listens", serve)
	}
	// Clients are dialed as in a binary without it: the context of each call, not its connection, carries the session.
	require.Contains(t, main, "connect(opts.BServiceGRPC.ClientOpts())")
	require.Contains(t, main, "connect(opts.CServiceGRPC)")
	require.NotContains(t, main, "WithOptions(")
	for _, service := range []string{"aService", "bService", "lroService", "schedulerService", "dProcessor", "hService"} {
		require.Contains(t, main, service+"WithServiceAccount, err := authenticationInterceptor.As(")
		require.Contains(t, main, service+".Start(ctx, "+service+"WithServiceAccount)")
	}
	require.Equal(t, 4, strings.Count(main, "authenticationInterceptor.Unary(),"))
	require.Equal(t, 4, strings.Count(main, "authenticationInterceptor.Stream(),"))
}

// With the scheduler remote, a server's Operations reads its jobs as the service that created them.
func TestGenerateAuthenticationRemoteScheduler(t *testing.T) {
	b, err := load(t, "authentication_remote_scheduler.yaml")
	require.NoError(t, err)
	source, err := Generate(b)
	require.NoError(t, err)
	require.Contains(t, string(source), `authenticationInterceptor.Serve("remote-service", longrunningpb.Operations_ServiceDesc.ServiceName)`)
}

// With the scheduler remote, Operations reads jobs as one account: it must be the one service that created them.
func TestLoadRejectsAmbiguousOperationsAccount(t *testing.T) {
	_, err := load(t, "authentication_remote_scheduler_shared.yaml")
	require.ErrorContains(t, err, "server remote-service exposes long-running methods of remote-service and other-remote-service, but the scheduler is remote")
	_, err = load(t, "authentication_remote_scheduler_proxied.yaml")
	require.ErrorContains(t, err, "server lro-service exposes /test.other.v1.OtherService/Import through lro-service, but the scheduler is remote")
}

func TestLoadRejectsServerWithoutAuthentication(t *testing.T) {
	_, err := load(t, "authentication_partial.yaml")
	require.ErrorContains(t, err, "server b-service does not list INTERCEPTOR_AUTHENTICATION, which every gRPC server of the binary must")
}

// The rate limit interceptor is on the servers listing it only, at its position, over the RateLimitService client the
// binary serves in-process: found by its full name whatever the label of its proto, and started first.
func TestGenerateRateLimit(t *testing.T) {
	b, err := load(t, "rate_limit.yaml")
	require.NoError(t, err)
	// external's interceptor dials rate-limit-service, whose own listing of it is a self edge.
	require.Equal(t, []string{"rate-limit-service", "external", "scheduler-service"}, names(b.Servers))
	require.Equal(t, "rate-limit-service", b.RateLimit.Server.GetName())
	require.Equal(t, "rate-limit-service", b.RateLimit.Service.GetName())
	require.Len(t, b.GRPCClients, 2)
	source, err := Generate(b)
	require.NoError(t, err)
	golden := "tools/onyx/binary/testdata/rate_limit.golden"
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(golden, source, 0o644))
	}
	expected, err := os.ReadFile(golden)
	require.NoError(t, err)
	require.Equal(t, string(expected), string(source))

	main := string(source)
	require.Contains(t, main, `RateLimit      *ratelimit.Opts      `+"`"+`group:"Rate Limit" namespace:"rate-limit" env-namespace:"RATE_LIMIT"`+"`")
	require.NotContains(t, main, "RateLimitServiceGRPC *grpc.ClientOpts")
	connect := strings.Index(main, "rateLimitServiceConnection, err := connect(opts.RateLimitServiceGRPC.ClientOpts())")
	construct := strings.Index(main, "rateLimitInterceptor, err := ratelimit.NewInterceptor(opts.RateLimit, rateLimitServiceClient)")
	firstListen := strings.Index(main, ".Listen(ctx)")
	require.True(t, connect >= 0 && connect < construct && construct < firstListen, "built over its client, before any server listens")
	require.Equal(t, 2, strings.Count(main, "authenticationInterceptor.Unary(),\n\t\t\trateLimitInterceptor.Unary(),\n"))
	require.Equal(t, 2, strings.Count(main, "rateLimitInterceptor.Stream(),"))
	// It fails open: the RateLimitService is no part of any server's health.
	require.Contains(t, main, "externalGRPCServer.GetHealthServer().RegisterService(bservicepb.BService_ServiceDesc.ServiceName)\n")
}

// With the RateLimitService outside the binary, the interceptor dials its flags, on the client a service declares.
func TestGenerateRateLimitRemote(t *testing.T) {
	b, err := load(t, "rate_limit_remote.yaml")
	require.NoError(t, err)
	require.Len(t, b.GRPCClients, 2)
	require.Same(t, b.GRPCClients[1], b.RateLimit)
	require.Nil(t, b.RateLimit.Server)
	require.Nil(t, b.Servers[1].RateLimitClient)
	source, err := Generate(b)
	require.NoError(t, err)
	main := string(source)
	require.Contains(t, main, `RateLimitServiceGRPC *grpc.ClientOpts `+"`"+`group:"Rate Limit Service GRPC (Client)" namespace:"rate-limit-service-grpc" env-namespace:"RATE_LIMIT_SERVICE_GRPC"`+"`")
	require.Equal(t, 1, strings.Count(main, "connect(opts.RateLimitServiceGRPC)"))
	require.Contains(t, main, "ratelimit.NewInterceptor(opts.RateLimit, rateLimitServiceClient)")
	require.Contains(t, main, "limitedprocessor.New(opts.LimitedProcessor, rateLimitServiceClient)")
}

// The authentication interceptor exchanges delegated tokens through the TokenService the binary serves, found by its
// full name whatever the label of its proto, without ordering the servers: it is called only once a delegated call is sent.
func TestGenerateDelegation(t *testing.T) {
	b, err := load(t, "delegation.yaml")
	require.NoError(t, err)
	require.Equal(t, []string{"external", "token-service"}, names(b.Servers))
	require.Equal(t, "token-service", b.TokenService.Server.GetName())
	require.Equal(t, "token-service", b.TokenService.Service.GetName())
	source, err := Generate(b)
	require.NoError(t, err)
	main := string(source)
	require.NotContains(t, main, "TokenServiceGRPC *grpc.ClientOpts")
	connect := strings.Index(main, "tokenServiceConnection, err := connect(opts.TokenServiceGRPC.ClientOpts())")
	exchange := strings.Index(main, "authenticationInterceptor.ExchangeThrough(tokenServiceClient)")
	firstListen := strings.Index(main, ".Listen(ctx)")
	require.True(t, connect >= 0 && connect < exchange && exchange < firstListen, "given its client before any server listens")
}

// With the TokenService outside the binary, the interceptor exchanges through the client a service declares.
func TestGenerateDelegationRemote(t *testing.T) {
	b, err := load(t, "delegation_remote.yaml")
	require.NoError(t, err)
	require.Len(t, b.GRPCClients, 2)
	require.Same(t, b.GRPCClients[1], b.TokenService)
	require.Nil(t, b.TokenService.Server)
	source, err := Generate(b)
	require.NoError(t, err)
	main := string(source)
	require.Equal(t, 1, strings.Count(main, "connect(opts.TokenServiceGRPC)"))
	require.Contains(t, main, "authenticationInterceptor.ExchangeThrough(tokenServiceClient)")
}

// A binary neither serving nor calling the TokenService gives the interceptor none: delegated calls fail, saying so.
func TestGenerateWithoutDelegation(t *testing.T) {
	b, err := load(t, "authentication.yaml")
	require.NoError(t, err)
	require.Nil(t, b.TokenService)
	source, err := Generate(b)
	require.NoError(t, err)
	require.NotContains(t, string(source), "ExchangeThrough")
}

// The authentication interceptor reads the revocations of the RevocationService the binary serves, as the account of the
// service serving it: named before any server listens, first read once all do, and before the binary is ready.
func TestGenerateRevocation(t *testing.T) {
	b, err := load(t, "revocation.yaml")
	require.NoError(t, err)
	require.Equal(t, []string{"external", "revocation-service"}, names(b.Servers))
	require.Equal(t, "revocation-service", b.RevocationService.Server.GetName())
	source, err := Generate(b)
	require.NoError(t, err)
	main := string(source)
	revoke := strings.Index(main, `authenticationInterceptor.RevokeThrough(revocationServiceClient, "host-revocation-service")`)
	firstListen := strings.Index(main, ".Listen(ctx)")
	lastListen := strings.LastIndex(main, ".Listen(ctx)")
	watch := strings.Index(main, "authenticationInterceptor.WatchRevocations(ctx)")
	ready := strings.Index(main, "healthServer.MarkReady()")
	require.True(t, revoke >= 0 && revoke < firstListen, "named before any server listens")
	require.True(t, lastListen < watch && watch < ready, "read once every server listens, before the binary is ready")
}

// A binary that does not serve the RevocationService leaves tokens to expire.
func TestGenerateWithoutRevocation(t *testing.T) {
	b, err := load(t, "delegation.yaml")
	require.NoError(t, err)
	require.Nil(t, b.RevocationService)
	source, err := Generate(b)
	require.NoError(t, err)
	require.NotContains(t, string(source), "Revocation")
}

func TestLoadRejectsRateLimitWithoutAuthentication(t *testing.T) {
	const message = "server external lists INTERCEPTOR_RATE_LIMIT without INTERCEPTOR_AUTHENTICATION before it, whose session it reads"
	_, err := load(t, "rate_limit_unauthenticated.yaml")
	require.ErrorContains(t, err, message)
	_, err = load(t, "rate_limit_misordered.yaml")
	require.ErrorContains(t, err, message)
}

// An interceptor's in-process dial orders servers as a service's does, cycles included.
func TestLoadRejectsRateLimitServerCycle(t *testing.T) {
	_, err := load(t, "rate_limit_cycle.yaml")
	require.ErrorContains(t, err, "servers depend on each other: external -> rate-limit-service -> external")
}
