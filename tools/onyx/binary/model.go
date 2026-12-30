// Package binary generates the main package of a MainManifest: the flags, dependency wiring and
// server lifecycle of every service it hosts.
package binary

import (
	"fmt"
	"slices"
	"strings"

	onyxpb "github.com/malonaz/core/genproto/onyx/v1"
	"github.com/malonaz/core/tools/onyx/gen"
	"github.com/malonaz/core/tools/onyx/manifest"
)

// Binary is a MainManifest resolved against the ServiceManifests it names.
type Binary struct {
	Name  string
	Setup bool
	// Root import path of the repository's Go packages.
	GoImportPath string
	// In start order: a server after every server it dials in-process.
	Servers []*Server
	// What the servers bind, in manifest order.
	Listeners []*manifest.Listener
	// Distinct service manifests, in manifest order.
	Services []*Service
	// Distinct gRPC dependencies, in manifest order.
	GRPCClients []*GRPCClient
	// Distinct databases, in manifest order.
	Databases []*Database
	// Distinct generated stores, in manifest order.
	Stores []*Store
	// Distinct plain components, in manifest order.
	Components []*Component
	// Whether the binary runs go/authentication/v2's interceptor, then on every gRPC server.
	Authentication bool
	// The RateLimitService client of go/ratelimit's interceptor, set when a gRPC server lists it.
	RateLimit *GRPCClient
	// The TokenService client the authentication interceptor exchanges delegated tokens through, set when the binary
	// serves the TokenService or a service declares a client of it.
	TokenService *GRPCClient
	// The RevocationService client the authentication interceptor reads revocations through, set when the binary
	// serves the RevocationService.
	RevocationService *GRPCClient
	Nats              bool
}

// Server is one server of the binary.
type Server struct {
	*onyxpb.Server
	// Services registered on it; a processor's is the one it runs.
	Services []*Service
	// gRPC registrations, for grpc servers.
	GRPC []*Registration
	// The job methods of the long-running methods (AIP-151) the registrations expose, which the
	// server serves as google.longrunning.Operations; SchedulerClient is the binary's scheduler
	// client they are read through, and is set exactly when there are any.
	LongrunningMethods []string
	SchedulerClient    *GRPCClient
	// The account its google.longrunning.Operations carries calls to the scheduler as, with authentication.
	OperationsAccount string
	// The binary's RateLimitService client, set exactly when it lists INTERCEPTOR_RATE_LIMIT.
	RateLimitClient *GRPCClient
}

// grpcClients are the gRPC clients its services and interceptors call.
func (s *Server) grpcClients() []*GRPCClient {
	var clients []*GRPCClient
	for _, service := range s.Services {
		for _, dep := range service.Dependencies {
			if dep.GRPCClient != nil {
				clients = append(clients, dep.GRPCClient)
			}
		}
	}
	if s.RateLimitClient != nil {
		clients = append(clients, s.RateLimitClient)
	}
	return clients
}

// Registration is a gRPC service registered on a grpc server.
type Registration struct {
	*onyxpb.Server_Grpc_Service
	Service *Service
	GRPC    *manifest.GRPCService
}

// Service is a distinct ServiceManifest of the binary.
type Service struct {
	*onyxpb.ServiceManifest
	// The manifest label, which identifies it.
	Label manifest.Label
	// The Go package implementing it.
	Target manifest.Label
	// Constructor arguments, in order.
	Dependencies []*Dependency
	// Servers registering it, in manifest order; the first one instantiates it.
	Servers []*Server
}

// IsProcessor reports whether the service is only run by processor servers: it pulls work and
// serves nothing, so it can be stopped ahead of the servers.
func (s *Service) IsProcessor() bool {
	for _, server := range s.Servers {
		if server.GetProcessor() == nil {
			return false
		}
	}
	return true
}

// StopsBeforeServers reports whether the service stops in the graceful chain ahead of every
// server: a processor, or a service whose manifest asks to.
func (s *Service) StopsBeforeServers() bool {
	return s.GetStopBeforeServers() || s.IsProcessor()
}

// Dependency is one resolved constructor argument.
type Dependency struct {
	GRPCClient *GRPCClient
	// The client's Operations client is passed too, right after it.
	Operations bool
	Store      *Store
	Database   *Database
	Component  *Component
	Nats       bool
	Certs      bool
}

// GRPCClient is a distinct gRPC dependency of the binary, identified by its service's full name and its own name.
type GRPCClient struct {
	*manifest.GRPCService
	// The server of this binary serving it, else nil: the client is remote.
	Server *Server
	// Declared remote: dialled through its flags even when this binary serves it.
	remote bool
	// The service of this binary implementing it, else nil.
	Service *Service
	// A service asked for its Operations client: the google.longrunning.Operations of the server
	// serving it, on the same connection.
	Operations bool
}

// Database is a distinct postgres database.
type Database struct {
	Name string
}

// Store is a distinct generated store.
type Store struct {
	Name     string
	Target   manifest.Label
	Database *Database
}

// Component is a distinct plain Go component.
type Component struct {
	Name   string
	Target manifest.Label
}

// Load resolves the manifest and every manifest it references.
func Load(m *onyxpb.MainManifest, goImportPath string) (*Binary, error) {
	l := &loader{
		goImportPath: goImportPath,
		binary:       &Binary{Name: m.GetName(), Setup: m.GetSetup(), GoImportPath: goImportPath},
		services:     map[string]*Service{},
		grpcClients:  map[string]*GRPCClient{},
		databases:    map[string]*Database{},
		stores:       map[string]*Store{},
		components:   map[string]*Component{},
	}
	return l.load(m)
}

type loader struct {
	goImportPath string
	binary       *Binary
	services     map[string]*Service // by manifest label
	grpcClients  map[string]*GRPCClient
	databases    map[string]*Database
	stores       map[string]*Store
	components   map[string]*Component
}

func (l *loader) load(m *onyxpb.MainManifest) (*Binary, error) {
	listeners, err := manifest.Listeners(m.GetServers())
	if err != nil {
		return nil, err
	}
	l.binary.Listeners = listeners

	// Which server serves which gRPC service, by full name: the first one wins.
	served := map[string]*Server{}
	var servers []*Server
	for _, s := range m.GetServers() {
		server := &Server{Server: s}
		servers = append(servers, server)
		grpc := s.GetGrpc()
		if grpc == nil {
			continue
		}
		if slices.Contains(grpc.GetInterceptors(), onyxpb.Interceptor_INTERCEPTOR_AUTHENTICATION) {
			l.binary.Authentication = true
		}
		if err := checkRateLimitAfterAuthentication(s); err != nil {
			return nil, err
		}
		for _, svc := range grpc.GetServices() {
			proto, err := manifest.ParseLabel(svc.GetProto())
			if err != nil {
				return nil, fmt.Errorf("server %s: %w", s.GetName(), err)
			}
			resolved, err := manifest.ResolveGRPCService(proto, svc.GetService(), l.goImportPath)
			if err != nil {
				return nil, fmt.Errorf("server %s: %w", s.GetName(), err)
			}
			server.GRPC = append(server.GRPC, &Registration{Server_Grpc_Service: svc, GRPC: resolved})
			if _, ok := served[resolved.FullName]; !ok {
				served[resolved.FullName] = server
			}
		}
	}

	if l.binary.Authentication {
		if err := checkAuthenticationOnEveryServer(m.GetServers()); err != nil {
			return nil, err
		}
	}

	for _, server := range servers {
		var manifests []struct {
			label        string
			registration *Registration
		}
		switch kind := server.GetKind().(type) {
		case *onyxpb.Server_Grpc_:
			for _, registration := range server.GRPC {
				manifests = append(manifests, struct {
					label        string
					registration *Registration
				}{registration.GetManifest(), registration})
			}
		case *onyxpb.Server_Http_:
			for _, svc := range kind.Http.GetServices() {
				manifests = append(manifests, struct {
					label        string
					registration *Registration
				}{svc.GetManifest(), nil})
			}
		case *onyxpb.Server_Processor_:
			manifests = append(manifests, struct {
				label        string
				registration *Registration
			}{kind.Processor.GetManifest(), nil})
		case *onyxpb.Server_GrpcWebProxy_:
		default:
			return nil, fmt.Errorf("server %s: unknown kind %T", server.GetName(), kind)
		}
		for _, entry := range manifests {
			service, err := l.service(entry.label, served)
			if err != nil {
				return nil, fmt.Errorf("server %s: %w", server.GetName(), err)
			}
			if !slices.Contains(server.Services, service) {
				server.Services = append(server.Services, service)
				service.Servers = append(service.Servers, server)
			}
			if entry.registration != nil {
				entry.registration.Service = service
			}
		}
	}
	l.resolveRateLimit(servers, served)
	if l.binary.Authentication {
		l.binary.TokenService = l.tokenServiceClient(served)
		l.binary.RevocationService = l.revocationServiceClient(served)
	}
	if err := l.resolveLongrunning(servers); err != nil {
		return nil, err
	}

	// A gRPC dependency served in this binary is implemented by the service registering it.
	for _, client := range l.binary.GRPCClients {
		if client.Server == nil {
			continue
		}
		for _, registration := range client.Server.GRPC {
			if registration.GRPC.FullName == client.FullName {
				client.Service = registration.Service
			}
		}
	}
	if l.binary.Authentication {
		if err := resolveOperationsAccounts(servers); err != nil {
			return nil, err
		}
	}
	if err := l.checkServiceCycles(); err != nil {
		return nil, err
	}
	ordered, err := orderServers(servers)
	if err != nil {
		return nil, err
	}
	l.binary.Servers = ordered
	if err := l.checkIdentifiers(); err != nil {
		return nil, err
	}
	return l.binary, nil
}

// schedulerServiceFullName is the scheduler running long-running operations.
const schedulerServiceFullName = "malonaz.scheduler.scheduler_service.v1.SchedulerService"

// rateLimitService is what go/ratelimit's interceptor calls. It is core's own, so it is known by its full name
// rather than by the label a host gives its proto library.
var rateLimitService = manifest.GRPCService{
	Name:         "rate-limit-service",
	GoName:       "RateLimitService",
	FullName:     "malonaz.ratelimit.ratelimit_service.v1.RateLimitService",
	GoImportPath: "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1",
}

// resolveRateLimit gives the servers listing the rate limit interceptor the binary's RateLimitService client: the
// first grpc_client on it a service declares, else its own, in-process when the binary serves the service.
func (l *loader) resolveRateLimit(servers []*Server, served map[string]*Server) {
	for _, server := range servers {
		if !slices.Contains(server.GetGrpc().GetInterceptors(), onyxpb.Interceptor_INTERCEPTOR_RATE_LIMIT) {
			continue
		}
		if l.binary.RateLimit == nil {
			l.binary.RateLimit = l.rateLimitClient(served)
		}
		server.RateLimitClient = l.binary.RateLimit
	}
}

func (l *loader) rateLimitClient(served map[string]*Server) *GRPCClient {
	for _, client := range l.binary.GRPCClients {
		if client.FullName == rateLimitService.FullName {
			return client
		}
	}
	grpc := rateLimitService
	return l.grpcClient(&grpc, false, served)
}

// tokenService is what go/authentication/v2's interceptor exchanges delegated tokens through, core's own as well.
var tokenService = manifest.GRPCService{
	Name:         "token-service",
	GoName:       "TokenService",
	FullName:     "malonaz.authentication.v2.TokenService",
	GoImportPath: "github.com/malonaz/core/genproto/authentication/v2",
}

// tokenServiceClient returns the TokenService client of the authentication interceptor: the first grpc_client on it a
// service declares, else its own when the binary serves it, else none. It orders no server: the interceptor runs on
// every server, the TokenService's own included, and calls it only once a delegated call is sent.
func (l *loader) tokenServiceClient(served map[string]*Server) *GRPCClient {
	for _, client := range l.binary.GRPCClients {
		if client.FullName == tokenService.FullName {
			return client
		}
	}
	if served[tokenService.FullName] == nil {
		return nil
	}
	grpc := tokenService
	return l.grpcClient(&grpc, false, served)
}

// revocationService is what go/authentication/v2's interceptor reads revocations through, core's own as well.
var revocationService = manifest.GRPCService{
	Name:         "revocation-service",
	GoName:       "RevocationService",
	FullName:     "malonaz.authentication.revocation.revocation_service.v1.RevocationService",
	GoImportPath: "github.com/malonaz/core/genproto/authentication/revocation/revocation_service/v1",
}

// revocationServiceClient returns the RevocationService client of the authentication interceptor when the binary serves
// it, else none: the interceptor reads it as the account of the service itself. It orders no server, as it is first
// called once every server is bound.
func (l *loader) revocationServiceClient(served map[string]*Server) *GRPCClient {
	if served[revocationService.FullName] == nil {
		return nil
	}
	for _, client := range l.binary.GRPCClients {
		if client.FullName == revocationService.FullName && client.Server != nil {
			return client
		}
	}
	grpc := revocationService
	return l.grpcClient(&grpc, false, served)
}

// resolveLongrunning collects the long-running methods each grpc server exposes and the scheduler
// client their Operations servers read them through. A method's service holds such a client to
// start its jobs, so the binary has one; it must have only one, since the Operations of a server
// answer for whatever its methods enqueued.
func (l *loader) resolveLongrunning(servers []*Server) error {
	var schedulerClient *GRPCClient
	for _, client := range l.binary.GRPCClients {
		if client.FullName != schedulerServiceFullName {
			continue
		}
		if schedulerClient != nil {
			return fmt.Errorf("long-running methods are served through both scheduler clients %s and %s; a binary reads its operations through one", schedulerClient.Name, client.Name)
		}
		schedulerClient = client
	}
	for _, server := range servers {
		for _, registration := range server.GRPC {
			for _, method := range registration.GRPC.LongrunningMethods {
				if !slices.Contains(server.LongrunningMethods, method) {
					server.LongrunningMethods = append(server.LongrunningMethods, method)
				}
			}
		}
		if len(server.LongrunningMethods) == 0 {
			continue
		}
		if schedulerClient == nil {
			return fmt.Errorf("server %s serves long-running methods (%s) but no service of the binary has a grpc_client on %s, which its google.longrunning.Operations server reads them through", server.GetName(), strings.Join(server.LongrunningMethods, ", "), schedulerServiceFullName)
		}
		server.SchedulerClient = schedulerClient
	}
	return nil
}

// resolveOperationsAccounts names the account each server's Operations reads jobs as: the scheduler service's when
// this binary serves it, else the one service whose own long-running methods the server exposes, which created their
// jobs. The interceptor maps google.longrunning.Operations to one account for the whole binary, so with the scheduler
// remote, long-running methods of several services, or proxied by a gateway, are rejected rather than read as an
// account that did not create them.
func resolveOperationsAccounts(servers []*Server) error {
	var account, accountServer string
	for _, server := range servers {
		if server.SchedulerClient == nil {
			continue
		}
		if server.SchedulerClient.Service != nil {
			server.OperationsAccount = server.SchedulerClient.Service.GetName()
			continue
		}
		for _, registration := range server.GRPC {
			for _, method := range registration.GRPC.LongrunningMethods {
				if !strings.HasPrefix(method, "/"+registration.GRPC.FullName+"/") {
					return fmt.Errorf("server %s exposes %s through %s, but the scheduler is remote: its Operations would read the jobs as %s, which did not create them", server.GetName(), method, registration.Service.GetName(), registration.Service.GetName())
				}
				if server.OperationsAccount == "" {
					server.OperationsAccount = registration.Service.GetName()
				} else if server.OperationsAccount != registration.Service.GetName() {
					return fmt.Errorf("server %s exposes long-running methods of %s and %s, but the scheduler is remote: its Operations reads jobs as one account", server.GetName(), server.OperationsAccount, registration.Service.GetName())
				}
			}
		}
		if account == "" {
			account, accountServer = server.OperationsAccount, server.GetName()
		} else if account != server.OperationsAccount {
			return fmt.Errorf("servers %s and %s read their operations as %s and %s, but the scheduler is remote: a binary serves google.longrunning.Operations as one account", accountServer, server.GetName(), account, server.OperationsAccount)
		}
	}
	return nil
}

// checkAuthenticationOnEveryServer rejects a binary on v2 with a gRPC server that does not run it: that server would
// serve everyone, and its in-process clients would still send it the server token, the caller's session in it.
func checkAuthenticationOnEveryServer(servers []*onyxpb.Server) error {
	for _, server := range servers {
		if grpc := server.GetGrpc(); grpc != nil && !slices.Contains(grpc.GetInterceptors(), onyxpb.Interceptor_INTERCEPTOR_AUTHENTICATION) {
			return fmt.Errorf("server %s does not list %s, which every gRPC server of the binary must", server.GetName(), onyxpb.Interceptor_INTERCEPTOR_AUTHENTICATION)
		}
	}
	return nil
}

// checkRateLimitAfterAuthentication rejects a server whose rate limit interceptor would run before the authentication
// interceptor puts the session it reads on the call.
func checkRateLimitAfterAuthentication(server *onyxpb.Server) error {
	interceptors := server.GetGrpc().GetInterceptors()
	rateLimit := slices.Index(interceptors, onyxpb.Interceptor_INTERCEPTOR_RATE_LIMIT)
	if rateLimit >= 0 && !slices.Contains(interceptors[:rateLimit], onyxpb.Interceptor_INTERCEPTOR_AUTHENTICATION) {
		return fmt.Errorf("server %s lists %s without %s before it, whose session it reads", server.GetName(), onyxpb.Interceptor_INTERCEPTOR_RATE_LIMIT, onyxpb.Interceptor_INTERCEPTOR_AUTHENTICATION)
	}
	return nil
}

func (l *loader) service(label string, served map[string]*Server) (*Service, error) {
	if service, ok := l.services[label]; ok {
		return service, nil
	}
	parsed, err := manifest.ParseLabel(label)
	if err != nil {
		return nil, err
	}
	m := &onyxpb.ServiceManifest{}
	if err := manifest.LoadLabel(label, m); err != nil {
		return nil, err
	}
	for _, other := range l.binary.Services {
		if other.GetName() == m.GetName() {
			return nil, fmt.Errorf("service %q is defined by both %s and %s", m.GetName(), other.Label.Target, parsed.Target)
		}
	}
	target, err := manifest.ParseLabel(m.GetTarget())
	if err != nil {
		return nil, fmt.Errorf("%s: %w", parsed.Target, err)
	}
	service := &Service{ServiceManifest: m, Label: parsed, Target: target}
	for _, dep := range m.GetDependencies() {
		resolved, err := l.dependency(m, dep, served)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", parsed.Target, err)
		}
		service.Dependencies = append(service.Dependencies, resolved)
	}
	l.services[label] = service
	l.binary.Services = append(l.binary.Services, service)
	return service, nil
}

func (l *loader) dependency(m *onyxpb.ServiceManifest, dep *onyxpb.Dependency, served map[string]*Server) (*Dependency, error) {
	switch kind := dep.GetKind().(type) {
	case *onyxpb.Dependency_GrpcClient_:
		proto, err := manifest.ParseLabel(kind.GrpcClient.GetProto())
		if err != nil {
			return nil, err
		}
		grpc, err := manifest.ResolveGRPCService(proto, kind.GrpcClient.GetService(), l.goImportPath)
		if err != nil {
			return nil, err
		}
		name := orDefault(kind.GrpcClient.GetName(), kind.GrpcClient.GetService())
		grpc.Name = name
		client := l.grpcClient(grpc, kind.GrpcClient.GetRemote(), served)
		if client.remote != kind.GrpcClient.GetRemote() {
			return nil, fmt.Errorf("grpc_client %s is remote in one manifest and not in another", name)
		}
		if kind.GrpcClient.GetOperations() {
			if len(client.LongrunningMethods) == 0 {
				return nil, fmt.Errorf("grpc_client %s asks for operations but %s has no method returning google.longrunning.Operation", name, client.FullName)
			}
			client.Operations = true
		}
		return &Dependency{GRPCClient: client, Operations: kind.GrpcClient.GetOperations()}, nil

	case *onyxpb.Dependency_PostgresDbClient_:
		database := l.database(orDefault(kind.PostgresDbClient.GetDatabase(), kind.PostgresDbClient.GetName()))
		target, err := manifest.ParseLabel(kind.PostgresDbClient.GetTarget())
		if err != nil {
			return nil, err
		}
		store, ok := l.stores[target.Target]
		if !ok {
			store = &Store{Name: kind.PostgresDbClient.GetName(), Target: target, Database: database}
			l.stores[target.Target] = store
			l.binary.Stores = append(l.binary.Stores, store)
		}
		if store.Database != database {
			return nil, fmt.Errorf("store %s is declared over both databases %s and %s", target.Target, store.Database.Name, database.Name)
		}
		return &Dependency{Store: store}, nil

	case *onyxpb.Dependency_PostgresClient_:
		database := l.database(orDefault(kind.PostgresClient.GetDatabase(), kind.PostgresClient.GetName()))
		return &Dependency{Database: database}, nil

	case *onyxpb.Dependency_Nats_:
		l.binary.Nats = true
		return &Dependency{Nats: true}, nil

	case *onyxpb.Dependency_Certs_:
		return &Dependency{Certs: true}, nil

	case *onyxpb.Dependency_Service_:
		target, err := manifest.ParseLabel(kind.Service.GetTarget())
		if err != nil {
			return nil, err
		}
		component, ok := l.components[target.Target]
		if !ok {
			component = &Component{Name: kind.Service.GetName(), Target: target}
			l.components[target.Target] = component
			l.binary.Components = append(l.binary.Components, component)
		}
		if component.Name != kind.Service.GetName() {
			return nil, fmt.Errorf("component %s is named both %q and %q", target.Target, component.Name, kind.Service.GetName())
		}
		return &Dependency{Component: component}, nil

	default:
		return nil, fmt.Errorf("unknown dependency kind %T", kind)
	}
}

// grpcClient returns the binary's client of the service under its name, adding it the first time. Two names for one
// service are two clients: the name is the identifier.
func (l *loader) grpcClient(grpc *manifest.GRPCService, remote bool, served map[string]*Server) *GRPCClient {
	key := grpc.FullName + ":" + grpc.Name
	if client, ok := l.grpcClients[key]; ok {
		return client
	}
	client := &GRPCClient{GRPCService: grpc, remote: remote}
	if !remote {
		client.Server = served[grpc.FullName]
	}
	l.grpcClients[key] = client
	l.binary.GRPCClients = append(l.binary.GRPCClients, client)
	return client
}

func (l *loader) database(name string) *Database {
	database, ok := l.databases[name]
	if !ok {
		database = &Database{Name: name}
		l.databases[name] = database
		l.binary.Databases = append(l.binary.Databases, database)
	}
	return database
}

func orDefault(value, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}

// checkServiceCycles rejects services that dial each other, transitively, within this binary: no
// start order satisfies both.
func (l *loader) checkServiceCycles() error {
	edges := map[*Service][]*Service{}
	for _, service := range l.binary.Services {
		for _, dep := range service.Dependencies {
			if dep.GRPCClient != nil && dep.GRPCClient.Service != nil && dep.GRPCClient.Service != service {
				edges[service] = append(edges[service], dep.GRPCClient.Service)
			}
		}
	}
	cycle := findCycle(l.binary.Services, edges)
	if cycle == nil {
		return nil
	}
	names := make([]string, len(cycle))
	for i, service := range cycle {
		names[i] = service.GetName()
	}
	return fmt.Errorf("services depend on each other: %s", strings.Join(names, " -> "))
}

// orderServers sorts servers so each comes after the servers its services and interceptors dial
// in-process, preserving manifest order otherwise.
func orderServers(servers []*Server) ([]*Server, error) {
	edges := map[*Server][]*Server{}
	for _, server := range servers {
		for _, client := range server.grpcClients() {
			if client.Server == nil || client.Server == server || slices.Contains(edges[server], client.Server) {
				continue
			}
			edges[server] = append(edges[server], client.Server)
		}
	}
	if cycle := findCycle(servers, edges); cycle != nil {
		names := make([]string, len(cycle))
		for i, server := range cycle {
			names[i] = server.GetName()
		}
		return nil, fmt.Errorf("servers depend on each other: %s; host the services in one server or split them differently", strings.Join(names, " -> "))
	}
	var ordered []*Server
	done := map[*Server]bool{}
	var visit func(*Server)
	visit = func(server *Server) {
		if done[server] {
			return
		}
		done[server] = true
		for _, dep := range edges[server] {
			visit(dep)
		}
		ordered = append(ordered, server)
	}
	for _, server := range servers {
		visit(server)
	}
	return ordered, nil
}

// findCycle returns a cycle of the graph as a path ending where it starts, or nil.
func findCycle[T comparable](nodes []T, edges map[T][]T) []T {
	const (
		visiting = 1
		done     = 2
	)
	state := map[T]int{}
	var path []T
	var visit func(T) []T
	visit = func(node T) []T {
		switch state[node] {
		case done:
			return nil
		case visiting:
			return append(path[slices.Index(path, node):], node)
		}
		state[node] = visiting
		path = append(path, node)
		for _, next := range edges[node] {
			if cycle := visit(next); cycle != nil {
				return cycle
			}
		}
		path = path[:len(path)-1]
		state[node] = done
		return nil
	}
	for _, node := range nodes {
		if cycle := visit(node); cycle != nil {
			return cycle
		}
	}
	return nil
}

// checkIdentifiers rejects manifests whose generated identifiers collide.
func (l *loader) checkIdentifiers() error {
	owners := map[string]string{}
	claim := func(identifier, owner string) error {
		if existing, ok := owners[identifier]; ok && existing != owner {
			return fmt.Errorf("%s and %s both generate %s", existing, owner, identifier)
		}
		owners[identifier] = owner
		return nil
	}
	for _, service := range l.binary.Services {
		if err := claim(gen.Camel(service.GetName()), "service "+service.GetName()); err != nil {
			return err
		}
		if err := claim("opts."+gen.Pascal(service.GetName()), "service "+service.GetName()); err != nil {
			return err
		}
	}
	for _, client := range l.binary.GRPCClients {
		owner := fmt.Sprintf("gRPC client %s (%s)", client.Name, client.FullName)
		if err := claim(gen.Camel(client.Name)+"Client", owner); err != nil {
			return err
		}
		if client.Operations {
			if err := claim(operationsClientVar(client), owner); err != nil {
				return err
			}
		}
		if client.Server == nil {
			if err := claim("opts."+gen.Pascal(client.Name)+"GRPC", owner); err != nil {
				return err
			}
		}
	}
	var interceptors []string
	if l.binary.Authentication {
		interceptors = append(interceptors, "authentication")
	}
	if l.binary.RateLimit != nil {
		interceptors = append(interceptors, "rate-limit")
	}
	for _, interceptor := range interceptors {
		owner := "the " + gen.Human(interceptor) + " interceptor"
		if err := claim(gen.Camel(interceptor)+"Interceptor", owner); err != nil {
			return err
		}
		if err := claim("opts."+gen.Pascal(interceptor), owner); err != nil {
			return err
		}
	}
	for _, store := range l.binary.Stores {
		if err := claim(gen.Camel(store.Name)+"Store", "store "+store.Target.Target); err != nil {
			return err
		}
	}
	for _, component := range l.binary.Components {
		if err := claim(gen.Camel(component.Name)+"Service", "component "+component.Name); err != nil {
			return err
		}
		if err := claim("opts."+gen.Pascal(component.Name)+"Service", "component "+component.Name); err != nil {
			return err
		}
	}
	for _, server := range l.binary.Servers {
		owner := "server " + server.GetName()
		var identifiers []string
		switch server.GetKind().(type) {
		case *onyxpb.Server_Grpc_:
			identifiers = []string{"opts." + gen.Pascal(server.GetName()) + "GRPC", gen.Camel(server.GetName()) + "GRPCServer"}
		case *onyxpb.Server_Http_:
			identifiers = []string{"opts." + gen.Pascal(server.GetName()) + "HTTP", gen.Camel(server.GetName()) + "HTTPServer"}
		case *onyxpb.Server_GrpcWebProxy_:
			identifiers = []string{"opts." + gen.Pascal(server.GetName()) + "GRPCWebProxy", gen.Camel(server.GetName()) + "GRPCWebProxy"}
		}
		for _, identifier := range identifiers {
			if err := claim(identifier, owner); err != nil {
				return err
			}
		}
	}
	return nil
}
