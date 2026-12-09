// Package sat provides a System Acceptance Test framework that orchestrates postgres, NATS,
// database migrations, mock servers and the services under test (SUTs). A sat's TestMain is one
// call to Main (lores/testing/sat).
package sat

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	natstestserver "github.com/nats-io/nats-server/v2/test"
	googlegrpc "google.golang.org/grpc"

	"github.com/malonaz/core/go/binary"
	"github.com/malonaz/core/go/grpc"
	grpcmock "github.com/malonaz/core/go/grpc/mock_server"
	"github.com/malonaz/core/go/logging"
	"github.com/malonaz/core/go/nats"
	natsteststore "github.com/malonaz/core/go/nats/test_store"
	"github.com/malonaz/core/go/postgres"
	postgrestestserver "github.com/malonaz/core/go/postgres/test_server"
	"github.com/malonaz/core/go/prometheus"
)

// SUT represents a Service Under Test, i.e. a binary that will be started
// and monitored during the acceptance test run.
type SUT struct {
	Name string
	// Path is the binary, relative to where the SUTs run: the test root, or DATA_APP.
	Path string
	// Port is the port the SUT is ready once it listens on.
	Port int
	Args []string
}

// Database is a database the SUTs use, set up before any SUT starts.
type Database struct {
	// Namespace is its migration namespace: postgres-migrator's --target-namespace, and the
	// SUTs' {NAMESPACE}_POSTGRES_* variables. Its database, user and password are the namespace
	// in snake case.
	Namespace string
	// Directory holds its migrations, relative to where the SUTs run: {Namespace}/migrations
	// when empty.
	Directory string
	// SetUpBySUT leaves the database to the SUT, which creates and migrates it at startup as it
	// does when deployed: the harness only derives its variables.
	SetUpBySUT bool

	// Deprecated: set Namespace and Directory, and run the sat through Main.
	Initializer SUT
	// Deprecated: set Namespace and Directory, and run the sat through Main.
	Migrator SUT
}

// GRPCMock stands in for the gRPC services the SUTs call but the sat does not compose. One
// server may stand in for many.
type GRPCMock struct {
	Server *grpcmock.Server
	// Clients are the flag namespaces of the SUTs' clients pointed at it: "USER_SERVICE_GRPC"
	// sets USER_SERVICE_GRPC_HOST, _PORT and _DISABLE_TLS.
	Clients []string
}

// HTTPServer stands in for an HTTP API the SUTs call: a mock (an *httpmock.Server) or a
// stateful fake, served from before the SUTs start until after they stop.
type HTTPServer struct {
	Handler http.Handler
	// Variables are the SUTs' settings pointed at its base URL.
	Variables []string

	url  string
	port int
}

// URL returns the base URL it is served at, once Start has served it.
func (h *HTTPServer) URL() string { return h.url }

// Port returns the localhost port it is served on, once Start has served it.
func (h *HTTPServer) Port() int { return h.port }

// Config describes a sat's environment. Everything it does not mention has a fixed default: the
// postgres server on localhost:5432 as postgres/postgres, NATS on localhost:4222, mocks and fakes
// on ephemeral ports. Ports never clash: each sat runs in its own network namespace.
type Config struct {
	SUTS      []SUT
	Databases []Database
	// Nats runs a NATS server, which NatsStreams and NatsSubjects imply.
	Nats bool
	// NatsStreams are created once NATS is up and before the SUTs start: the streams the SUTs
	// consume that only a service the sat does not compose would create.
	NatsStreams []*nats.Stream
	// NatsSubjects are buffered by [SAT.NatsStore] for the lifetime of the run, so that a test
	// can assert on events the RPCs triggering them do not wait for. They may contain the NATS
	// wildcards `*` and `>`.
	NatsSubjects []string
	// GRPCMocks and HTTPServers are started before the SUTs, closed after them, and the SUTs'
	// clients pointed at them.
	GRPCMocks   []GRPCMock
	HTTPServers []*HTTPServer
	// EnvironmentVariables are the SUTs' own settings. They override anything the harness derives.
	EnvironmentVariables map[string]string
	// DerivedEnvironmentVariables are the SUTs' settings built from a stand-in's address but not
	// its bare base URL (a versioned path, a port), evaluated once the stand-ins are served and
	// applied last.
	DerivedEnvironmentVariables func() map[string]string
	// Debug logs to stdout rather than to sat.log.
	Debug bool

	// Deprecated: set Databases by namespace, and run the sat through Main.
	Initializer SUT
	// Deprecated: set Databases by namespace, and run the sat through Main.
	Migrator SUT
	// Deprecated: the default server is the only one a sat needs.
	PostgresServerConfig PostgresServerConfig
}

// databases returns every database to set up, the single-database fields first.
func (c *Config) databases() []Database {
	if c.Migrator.Name == "" {
		return c.Databases
	}
	return append([]Database{{Initializer: c.Initializer, Migrator: c.Migrator}}, c.Databases...)
}

// PostgresServerConfig holds connection details for the test Postgres instance.
type PostgresServerConfig struct {
	Host     string
	Port     int
	User     string
	Password string
}

// SAT orchestrates the lifecycle of all binaries and the Postgres server
// required for system acceptance testing.
type SAT struct {
	log            *slog.Logger
	config         *Config
	PostgresServer *postgrestestserver.Server
	natsOptions    *natsserver.Options
	natsClient     *nats.Client
	natsClientOnce sync.Once
	// logPath is the absolute path of the log Start writes, empty when Debug sends it to stdout.
	logPath string

	// NatsStore buffers everything published to Config.NatsSubjects, or is nil if none were
	// given. It subscribes before any SUT starts, so events emitted during boot are caught too.
	NatsStore *natsteststore.Nats

	cleanupsMutex sync.Mutex
	cleanups      []func()
	checks        []func() error

	postgresClientsMutex sync.Mutex
	postgresClients      map[string]*postgres.Client
}

// WithLogger sets this SAT's logger.
func (s *SAT) WithLogger(logger *slog.Logger) *SAT {
	s.log = logger
	return s
}

// New creates a SAT. Prefer Main, which runs it.
func New(config *Config) *SAT {
	return &SAT{
		log:             slog.Default(),
		config:          config,
		postgresClients: map[string]*postgres.Client{},
	}
}

// AddCleanup registers a function Cleanup runs, in reverse order of registration: what is
// registered after Start is torn down before the SUTs stop.
func (s *SAT) AddCleanup(cleanup func()) {
	s.cleanupsMutex.Lock()
	defer s.cleanupsMutex.Unlock()
	s.cleanups = append(s.cleanups, cleanup)
}

// AddCheck registers a run-wide assertion Main runs after the tests and before teardown, in
// registration order: an error fails the run as a failed test does.
func (s *SAT) AddCheck(check func() error) {
	s.checks = append(s.checks, check)
}

// Cleanup tears down everything Start brought up and every registered cleanup, in reverse. It is
// safe to call on a partially started SAT, which is what a failing Start leaves behind, and
// more than once.
func (s *SAT) Cleanup() {
	s.cleanupsMutex.Lock()
	cleanups := s.cleanups
	s.cleanups = nil
	s.cleanupsMutex.Unlock()
	for _, cleanup := range slices.Backward(cleanups) {
		cleanup()
	}
}

// MustConnect returns a connection to a SUT's gRPC server on localhost without TLS, through
// core's client interceptors, closed on cleanup. Connecting is lazy, so only a malformed address
// fails, which panics.
func (s *SAT) MustConnect(port int) *googlegrpc.ClientConn {
	return s.mustConnect(&grpc.ClientOpts{Host: "localhost", Port: port, DisableTLS: true})
}

// MustConnectSocket is MustConnect for a SUT's gRPC server on a unix socket.
func (s *SAT) MustConnectSocket(socketPath string) *googlegrpc.ClientConn {
	return s.mustConnect(&grpc.ClientOpts{SocketPath: socketPath, DisableTLS: true})
}

func (s *SAT) mustConnect(clientOpts *grpc.ClientOpts) *googlegrpc.ClientConn {
	connection, err := grpc.NewConnection(clientOpts, nil, &prometheus.Opts{})
	if err != nil {
		panic(fmt.Errorf("connecting to %s: %w", clientOpts.Endpoint(), err))
	}
	if err := connection.Connect(context.Background()); err != nil {
		panic(fmt.Errorf("connecting to %s: %w", clientOpts.Endpoint(), err))
	}
	s.AddCleanup(func() { connection.Close() })
	return connection.Get()
}

func (s *SAT) GetNatsClient(ctx context.Context) (*nats.Client, error) {
	var err error
	s.natsClientOnce.Do(func() {
		natsOpts := &nats.Opts{
			Host:           s.natsOptions.Host,
			Port:           s.natsOptions.Port,
			TotalWait:      30 * time.Second,
			ReconnectDelay: time.Second,
		}
		s.natsClient, err = nats.NewClient(natsOpts, nil)
		if err != nil {
			err = fmt.Errorf("creating nats client: %w", err)
			return
		}
		if err = s.natsClient.Start(ctx); err != nil {
			err = fmt.Errorf("starting nats client: %w", err)
			return
		}
		s.AddCleanup(s.natsClient.Close)
	})
	return s.natsClient, err
}

// GetPostgresClient returns a started client connected to the given database on this SAT's
// Postgres server, as its superuser, which can reach any database the migrator created.
// Clients are cached per database and closed by [SAT.Cleanup], so callers need not close them.
func (s *SAT) GetPostgresClient(ctx context.Context, database string) (*postgres.Client, error) {
	if s.PostgresServer == nil {
		return nil, fmt.Errorf("no postgres server: this SAT was configured without a database")
	}

	s.postgresClientsMutex.Lock()
	defer s.postgresClientsMutex.Unlock()
	if client, ok := s.postgresClients[database]; ok {
		return client, nil
	}

	// Opts returns a fresh copy holding the server's host, port and superuser credentials.
	opts := s.PostgresServer.Opts()
	opts.Database = database
	opts.SSLMode = "disable"
	client := postgres.NewClient(opts)
	if err := client.Start(ctx); err != nil {
		return nil, fmt.Errorf("starting postgres client for database %s: %w", database, err)
	}
	s.postgresClients[database] = client
	s.AddCleanup(client.Close)
	return client, nil
}

// Start brings the environment up in order: the mocks, NATS and its streams, postgres and the
// databases' migrations, then the SUTs. Each step registers its teardown with Cleanup.
func (s *SAT) Start(ctx context.Context) error {
	loggingOpts := &logging.Opts{
		Level:  logging.LevelDebug,
		Format: logging.FormatRaw,
	}
	if !s.config.Debug {
		logPath, err := filepath.Abs("sat.log")
		if err != nil {
			return fmt.Errorf("resolving the log's path: %w", err)
		}
		s.logPath, loggingOpts.FilePath = logPath, logPath
	}
	rawLogger, err := logging.NewLogger(loggingOpts)
	if err != nil {
		return fmt.Errorf("instantiating raw logger: %w", err)
	}

	environment := map[string]string{}
	for key, value := range defaultEnvironmentVariables {
		environment[key] = value
	}

	for _, mock := range s.config.GRPCMocks {
		if err := mock.Server.Start(); err != nil {
			return fmt.Errorf("starting a gRPC mock: %w", err)
		}
		s.AddCleanup(mock.Server.Close)
		for _, client := range mock.Clients {
			environment[client+"_HOST"] = mock.Server.Host()
			environment[client+"_PORT"] = strconv.Itoa(mock.Server.Port())
			environment[client+"_DISABLE_TLS"] = "true"
		}
	}
	for _, httpServer := range s.config.HTTPServers {
		server := httptest.NewServer(httpServer.Handler)
		s.AddCleanup(server.Close)
		httpServer.url, httpServer.port = server.URL, server.Listener.Addr().(*net.TCPAddr).Port
		for _, variable := range httpServer.Variables {
			environment[variable] = server.URL
		}
	}

	if s.config.Nats || len(s.config.NatsStreams) > 0 || len(s.config.NatsSubjects) > 0 {
		s.log.InfoContext(ctx, "starting nats server")
		natsOptions := natstestserver.DefaultTestOptions
		natsOptions.NoLog = false
		natsOptions.JetStream = true
		// A store of its own: runs sharing a host's TempDir (remote execution) clobber each other's streams.
		storeDir, err := os.MkdirTemp("", "sat-nats-")
		if err != nil {
			return fmt.Errorf("creating nats store directory: %w", err)
		}
		s.AddCleanup(func() { os.RemoveAll(storeDir) })
		natsOptions.StoreDir = storeDir
		s.natsOptions = &natsOptions
		natsServer := natstestserver.RunServer(s.natsOptions)
		s.AddCleanup(natsServer.Shutdown)
		environment["NATS_HOST"] = s.natsOptions.Host
		environment["NATS_PORT"] = strconv.Itoa(s.natsOptions.Port)
	}

	databases := s.config.databases()
	if len(databases) > 0 {
		serverConfig := postgrestestserver.Config{
			Host:     s.config.PostgresServerConfig.Host,
			Port:     s.config.PostgresServerConfig.Port,
			User:     s.config.PostgresServerConfig.User,
			Password: s.config.PostgresServerConfig.Password,
		}
		s.PostgresServer = postgrestestserver.NewServer(serverConfig).WithLogger(rawLogger)
		for key, value := range postgresEnvironmentVariables(s.PostgresServer.Opts(), databases) {
			environment[key] = value
		}
	}

	for key, value := range s.config.EnvironmentVariables {
		environment[key] = value
	}
	if s.config.DerivedEnvironmentVariables != nil {
		for key, value := range s.config.DerivedEnvironmentVariables() {
			environment[key] = value
		}
	}
	for key, value := range environment {
		os.Setenv(key, value)
	}

	if len(s.config.NatsStreams) > 0 {
		natsClient, err := s.GetNatsClient(ctx)
		if err != nil {
			return fmt.Errorf("connecting to nats: %w", err)
		}
		for _, stream := range s.config.NatsStreams {
			if _, err := natsClient.CreateOrUpdateStream(ctx, stream); err != nil {
				return err
			}
		}
	}

	// Subscribed before the SUTs start, so that nothing they publish while booting is missed.
	// These are plain NATS subscriptions, so the streams need not exist yet.
	if len(s.config.NatsSubjects) > 0 {
		natsClient, err := s.GetNatsClient(ctx)
		if err != nil {
			return fmt.Errorf("connecting to nats: %w", err)
		}
		s.NatsStore, err = natsteststore.NewNats(natsClient, s.config.NatsSubjects...)
		if err != nil {
			return fmt.Errorf("subscribing to nats: %w", err)
		}
		s.AddCleanup(s.NatsStore.Close)
	}

	if s.PostgresServer != nil {
		if err := s.PostgresServer.Start(ctx); err != nil {
			return fmt.Errorf("running postgres server: %w", err)
		}
		s.AddCleanup(func() { s.PostgresServer.Shutdown() })
		for _, database := range databases {
			if database.SetUpBySUT {
				continue
			}
			jobs, err := migrationJobs(database)
			if err != nil {
				return err
			}
			for _, job := range jobs {
				jobBinary, err := binary.New(job.Path, job.Args...)
				if err != nil {
					return fmt.Errorf("instantiating %s: %w", job.Name, err)
				}
				if err := jobBinary.WithLogger(rawLogger).WithName(job.Name).Run(); err != nil {
					return fmt.Errorf("running %s: %w", job.Name, err)
				}
			}
		}
	}

	// Create and start all SUTs concurrently via a Worker.
	sutBinaries := make([]*binary.Binary, 0, len(s.config.SUTS))
	for _, sut := range s.config.SUTS {
		sutBinary, err := binary.New(sut.Path, sut.Args...)
		if err != nil {
			return fmt.Errorf("instantiating %s: %w", sut.Name, err)
		}
		sutBinaries = append(sutBinaries, sutBinary.WithName(sut.Name).WithPort(sut.Port))
	}
	sutsWorker := binary.NewWorker("suts", sutBinaries).WithLogger(rawLogger).OnExit(func(err error) {
		if err != nil {
			panic(fmt.Errorf("SUTs worker errored out: %w", err))
		}
	})
	if err := sutsWorker.RunAsync(); err != nil {
		return fmt.Errorf("running SUTs worker: %w", err)
	}
	s.AddCleanup(sutsWorker.Stop)
	return nil
}

// PrintLog copies the last maxBytes of what the SAT logged (postgres, the jobs and the SUTs) to stdout, where Please
// shows it for a failed run. Please holds a test's whole output in memory, so a full debug log can exhaust a small
// machine. It reads the log Start wrote wherever the caller now runs, after Cleanup too, and prints nothing for a SAT
// that is nil, never started or in Debug, whose log went to stdout already.
func (s *SAT) PrintLog(maxBytes int64) {
	if err := s.printLog(os.Stdout, maxBytes); err != nil {
		fmt.Fprintln(os.Stderr, "printing the SAT's log:", err)
	}
}

func (s *SAT) printLog(w io.Writer, maxBytes int64) error {
	if s == nil || s.logPath == "" {
		return nil
	}
	file, err := os.Open(s.logPath)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() > maxBytes {
		if _, err := file.Seek(-maxBytes, io.SeekEnd); err != nil {
			return err
		}
	}
	_, err = io.Copy(w, file)
	return err
}
