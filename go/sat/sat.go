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
	// HealthPort serves the SUT's /readiness, which the tests wait on: 4040, an onyx binary's
	// default, when zero. SUTs of one sat need health ports of their own.
	HealthPort int
	Args       []string
}

// defaultHealthPort is an onyx binary's health port when its flags name none.
const defaultHealthPort = 4040

// ReadinessURL is where the SUT reports ready.
func (s SUT) ReadinessURL() string {
	port := s.HealthPort
	if port == 0 {
		port = defaultHealthPort
	}
	return fmt.Sprintf("http://localhost:%d/readiness", port)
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

// URL returns the base URL it is served at, once served: in setup and the tests.
func (h *HTTPServer) URL() string { return h.url }

// Port returns the localhost port it is served on, once served: in setup and the tests.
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
}

// SAT is the running environment Main hands to setup: what a sat registers cleanups and checks
// on, and reaches its SUTs, NATS and postgres through.
type SAT struct {
	config         *Config
	postgresServer *postgrestestserver.Server
	natsOptions    *natsserver.Options
	natsClient     *nats.Client
	natsClientOnce sync.Once
	// logPath is the absolute path of the log start writes, empty when Debug sends it to stdout.
	logPath   string
	logWriter *bufferedLogWriter
	tracker   *testTracker

	// NatsStore buffers everything published to Config.NatsSubjects, or is nil if none were
	// given. It subscribes before any SUT starts, so events emitted during boot are caught too.
	NatsStore *natsteststore.Nats

	cleanupsMutex sync.Mutex
	cleanups      []func()
	checks        []func() error

	postgresClientsMutex sync.Mutex
	postgresClients      map[string]*postgres.Client
}

func newSAT(config *Config) *SAT {
	return &SAT{
		config:          config,
		tracker:         newTestTracker(),
		postgresClients: map[string]*postgres.Client{},
	}
}

// ActiveTests returns the names of tests currently executing in this SAT run, sorted.
func (s *SAT) ActiveTests() []string {
	if s.tracker == nil {
		return nil
	}
	return s.tracker.ActiveTests()
}

// AddCleanup registers a function teardown runs, in reverse order of registration: what is
// registered in setup is torn down before the SUTs stop.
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

// cleanup tears down everything start brought up and every registered cleanup, in reverse. It is
// safe to call on a partially started SAT, which is what a failing start leaves behind, and
// more than once.
func (s *SAT) cleanup() {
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
// Clients are cached per database and closed on teardown, so callers need not close them.
func (s *SAT) GetPostgresClient(ctx context.Context, database string) (*postgres.Client, error) {
	if s.postgresServer == nil {
		return nil, fmt.Errorf("no postgres server: this SAT was configured without a database")
	}

	s.postgresClientsMutex.Lock()
	defer s.postgresClientsMutex.Unlock()
	if client, ok := s.postgresClients[database]; ok {
		return client, nil
	}

	// Opts returns a fresh copy holding the server's host, port and superuser credentials.
	opts := s.postgresServer.Opts()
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

// start brings the environment up in order: the stand-ins, NATS and its streams, postgres and the
// databases' migrations, then the SUTs. Each step registers its teardown.
func (s *SAT) start(ctx context.Context) error {
	output := io.Writer(os.Stderr)
	if !s.config.Debug {
		logPath, err := filepath.Abs("sat.log")
		if err != nil {
			return fmt.Errorf("resolving the log's path: %w", err)
		}
		file, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o666)
		if err != nil {
			return fmt.Errorf("opening the log: %w", err)
		}
		s.AddCleanup(func() { file.Close() })
		s.logPath, output = logPath, file
	}
	// Registered before anything logs, so closed after the SUTs' final output.
	s.logWriter = newBufferedLogWriter(output)
	s.AddCleanup(s.logWriter.Close)
	rawLogger := slog.New(logging.NewRawHandler(s.logWriter, &slog.HandlerOptions{Level: slog.LevelDebug}))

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

	if len(s.config.Databases) > 0 {
		s.postgresServer = postgrestestserver.NewServer(postgrestestserver.Config{}).WithLogger(rawLogger)
		for key, value := range postgresEnvironmentVariables(s.postgresServer.Opts(), s.config.Databases) {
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

	if s.postgresServer != nil {
		if err := s.postgresServer.Start(ctx); err != nil {
			return fmt.Errorf("running postgres server: %w", err)
		}
		s.AddCleanup(func() { s.postgresServer.Shutdown() })
		for _, database := range s.config.Databases {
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
		sutBinaries = append(sutBinaries, sutBinary.WithName(sut.Name).WithReadinessURL(sut.ReadinessURL()))
	}
	sutsWorker := binary.NewWorker("suts", sutBinaries).WithLogger(rawLogger).OnExit(func(err error) {
		if err != nil {
			// The panic ends the run before teardown: flush the output explaining it first.
			s.logWriter.flush()
			panic(fmt.Errorf("SUTs worker errored out: %w", err))
		}
	})
	if err := sutsWorker.RunAsync(); err != nil {
		return fmt.Errorf("running SUTs worker: %w", err)
	}
	s.AddCleanup(sutsWorker.Stop)
	return nil
}

// printLog writes a bounded, filtered summary (up to maxBytes, preserving WARN/ERROR and DebugInfo
// stacks) of what the SAT logged (postgres, the jobs and the SUTs) to w. It reads the log start
// wrote wherever the caller now runs, after teardown too, and prints nothing for a SAT never
// started or in Debug, whose log went to stdout already.
func (s *SAT) printLog(w io.Writer, maxBytes int64) error {
	if s.logPath == "" {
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
	readLimit := max(maxBytes, int64(maxLogReadBytes))
	if info.Size() > readLimit {
		if _, err := file.Seek(-readLimit, io.SeekEnd); err != nil {
			return err
		}
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return err
	}
	_, err = w.Write(filterLog(data, int(maxBytes)))
	return err
}

// printTestLogs writes a bounded, filtered server log slice for each failed test span to w.
func (s *SAT) printTestLogs(w io.Writer, spans []testLogSpan, maxBytesPerTest int) error {
	if s.logPath == "" || len(spans) == 0 {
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
	fileSize := info.Size()

	for _, span := range spans {
		raw, err := readLogIntervals(file, fileSize, span.intervals, maxLogReadBytes)
		if err != nil {
			return err
		}
		if len(raw) == 0 {
			continue
		}
		if _, err := fmt.Fprintf(w, "\n=== SAT SERVER LOGS: %s ===\n", span.name); err != nil {
			return err
		}
		if _, err := w.Write(filterLog(raw, maxBytesPerTest)); err != nil {
			return err
		}
	}
	return nil
}

func readLogIntervals(file *os.File, fileSize int64, intervals []logInterval, maxTotalBytes int64) ([]byte, error) {
	if len(intervals) == 0 || fileSize == 0 {
		return nil, nil
	}
	// Clamp intervals to fileSize and keep at most maxTotalBytes from the tail of the intervals.
	clamped := make([]logInterval, 0, len(intervals))
	var total int64
	for _, interval := range intervals {
		start := max(interval.start, int64(0))
		end := min(interval.end, fileSize)
		if end <= start {
			continue
		}
		clamped = append(clamped, logInterval{start: start, end: end})
		total += end - start
	}
	if total == 0 {
		return nil, nil
	}
	skip := max(total-maxTotalBytes, int64(0))
	output := make([]byte, 0, total-skip)
	for _, interval := range clamped {
		length := interval.end - interval.start
		if skip >= length {
			skip -= length
			continue
		}
		readStart := interval.start + skip
		skip = 0
		chunk := make([]byte, interval.end-readStart)
		n, err := file.ReadAt(chunk, readStart)
		if err != nil && err != io.EOF {
			return nil, err
		}
		output = append(output, chunk[:n]...)
	}
	return output, nil
}
