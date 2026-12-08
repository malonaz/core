// Package sat provides a System Acceptance Test framework that orchestrates
// postgres, database migrations, and services under test (SUTs).
package sat

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	natstestserver "github.com/nats-io/nats-server/v2/test"

	"github.com/malonaz/core/go/binary"
	"github.com/malonaz/core/go/logging"
	"github.com/malonaz/core/go/nats"
	natsteststore "github.com/malonaz/core/go/nats/test_store"
	"github.com/malonaz/core/go/postgres"
	postgrestestserver "github.com/malonaz/core/go/postgres/test_server"
)

// SUT represents a Service Under Test, i.e. a binary that will be started
// and monitored during the acceptance test run.
type SUT struct {
	Name string
	Path string
	Port int
	Args []string
}

// Database is a database the SUTs use: the initializer creates its role and
// database, the migrator applies its migrations. Both run before any SUT starts.
type Database struct {
	Initializer SUT
	Migrator    SUT
}

// Config holds all configuration needed to set up a SAT environment,
// including the services to test, database setup binaries, and environment variables.
type Config struct {
	SUTS []SUT
	// Initializer and Migrator set up a single database; Databases sets up
	// several. Either form brings up the Postgres server.
	Initializer          SUT
	Migrator             SUT
	Databases            []Database
	PostgresServerConfig PostgresServerConfig
	EnvironmentVariables map[string]string
	Nats                 bool
	Debug                bool

	// NatsSubjects are buffered by [SAT.NatsStore] for the lifetime of the run, so that a test
	// can assert on events the RPCs triggering them do not wait for. They may contain the NATS
	// wildcards `*` and `>`. Requires Nats.
	NatsSubjects []string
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
	sutsWorker     *binary.Worker
	PostgresServer *postgrestestserver.Server
	natsServer     *natsserver.Server
	natsOptions    *natsserver.Options
	natsStoreDir   string
	natsClient     *nats.Client
	natsClientOnce sync.Once
	// logPath is the absolute path of the log Start writes, empty when Debug sends it to stdout.
	logPath string

	// NatsStore buffers everything published to Config.NatsSubjects, or is nil if none were
	// given. It subscribes before any SUT starts, so events emitted during boot are caught too.
	NatsStore *natsteststore.Nats

	postgresClientsMutex sync.Mutex
	postgresClients      map[string]*postgres.Client
}

// WithLogger sets this SAT's logger.
func (s *SAT) WithLogger(logger *slog.Logger) *SAT {
	s.log = logger
	return s
}

// New creates a SAT instance. It starts Postgres (if a migrator is configured),
// runs the database initializer and migrator jobs, then starts all SUTs.
func New(config *Config) *SAT {
	return &SAT{
		log:             slog.Default(),
		config:          config,
		postgresClients: map[string]*postgres.Client{},
	}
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
	return client, nil
}

func (s *SAT) Start(ctx context.Context) error {
	// Instantiate raw logger.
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

	s.log.Info("instantiating SAT", "PATH", os.Getenv("PATH"))

	if s.config.Nats {
		s.log.InfoContext(ctx, "starting nats server")
		natsOptions := natstestserver.DefaultTestOptions
		natsOptions.NoLog = false
		natsOptions.JetStream = true
		// A store of its own: runs sharing a host's TempDir (remote execution) clobber each other's streams.
		storeDir, err := os.MkdirTemp("", "sat-nats-")
		if err != nil {
			return fmt.Errorf("creating nats store directory: %w", err)
		}
		s.natsStoreDir = storeDir
		natsOptions.StoreDir = storeDir
		s.natsOptions = &natsOptions
		s.natsServer = natstestserver.RunServer(s.natsOptions)
		environmentVariables["NATS_HOST"] = s.natsOptions.Host
		environmentVariables["NATS_PORT"] = strconv.Itoa(s.natsOptions.Port)
	}

	// Merge caller-provided env vars into the global set, then export them all.
	for k, v := range s.config.EnvironmentVariables {
		environmentVariables[k] = v
	}
	for k, v := range environmentVariables {
		os.Setenv(k, v)
	}

	// Subscribed before the SUTs start, so that nothing they publish while booting is missed.
	// These are plain NATS subscriptions, so the streams need not exist yet.
	if len(s.config.NatsSubjects) > 0 {
		if !s.config.Nats {
			return fmt.Errorf("nats subjects were configured without nats")
		}
		natsClient, err := s.GetNatsClient(ctx)
		if err != nil {
			return fmt.Errorf("connecting to nats: %w", err)
		}
		s.NatsStore, err = natsteststore.NewNats(natsClient, s.config.NatsSubjects...)
		if err != nil {
			return fmt.Errorf("subscribing to nats: %w", err)
		}
	}

	// Any database needs the Postgres server, then its initializer and migrator in turn.
	if databases := s.config.databases(); len(databases) > 0 {
		serverConfig := postgrestestserver.Config{
			Host:     s.config.PostgresServerConfig.Host,
			Port:     s.config.PostgresServerConfig.Port,
			User:     s.config.PostgresServerConfig.User,
			Password: s.config.PostgresServerConfig.Password,
		}
		s.PostgresServer = postgrestestserver.NewServer(serverConfig).WithLogger(rawLogger)
		if err := s.PostgresServer.Start(ctx); err != nil {
			return fmt.Errorf("running postgres server: %w", err)
		}
		for _, database := range databases {
			for _, job := range []SUT{database.Initializer, database.Migrator} {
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

	s.sutsWorker = binary.NewWorker("suts", sutBinaries).WithLogger(rawLogger).OnExit(func(err error) {
		if err != nil {
			panic(fmt.Errorf("SUTs worker errored out: %w", err))
		}
	})
	if err := s.sutsWorker.RunAsync(); err != nil {
		return fmt.Errorf("running SUTs worker: %w", err)
	}
	return nil
}

// Cleanup tears down everything Start brought up. It is safe to call on a partially started
// SAT, which is what a failing Start leaves behind.
func (s *SAT) Cleanup() {
	if s.sutsWorker != nil {
		s.sutsWorker.Stop()
	}
	s.postgresClientsMutex.Lock()
	for _, client := range s.postgresClients {
		client.Close()
	}
	clear(s.postgresClients)
	s.postgresClientsMutex.Unlock()
	if s.PostgresServer != nil {
		s.PostgresServer.Shutdown()
	}
	if s.NatsStore != nil {
		s.NatsStore.Close()
	}
	if s.natsServer != nil {
		s.natsServer.Shutdown()
	}
	if s.natsStoreDir != "" {
		os.RemoveAll(s.natsStoreDir)
	}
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
