package sat

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	natspb "github.com/malonaz/core/genproto/nats/v1"
	grpcmock "github.com/malonaz/core/go/grpc/mock_server"
	httpmock "github.com/malonaz/core/go/http/mock_server"
	"github.com/malonaz/core/go/nats"
	"github.com/malonaz/core/go/postgres"
)

func TestPrintLog(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "sat.log")
	require.NoError(t, os.WriteFile(logPath, []byte("first\nsecond\n"), 0o600))
	for _, tc := range []struct {
		name     string
		sat      *SAT
		maxBytes int64
		want     string
	}{
		{"the whole log within the bound", &SAT{logPath: logPath}, 1 << 20, "first\nsecond\n"},
		{"its tail past the bound", &SAT{logPath: logPath}, 7, "second\n"},
		{"nothing in Debug", &SAT{}, 1 << 20, ""},
		{"nothing for a nil SAT", nil, 1 << 20, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			require.NoError(t, tc.sat.printLog(&output, tc.maxBytes))
			require.Equal(t, tc.want, output.String())
		})
	}
}

func TestPostgresEnvironmentVariables(t *testing.T) {
	opts := &postgres.Opts{Host: "localhost", Port: 5432, User: "postgres", Password: "postgres"}
	databases := []Database{{Namespace: "core-scheduler", Directory: "core-scheduler/migrations"}}
	require.Equal(t, map[string]string{
		"POSTGRES_HOST":                    "localhost",
		"POSTGRES_PORT":                    "5432",
		"POSTGRES_DATABASE":                "postgres",
		"POSTGRES_USER":                    "postgres",
		"POSTGRES_PASSWORD":                "postgres",
		"POSTGRES_SSLMODE":                 "disable",
		"CORE_SCHEDULER_POSTGRES_HOST":     "localhost",
		"CORE_SCHEDULER_POSTGRES_PORT":     "5432",
		"CORE_SCHEDULER_POSTGRES_DATABASE": "core_scheduler",
		"CORE_SCHEDULER_POSTGRES_USER":     "core_scheduler",
		"CORE_SCHEDULER_POSTGRES_PASSWORD": "core_scheduler",
		"CORE_SCHEDULER_POSTGRES_SSLMODE":  "disable",
	}, postgresEnvironmentVariables(opts, databases))

	// A database the SUT sets up itself is pointed at all the same.
	selfSetUp := postgresEnvironmentVariables(opts, []Database{{Namespace: "user", SetUpBySUT: true}})
	require.Equal(t, "user", selfSetUp["USER_POSTGRES_DATABASE"])
}

func TestMigrationJobs(t *testing.T) {
	// The directory defaults to the namespace's migrations.
	database := Database{Namespace: "user"}
	t.Setenv(migratorDataVariable, "")
	_, err := migrationJobs(database)
	require.ErrorContains(t, err, "migrator")

	t.Setenv(migratorDataVariable, "/data/postgres-migrator")
	jobs, err := migrationJobs(database)
	require.NoError(t, err)
	require.Equal(t, []SUT{
		{Name: "user-init", Path: "/data/postgres-migrator", Args: []string{"--mode", "init", "--dir", "user/migrations", "--target-namespace", "user"}},
		{Name: "user-migrate", Path: "/data/postgres-migrator", Args: []string{"--mode", "migrate", "--dir", "user/migrations", "--target-namespace", "user"}},
	}, jobs)
}

// Cleanup unwinds in reverse, once.
func TestCleanup(t *testing.T) {
	var order []int
	s := New(&Config{})
	s.AddCleanup(func() { order = append(order, 1) })
	s.AddCleanup(func() { order = append(order, 2) })
	s.Cleanup()
	s.Cleanup()
	require.Equal(t, []int{2, 1}, order)
}

// Start serves the mocks before anything else, points the clients' variables at them and creates
// the streams nothing composed would.
func TestStart(t *testing.T) {
	t.Chdir(t.TempDir())
	collaborators := grpcmock.New()
	thirdParty := httpmock.New()
	thirdParty.Expect().Get("/ping").Return(`{}`)
	thirdPartyServer := &HTTPServer{Handler: thirdParty, Variables: []string{"THIRD_PARTY_BASE_URL", "OTHER_BASE_URL"}}
	stream := nats.NewStream(&natspb.StreamOptions{Name: "malonaz.test.sat.v1.event"})
	s := New(&Config{
		NatsStreams: []*nats.Stream{stream},
		GRPCMocks:   []GRPCMock{{Server: collaborators, Clients: []string{"USER_SERVICE_GRPC", "AI_SERVICE_GRPC"}}},
		HTTPServers: []*HTTPServer{thirdPartyServer},
		DerivedEnvironmentVariables: func() map[string]string {
			return map[string]string{"THIRD_PARTY_PORT": strconv.Itoa(thirdPartyServer.Port())}
		},
		EnvironmentVariables: map[string]string{
			"AI_SERVICE_GRPC_DISABLE_TLS": "false",
		},
	})
	t.Cleanup(s.Cleanup)
	require.NoError(t, s.Start(context.Background()))

	require.Equal(t, collaborators.Host(), os.Getenv("USER_SERVICE_GRPC_HOST"))
	require.Equal(t, strconv.Itoa(collaborators.Port()), os.Getenv("AI_SERVICE_GRPC_PORT"))
	require.Equal(t, "true", os.Getenv("USER_SERVICE_GRPC_DISABLE_TLS"))
	// The sat's own variables win over derived ones.
	require.Equal(t, "false", os.Getenv("AI_SERVICE_GRPC_DISABLE_TLS"))
	thirdPartyURL := thirdPartyServer.URL()
	// Derived once served, from the stand-in's address.
	require.Equal(t, thirdPartyURL, "http://127.0.0.1:"+os.Getenv("THIRD_PARTY_PORT"))
	require.Equal(t, thirdPartyURL, os.Getenv("THIRD_PARTY_BASE_URL"))
	require.Equal(t, thirdPartyURL, os.Getenv("OTHER_BASE_URL"))
	response, err := http.Get(thirdPartyURL + "/ping")
	require.NoError(t, err)
	response.Body.Close()
	require.Equal(t, http.StatusOK, response.StatusCode)

	natsClient, err := s.GetNatsClient(context.Background())
	require.NoError(t, err)
	_, err = natsClient.JetStream.Stream(context.Background(), stream.Name())
	require.NoError(t, err)
}

// Checks all run, and their errors are the run's.
func TestCheck(t *testing.T) {
	s := New(&Config{})
	require.NoError(t, s.check())
	var ran []int
	s.AddCheck(func() error { ran = append(ran, 1); return errors.New("reached example.com") })
	s.AddCheck(func() error { ran = append(ran, 2); return nil })
	s.AddCheck(func() error { ran = append(ran, 3); return errors.New("left a job running") })
	err := s.check()
	require.ErrorContains(t, err, "example.com")
	require.ErrorContains(t, err, "job running")
	require.Equal(t, []int{1, 2, 3}, ran)
}

// A socket connection is made lazily and closed on cleanup, as a port's is.
func TestMustConnectSocket(t *testing.T) {
	s := New(&Config{})
	connection := s.MustConnectSocket(filepath.Join(t.TempDir(), "server.socket"))
	require.NotNil(t, connection)
	s.Cleanup()
	require.Equal(t, "SHUTDOWN", connection.GetState().String())
}
