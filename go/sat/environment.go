package sat

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/malonaz/core/go/postgres"
)

// defaultEnvironmentVariables are every SUT's, whatever the sat.
var defaultEnvironmentVariables = map[string]string{
	"LOGGING_LEVEL":  "debug",
	"LOGGING_FORMAT": "pretty",
	"GOGC":           strconv.Itoa(gcPercent),
}

// gcPercent is the GOGC of the SUTs and of the sat itself: a run is short and allocation heavy, so
// trading memory for collections saves a sixth of a busy SUT's CPU.
const gcPercent = 400

// postgresEnvironmentVariables point the SUTs and the migrator at the server: POSTGRES_* as its
// superuser, {NAMESPACE}_POSTGRES_* at each database declared by namespace.
func postgresEnvironmentVariables(opts *postgres.Opts, databases []Database) map[string]string {
	environment := postgresVariables("POSTGRES_", opts.Host, opts.Port, "postgres", opts.User, opts.Password)
	for _, database := range databases {
		name := databaseName(database.Namespace)
		prefix := strings.ToUpper(name) + "_POSTGRES_"
		for key, value := range postgresVariables(prefix, opts.Host, opts.Port, name, name, name) {
			environment[key] = value
		}
	}
	return environment
}

func postgresVariables(prefix, host string, port int, database, user, password string) map[string]string {
	return map[string]string{
		prefix + "HOST":     host,
		prefix + "PORT":     strconv.Itoa(port),
		prefix + "DATABASE": database,
		prefix + "USER":     user,
		prefix + "PASSWORD": password,
		prefix + "SSLMODE":  "disable",
	}
}

// databaseName is a namespace in snake case: postgres-migrator reads {NAMESPACE}_POSTGRES_* the
// same way.
func databaseName(namespace string) string {
	return strings.ReplaceAll(strings.ToLower(namespace), "-", "_")
}

// migrationJobs are the initializer and migrator setting up a database.
func migrationJobs(database Database) ([]SUT, error) {
	migrator := os.Getenv(migratorDataVariable)
	if migrator == "" {
		return nil, fmt.Errorf("database %s: the sat's data has no `migrator` (%s)", database.Namespace, migratorDataVariable)
	}
	directory := database.Directory
	if directory == "" {
		directory = database.Namespace + "/migrations"
	}
	jobs := make([]SUT, 0, 2)
	for _, mode := range []string{"init", "migrate"} {
		jobs = append(jobs, SUT{
			Name: database.Namespace + "-" + mode,
			Path: migrator,
			Args: []string{"--mode", mode, "--dir", directory, "--target-namespace", database.Namespace},
		})
	}
	return jobs, nil
}
