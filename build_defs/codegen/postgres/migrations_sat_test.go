package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/go/postgres/migrator/migrations"
	"github.com/malonaz/core/go/sat"
)

const (
	// The database the migrations are applied to, owned by a non-superuser as in production.
	targetDatabase = "migrations"
	targetUser     = "migrations"
	targetPassword = "migrations"
)

// TestMigrationsAgainstPostgres runs the migrations against a real postgres instance, then asserts
// that every migration declared in the manifests was actually applied and recorded.
func TestMigrationsAgainstPostgres(t *testing.T) {
	// Set by postgres_migrations: the directory holding the manifest.yaml, the postgres-migrator binary
	// and the relocatable postgres distribution copied next to the migrations, so this test does not
	// depend on a postgres installed on the host.
	migrationsRootDirectory := os.Getenv("MIGRATIONS_ROOT_DIR")
	migratorPath := os.Getenv("MIGRATOR_PATH")
	postgresBinaryDirectory := os.Getenv("POSTGRES_BINARY_DIR")
	ctx := context.Background()

	expectedMigrations := map[string]string{}
	databaseMigrations, err := migrations.GetMigrations(os.ReadFile, migrationsRootDirectory)
	require.NoError(t, err)
	for _, migration := range databaseMigrations {
		expectedMigrations[migration.Name()] = migration.Hash
	}
	require.NotEmpty(t, expectedMigrations, "no migrations to run")

	// The test server runs the distribution POSTGRES_BINARY_DIR names.
	_, err = os.Stat(filepath.Join(postgresBinaryDirectory, "postgres"))
	require.NoError(t, err, "no postgres binary in %s", postgresBinaryDirectory)

	// Bring up a postgres instance and run the initializer & migrator against it. The server
	// defaults to postgres/postgres on localhost:5432, which is also what the migrator's own
	// flags default to, so only the target database has to be named explicitly.
	config := &sat.Config{
		Initializer: sat.SUT{
			Name: "database-initializer",
			Path: migratorPath,
			Args: []string{"--mode", "init", "--dir", migrationsRootDirectory},
		},
		Migrator: sat.SUT{
			Name: "database-migrator",
			Path: migratorPath,
			Args: []string{"--mode", "migrate", "--dir", migrationsRootDirectory},
		},
		EnvironmentVariables: map[string]string{
			"TARGET_POSTGRES_DATABASE": targetDatabase,
			"TARGET_POSTGRES_USER":     targetUser,
			"TARGET_POSTGRES_PASSWORD": targetPassword,
		},
	}
	satEnvironment := sat.New(config)
	require.NoError(t, satEnvironment.Start(ctx), "starting SAT environment")
	t.Cleanup(satEnvironment.Cleanup)

	// Connect to the migrated database.
	client, err := satEnvironment.GetPostgresClient(ctx, targetDatabase)
	require.NoError(t, err, "connecting to migrated database")

	rows, err := client.Query(ctx, "SELECT directory, filename, hash FROM public.migration")
	require.NoError(t, err)
	defer rows.Close()
	appliedMigrations := map[string]string{}
	for rows.Next() {
		var directory, filename, hash string
		require.NoError(t, rows.Scan(&directory, &filename, &hash))
		appliedMigrations[directory+":"+filename] = hash
	}
	require.NoError(t, rows.Err())
	require.Equal(t, expectedMigrations, appliedMigrations)

	// The initializer created the extensions the manifest declares.
	manifest, err := migrations.GetManifest(os.ReadFile, migrationsRootDirectory)
	require.NoError(t, err)
	for _, extension := range manifest.Extensions {
		var installed bool
		require.NoError(t, client.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = $1)", extension).Scan(&installed))
		require.True(t, installed, "extension %s is not installed", extension)
	}
}
