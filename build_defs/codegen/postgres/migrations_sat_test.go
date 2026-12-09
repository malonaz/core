package main

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/go/postgres/migrator/migrations"
	"github.com/malonaz/core/go/sat"
)

// The database the migrations are applied to, owned by a non-superuser as in production.
const namespace = "migrations"

var satEnvironment *sat.SAT

func TestMain(m *testing.M) {
	// Set by postgres_migrations: the directory holding the manifest.yaml.
	config := &sat.Config{
		Databases: []sat.Database{{Namespace: namespace, Directory: os.Getenv("MIGRATIONS_ROOT_DIR")}},
	}
	sat.Main(m, config, func(ctx context.Context, s *sat.SAT) error {
		satEnvironment = s
		return nil
	})
}

// TestMigrationsAgainstPostgres asserts that every migration declared in the manifests was applied
// and recorded.
func TestMigrationsAgainstPostgres(t *testing.T) {
	ctx := context.Background()
	expectedMigrations := map[string]string{}
	databaseMigrations, err := migrations.GetMigrations(os.ReadFile, os.Getenv("MIGRATIONS_ROOT_DIR"))
	require.NoError(t, err)
	for _, migration := range databaseMigrations {
		expectedMigrations[migration.Name()] = migration.Hash
	}
	require.NotEmpty(t, expectedMigrations, "no migrations to run")

	client, err := satEnvironment.GetPostgresClient(ctx, namespace)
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
}
