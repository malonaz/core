package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/go/postgres/migrator/migrations"
)

func TestMigrations(t *testing.T) {
	// The directory holding the manifest.yaml declaring the total order of every migration in this
	// database, set by postgres_migrations.
	migrationsRootDirectory := os.Getenv("MIGRATIONS_ROOT_DIR")
	migrations, err := migrations.GetMigrations(os.ReadFile, migrationsRootDirectory)
	require.NoError(t, err)
	require.NotEmpty(t, migrations, "no migrations declared")
	listed := map[string]bool{}
	for _, migration := range migrations {
		require.Equal(t, migration.ExpectedHash, migration.Hash, "Hash migration has changed.")
		listed[migration.Directory+"/"+migration.Filename] = true
	}

	// The migrator only runs what the manifest lists: a file left out of it is never applied.
	files, err := filepath.Glob(migrationsRootDirectory + "/*/*.sql")
	require.NoError(t, err)
	for _, file := range files {
		path, err := filepath.Rel(migrationsRootDirectory, file)
		require.NoError(t, err)
		require.True(t, listed[path], "migration %s is not listed in manifest.yaml", path)
	}
}
