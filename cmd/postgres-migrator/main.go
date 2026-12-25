// main.go
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"strings"

	"github.com/malonaz/core/go/flags"
	"github.com/malonaz/core/go/logging"
	"github.com/malonaz/core/go/postgres"
	"github.com/malonaz/core/go/postgres/migrator"
)

type optsMinimal struct {
	TargetNamespace string `long:"target-namespace" env:"TARGET_NAMESPACE" description:"Used to dynamically set the TargetPostgres namespace"`
}

var opts struct {
	optsMinimal
	Mode           string         `long:"mode" env:"MODE" description:"init | migrate | reset"`
	Directory      string         `long:"dir" env:"DIR" description:"Directory containing all the migration directories to migrate" required:"true"`
	Logging        *logging.Opts  `group:"Logging" namespace:"logging" env-namespace:"LOGGING"`
	Postgres       *postgres.Opts `group:"Postgres" namespace:"postgres" env-namespace:"POSTGRES"`
	TargetPostgres *postgres.Opts `group:"Target Postgres" namespace:"target-postgres" env-namespace:"TARGET_POSTGRES"`
}

func main() {
	ctx := context.Background()
	if err := run(ctx); err != nil {
		slog.ErrorContext(ctx, "running", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	optsMinimal := optsMinimal{}
	if err := flags.Parse(&optsMinimal, flags.IgnoreUnknown); err != nil {
		return err
	}
	if optsMinimal.TargetNamespace != "" {
		targetPrefix := strings.ToUpper(strings.ReplaceAll(optsMinimal.TargetNamespace, "-", "_")) + "_POSTGRES"
		postgresOptsType := reflect.TypeOf(postgres.Opts{})
		for i := range postgresOptsType.NumField() {
			suffix := postgresOptsType.Field(i).Tag.Get("env")
			if suffix == "" {
				continue
			}
			key := "TARGET_POSTGRES_" + suffix
			if os.Getenv(key) == "" {
				if value := os.Getenv(targetPrefix + "_" + suffix); value != "" {
					os.Setenv(key, value)
				}
			}
		}
	}

	if err := flags.Parse(&opts); err != nil {
		return err
	}
	if err := logging.Init(opts.Logging); err != nil {
		return err
	}

	switch opts.Mode {
	case "init":
		return runInit(ctx)
	case "migrate":
		return runMigrate(ctx, opts.Directory)
	case "reset":
		return runReset(ctx)
	default:
		return fmt.Errorf("unknown mode: %s", opts.Mode)
	}
}

func runInit(ctx context.Context) error {
	postgresClient := postgres.NewClient(opts.Postgres)
	if err := postgresClient.Start(ctx); err != nil {
		return fmt.Errorf("starting postgres client: %w", err)
	}
	defer postgresClient.Close()

	m := migrator.NewMigrator(postgresClient)
	return m.InitializeDatabase(ctx, opts.TargetPostgres.Database, opts.TargetPostgres.User, opts.TargetPostgres.Password, opts.Postgres.User, opts.TargetPostgres.IAM)
}

func runMigrate(ctx context.Context, databaseDirectory string) error {
	postgresClient := postgres.NewClient(opts.TargetPostgres)
	if err := postgresClient.Start(ctx); err != nil {
		return fmt.Errorf("starting postgres client: %w", err)
	}
	defer postgresClient.Close()

	m := migrator.NewMigrator(postgresClient)
	return m.RunMigrations(ctx, os.ReadFile, databaseDirectory)
}

// runReset drops what the migrations created: the schemas the target user owns, whole, and every table of public (the
// migration ledger among them).
func runReset(ctx context.Context) error {
	postgresClient := postgres.NewClient(opts.TargetPostgres)
	if err := postgresClient.Start(ctx); err != nil {
		return fmt.Errorf("starting postgres client: %w", err)
	}
	defer postgresClient.Close()

	schemas, err := queryNames(ctx, postgresClient, `
    SELECT nspname
    FROM pg_namespace
    WHERE nspowner = current_user::regrole AND nspname <> 'public'
  `)
	if err != nil {
		return fmt.Errorf("querying schemas: %w", err)
	}
	for _, schema := range schemas {
		if _, err := postgresClient.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS "%s" CASCADE`, strings.ReplaceAll(schema, `"`, `""`))); err != nil {
			return fmt.Errorf("dropping schema %s: %w", schema, err)
		}
		slog.InfoContext(ctx, "dropped schema", "schema", schema)
	}
	tables, err := queryNames(ctx, postgresClient, `
    SELECT tablename
    FROM pg_tables
    WHERE schemaname = 'public'
  `)
	if err != nil {
		return fmt.Errorf("querying tables: %w", err)
	}
	for _, table := range tables {
		query := fmt.Sprintf("DROP TABLE IF EXISTS %s CASCADE", table)
		if _, err := postgresClient.Exec(ctx, query); err != nil {
			return fmt.Errorf("dropping table %s: %w", table, err)
		}
		slog.InfoContext(ctx, "dropped table", "table", table)
	}

	slog.InfoContext(ctx, "reset complete", "schemas_dropped", len(schemas), "tables_dropped", len(tables))
	return nil
}

// queryNames returns the one text column of a query's rows.
func queryNames(ctx context.Context, postgresClient *postgres.Client, query string) ([]string, error) {
	rows, err := postgresClient.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}
