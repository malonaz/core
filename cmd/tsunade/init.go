package main

import (
	"context"
	"fmt"
	"os"

	"github.com/malonaz/core/go/binary"
	"github.com/malonaz/core/go/logging"
)

// database is a namespace of postgres flags (`{namespace}-postgres`) and its migrations. ai and agent share tsunade's
// one database: their tables and the migration ledger's directories never collide.
type database struct {
	namespace string
	// directory holds the migrations in the repository, built under plz-out/gen; deployed, they are at
	// /etc/tsunade/migrations/{namespace}.
	directory string
}

var databases = []database{
	{namespace: "ai", directory: "go/ai/migrations"},
	{namespace: "agent", directory: "go/ai/agent/migrations"},
}

func setup(ctx context.Context) error {
	loggingOpts := &logging.Opts{
		Level:  opts.Logging.Level,
		Format: logging.FormatRaw,
	}
	rawLogger, err := logging.NewLogger(loggingOpts)
	if err != nil {
		return fmt.Errorf("instantiating raw logger: %w", err)
	}

	env := os.Getenv("ENV")
	binPath := "postgres-migrator"
	if env == "" {
		binPath = "plz-out/bin/cmd/postgres-migrator/postgres-migrator"
	}
	for _, database := range databases {
		dir := "/etc/tsunade/migrations/" + database.namespace
		if env == "" {
			dir = "plz-out/gen/" + database.directory
		}
		initializer := binary.MustNew(
			binPath,
			fmt.Sprintf("--logging.format=%s", opts.Logging.Format),
			fmt.Sprintf("--logging.field=binary:%s", database.namespace),
			"--mode", "init",
			"--target-namespace", database.namespace,
			"--dir", dir,
		).WithLogger(rawLogger).AsJob()
		migrator := binary.MustNew(
			binPath,
			fmt.Sprintf("--logging.format=%s", opts.Logging.Format),
			fmt.Sprintf("--logging.field=binary:%s", database.namespace),
			"--mode", "migrate",
			"--target-namespace", database.namespace,
			"--dir", dir,
		).WithLogger(rawLogger).AsJob()

		if err := initializer.Run(); err != nil {
			return fmt.Errorf("running %s db initializer: %w", database.namespace, err)
		}
		if err := migrator.Run(); err != nil {
			return fmt.Errorf("running %s db migrator: %w", database.namespace, err)
		}
	}
	return nil
}
