package main

import (
	"context"
	"fmt"
	"os"

	"github.com/malonaz/core/go/binary"
	"github.com/malonaz/core/go/logging"
)

// setup creates the scheduler's database and role if missing, then applies its migrations: deployed from
// /etc/scheduler/migrations, locally from the build's.
func setup(ctx context.Context) error {
	loggingOpts := &logging.Opts{
		Level:  opts.Logging.Level,
		Format: logging.FormatRaw,
	}
	rawLogger, err := logging.NewLogger(loggingOpts)
	if err != nil {
		return fmt.Errorf("instantiating raw logger: %w", err)
	}
	binPath, dir := "postgres-migrator", "/etc/scheduler/migrations"
	if os.Getenv("ENV") == "" {
		binPath, dir = "plz-out/bin/cmd/postgres-migrator/postgres-migrator", "plz-out/gen/go/scheduler/migrations"
	}
	for _, mode := range []string{"init", "migrate"} {
		job := binary.MustNew(
			binPath,
			fmt.Sprintf("--logging.format=%s", opts.Logging.Format),
			"--logging.field=binary:scheduler",
			"--mode", mode,
			"--target-namespace", "scheduler",
			"--dir", dir,
		).WithLogger(rawLogger).AsJob()
		if err := job.Run(); err != nil {
			return fmt.Errorf("running the scheduler db %s: %w", mode, err)
		}
	}
	return nil
}
