package testserver

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
)

// postgresDataVariable holds the relocatable postgres a test takes as `postgres` data
// (//third_party/misc/postgres), so it doesn't depend on one installed on the host.
const postgresDataVariable = "DATA_POSTGRES"

// getPostgresBinaryDir returns $DATA_POSTGRES/bin if set, else the directory of `postgres` on PATH.
func getPostgresBinaryDir() string {
	if postgresData := os.Getenv(postgresDataVariable); postgresData != "" {
		postgresBinaryDir, err := filepath.Abs(filepath.Join(postgresData, "bin"))
		if err != nil {
			panic(fmt.Errorf("resolving the postgres binaries: %w", err))
		}
		return postgresBinaryDir
	}
	postgres, err := exec.LookPath("postgres")
	if err != nil {
		panic(fmt.Errorf("looking up postgres on PATH: %w", err))
	}
	postgres, err = filepath.EvalSymlinks(postgres)
	if err != nil {
		panic(fmt.Errorf("resolving postgres path"))
	}
	return filepath.Dir(postgres)
}
