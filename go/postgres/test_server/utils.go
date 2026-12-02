package testserver

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
)

// postgresBinaryDirEnv names the directory of a postgres distribution's binaries, for tests that
// ship their own (core's, with contrib extensions) rather than relying on the host's.
const postgresBinaryDirEnv = "POSTGRES_BINARY_DIR"

// getPostgresBinaryDir returns the directory holding postgres, initdb and pg_ctl: $POSTGRES_BINARY_DIR,
// else that of the postgres on PATH.
func getPostgresBinaryDir() string {
	if directory := os.Getenv(postgresBinaryDirEnv); directory != "" {
		// Absolute: postgres is started from another working directory.
		directory, err := filepath.Abs(directory)
		if err != nil {
			panic(fmt.Errorf("resolving %s: %w", postgresBinaryDirEnv, err))
		}
		return directory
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
