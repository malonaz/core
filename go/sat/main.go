package sat

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"testing"
)

// The variables Please exports for a sat's named `data` entries (lores/testing/sat).
const (
	// applicationDataVariable names an assembled layout the SUTs run from, when they need one.
	applicationDataVariable = "DATA_APP"
	// postgresDataVariable names the relocatable postgres distribution core's test server runs.
	postgresDataVariable = "DATA_POSTGRES"
	// migratorDataVariable names the postgres-migrator binary that sets up Config.Databases.
	migratorDataVariable = "DATA_MIGRATOR"
)

// logTail bounds what a failed run prints of the SAT's log: Please holds a test's whole output in
// memory, and a full debug log exhausts a small machine.
const logTail = 4 << 20

// Main is a sat's TestMain. It starts the environment config describes, runs setup (connecting
// the tests' clients, adding checks), runs the tests and then the checks, tears everything down in
// reverse order and exits with the tests' code. A failed setup, run or check prints the tail of
// the SAT's log.
//
// Anything the config itself depends on (a fake's URL, a directory) is made in TestMain before
// calling Main, from the test root.
func Main(m *testing.M, config *Config, setup func(ctx context.Context, s *SAT) error) {
	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(gcPercent)
	}
	os.Exit(newSAT(config).main(m, setup))
}

func (s *SAT) main(m *testing.M, setup func(ctx context.Context, s *SAT) error) (code int) {
	ctx := context.Background()
	var err error
	defer func() {
		recovered := recover()
		s.cleanup()
		if recovered != nil || err != nil || code != 0 {
			if err := s.printLog(os.Stdout, logTail); err != nil {
				fmt.Fprintln(os.Stderr, "printing the SAT's log:", err)
			}
		}
		// After the log's tail, where it is not buried.
		if err != nil {
			fmt.Fprintln(os.Stderr, "sat:", err)
		}
		if recovered != nil {
			panic(recovered)
		}
	}()
	if err = s.enterLayout(); err != nil {
		return 1
	}
	if err = s.start(ctx); err != nil {
		return 1
	}
	if setup != nil {
		if err = setup(ctx, s); err != nil {
			return 1
		}
	}
	code = m.Run()
	// Run after failed tests too: what they find explains failures.
	if err = s.check(); err != nil && code == 0 {
		code = 1
	}
	return code
}

// check runs every check, so that one failing does not hide the next.
func (s *SAT) check() error {
	var errs []error
	for _, check := range s.checks {
		if err := check(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// enterLayout resolves the data Please staged relative to the test root, then changes into the
// application layout when there is one, back again on cleanup.
func (s *SAT) enterLayout() error {
	for _, variable := range []string{postgresDataVariable, migratorDataVariable} {
		path := os.Getenv(variable)
		if path == "" {
			continue
		}
		absolutePath, err := filepath.Abs(path)
		if err != nil {
			return fmt.Errorf("resolving %s: %w", variable, err)
		}
		os.Setenv(variable, absolutePath)
	}
	application := os.Getenv(applicationDataVariable)
	if application == "" {
		return nil
	}
	testDirectory, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("resolving the test directory: %w", err)
	}
	if err := os.Chdir(application); err != nil {
		return fmt.Errorf("changing into %s: %w", applicationDataVariable, err)
	}
	s.AddCleanup(func() { os.Chdir(testDirectory) })
	return nil
}
