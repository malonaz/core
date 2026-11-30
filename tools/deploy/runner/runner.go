// Package runner runs the commands a deploy shells out to (git, plz, aws and kubectl), behind an
// interface tests fake.
package runner

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
)

// Command is a command to run.
type Command struct {
	// Name of the binary.
	Name string
	// Args of the binary.
	Args []string
	// Env vars added to the process' own.
	Env []string
	// Stdin of the command; none is /dev/null.
	Stdin []byte
	// Quiet keeps the command's stderr out of the deploy's, e.g. an expected failure.
	Quiet bool
}

// String returns the command line.
func (c Command) String() string {
	return strings.Join(append([]string{c.Name}, c.Args...), " ")
}

// Runner runs commands.
type Runner interface {
	// Run runs the command and returns its stdout.
	Run(ctx context.Context, command Command) (string, error)
}

// Func is a Runner calling itself.
type Func func(ctx context.Context, command Command) (string, error)

// Run implements Runner.
func (f Func) Run(ctx context.Context, command Command) (string, error) {
	return f(ctx, command)
}

// Exec runs commands as processes, their stderr streamed to the deploy's.
type Exec struct{}

// Run implements Runner.
func (Exec) Run(ctx context.Context, command Command) (string, error) {
	cmd := exec.CommandContext(ctx, command.Name, command.Args...)
	cmd.Env = append(os.Environ(), command.Env...)
	if command.Stdin != nil {
		cmd.Stdin = bytes.NewReader(command.Stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if !command.Quiet {
		cmd.Stderr = io.MultiWriter(os.Stderr, &stderr)
	}
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("%s: %w: %s", command, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}
