// Package runner wraps external command execution behind a testable interface.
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

// Command describes a subprocess invocation.
type Command struct {
	Name   string
	Args   []string
	Dir    string
	Env    []string
	Stdin  string
	Stream bool
}

// Runner executes external commands.
type Runner interface {
	Run(ctx context.Context, command Command) (string, error)
}

// Exec runs real subprocesses via os/exec.
type Exec struct{}

// Run executes the command and returns stdout (or combined output on error).
func (Exec) Run(ctx context.Context, command Command) (string, error) {
	execCommand := exec.CommandContext(ctx, command.Name, command.Args...)
	if command.Dir != "" {
		execCommand.Dir = command.Dir
	}
	if len(command.Env) > 0 {
		execCommand.Env = append(os.Environ(), command.Env...)
	}
	if command.Stdin != "" {
		execCommand.Stdin = strings.NewReader(command.Stdin)
	}

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	if command.Stream {
		execCommand.Stdout = io.MultiWriter(&stdout, os.Stdout)
		execCommand.Stderr = io.MultiWriter(&stderr, os.Stderr)
	} else {
		execCommand.Stdout = &stdout
		execCommand.Stderr = &stderr
	}

	if err := execCommand.Run(); err != nil {
		if stderr.Len() > 0 {
			return stdout.String(), fmt.Errorf("%s %s: %w: %s", command.Name, strings.Join(command.Args, " "), err, strings.TrimSpace(stderr.String()))
		}
		return stdout.String(), fmt.Errorf("%s %s: %w", command.Name, strings.Join(command.Args, " "), err)
	}
	return stdout.String(), nil
}

// Func adapts a function to Runner for unit tests.
type Func func(ctx context.Context, command Command) (string, error)

// Run invokes the underlying function.
func (runFunc Func) Run(ctx context.Context, command Command) (string, error) {
	return runFunc(ctx, command)
}
