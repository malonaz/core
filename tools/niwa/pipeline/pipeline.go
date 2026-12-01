// Package pipeline composes niwa's work out of tasks run in sequence or in parallel, each reported
// on one line as it finishes.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/term"
)

// ErrFailed is Run's error: the failing tasks already printed why.
var ErrFailed = errors.New("failed")

// Step is a unit of work: a task, or steps composed in sequence or in parallel.
type Step interface {
	run(ctx context.Context, printer *printer) error
}

// Task is a named step; run returns a short summary of what it changed.
func Task(name string, run func(ctx context.Context) (string, error)) Step {
	return task{name: name, fn: run}
}

// Sequence runs steps one after the other, stopping at the first failure.
func Sequence(steps ...Step) Step {
	return sequence(steps)
}

// Parallel runs steps concurrently; one failing does not stop the others.
func Parallel(steps ...Step) Step {
	return parallel(steps)
}

// Run runs step, printing each task as it finishes. It fails if any task did.
func Run(ctx context.Context, step Step) error {
	return step.run(ctx, newPrinter(os.Stdout))
}

type task struct {
	name string
	fn   func(ctx context.Context) (string, error)
}

func (t task) run(ctx context.Context, printer *printer) error {
	start := time.Now()
	summary, err := t.fn(ctx)
	printer.print(t.name, time.Since(start), summary, err)
	if err != nil {
		return ErrFailed
	}
	return nil
}

type sequence []Step

func (s sequence) run(ctx context.Context, printer *printer) error {
	for _, step := range s {
		if err := step.run(ctx, printer); err != nil {
			return err
		}
	}
	return nil
}

type parallel []Step

func (p parallel) run(ctx context.Context, printer *printer) error {
	var eg errgroup.Group
	for _, step := range p {
		eg.Go(func() error { return step.run(ctx, printer) })
	}
	return eg.Wait()
}

// printer writes one line per finished task, colored on a terminal.
type printer struct {
	mutex  sync.Mutex
	writer io.Writer
	color  bool
}

func newPrinter(file *os.File) *printer {
	return &printer{writer: file, color: term.IsTerminal(int(file.Fd()))}
}

func (p *printer) print(name string, duration time.Duration, summary string, err error) {
	mark, detail := p.paint("✓", green), summary
	if err != nil {
		mark, detail = p.paint("✗", red), ""
	}
	elapsed := p.paint(fmt.Sprintf("%5.2fs", duration.Seconds()), dim)
	line := strings.TrimRight(fmt.Sprintf("%s %-12s %s  %s", mark, name, elapsed, detail), " ")

	p.mutex.Lock()
	defer p.mutex.Unlock()
	fmt.Fprintln(p.writer, line)
	if err != nil {
		for _, errorLine := range strings.Split(strings.TrimSpace(err.Error()), "\n") {
			fmt.Fprintln(p.writer, p.paint("  │ ", red)+errorLine)
		}
	}
}

const (
	green = "32"
	red   = "31"
	dim   = "2"
)

func (p *printer) paint(text, color string) string {
	if !p.color {
		return text
	}
	return "\x1b[" + color + "m" + text + "\x1b[0m"
}
