// Niwa tends a repository's derived files: the third-party Go rules, the deps of every Go rule,
// the copies of generated code, and the formatting of Go and protobuf sources.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/malonaz/core/go/flags"
	"github.com/malonaz/core/tools/niwa/buildfile"
	"github.com/malonaz/core/tools/niwa/codegen"
	"github.com/malonaz/core/tools/niwa/format"
	"github.com/malonaz/core/tools/niwa/gomod"
	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

var opts struct {
	Go        string `long:"go" description:"The go tool to resolve and format with." default:"go"`
	Buf       string `long:"buf" description:"The buf tool." default:"buf"`
	BufConfig string `long:"buf-config" description:"The buf.yaml of a repository without its own."`
	Args      struct {
		Command string `positional-arg-name:"command" description:"lint | tidy | codegen" required:"true"`
	} `positional-args:"yes"`
}

func main() {
	if err := flags.Parse(&opts); err != nil {
		os.Exit(1)
	}
	if err := run(context.Background()); err != nil {
		if !errors.Is(err, pipeline.ErrFailed) {
			fmt.Fprintln(os.Stderr, err)
		}
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	r, err := repo.Open(".", opts.Go, opts.Buf)
	if err != nil {
		return err
	}
	lint := pipeline.Parallel(append(
		commands(r),
		pipeline.Sequence(codegen.Step(r), pipeline.Parallel(buildfile.Step(r), format.Go(r))),
		format.Proto(r, opts.BufConfig),
	)...)
	commands := map[string]pipeline.Step{
		"lint":    lint,
		"tidy":    pipeline.Sequence(gomod.Step(r), lint),
		"codegen": codegen.Step(r),
	}
	command, ok := commands[opts.Args.Command]
	if !ok {
		return fmt.Errorf("unknown command %q: want lint, tidy or codegen", opts.Args.Command)
	}
	return pipeline.Run(ctx, command)
}

// commands are the repository's own lint commands from niwa.yaml.
func commands(r *repo.Repo) []pipeline.Step {
	var steps []pipeline.Step
	for name, command := range r.Config.Lint.Commands {
		steps = append(steps, pipeline.Task(name, func(ctx context.Context) (string, error) {
			_, err := r.Shell(ctx, command)
			return "", err
		}))
	}
	return steps
}
