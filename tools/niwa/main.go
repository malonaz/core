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
	"github.com/malonaz/core/tools/niwa/golint"
	"github.com/malonaz/core/tools/niwa/gomod"
	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

var opts struct {
	Go            string `long:"go" description:"The go tool to resolve modules with (tidy). Defaults to matching host go or plz toolchain."`
	GoVersionFile string `long:"go-version-file" description:"File holding the expected GOVERSION; reuses host go when it matches instead of downloading the plz toolchain."`
	Gofmt         string `long:"gofmt" description:"The gofmt to format with, from the same Go release." default:"gofmt"`
	Buf           string `long:"buf" description:"The buf tool." default:"buf"`
	APILinter     string `long:"api-linter" description:"The api-linter tool." default:"api-linter"`
	Base          string `long:"base" env:"NIWA_BREAKING_BASE" description:"Base git ref for buf breaking." default:"origin/master"`
	// Agent workspaces read the committed copies; IDEs read plz-out/gen too, which it leaves stale.
	ChangedCodegen bool `long:"changed-codegen" env:"NIWA_CHANGED_CODEGEN" description:"Outside CI, build only the codegen targets changed since origin/master."`
	Args           struct {
		Command string `positional-arg-name:"command" description:"lint | tidy | codegen | breaking" required:"true"`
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
	goTool := opts.Go
	if goTool == "" {
		goTool = "go"
	}
	r, err := repo.Open(".", goTool, opts.Gofmt, opts.Buf, opts.APILinter)
	if err != nil {
		return err
	}
	needsGo := opts.Args.Command == "tidy" || (opts.Args.Command == "lint" && r.Config.Lint.Go != nil)
	if opts.Go == "" && needsGo {
		resolved, err := repo.ResolveGo(ctx, ".", opts.GoVersionFile)
		if err != nil {
			return err
		}
		r.SetGoTool(resolved)
	}
	// Codegen builds the formatted protos; everything after it reads its outputs.
	uncommitted := r.Config.Codegen.Uncommitted
	codegenOptions := codegen.Options{
		Changed: opts.ChangedCodegen,
		Copy:    true,
	}
	if opts.Args.Command == "lint" && uncommitted {
		codegenOptions.Copy = false
		codegenOptions.LintOnly = true
	}
	generated := codegen.New(r, codegenOptions)
	formatProto, generate := format.Proto(r), generated.Step()
	goStep := format.Go(r)
	if r.Config.Lint.Go != nil {
		// Sequence go lint after gofmt so gofmt -w never mutates files while golint reads them.
		goStep = pipeline.Sequence(goStep, golint.Step(r))
	}
	maintain := pipeline.Parallel(
		buildfile.Step(r, generated.Source),
		goStep,
		format.LintProto(r),
		format.APILintProto(r),
		format.AdvisoryBreakingProto(r, opts.Base),
	)
	nameToCommand := map[string]pipeline.Step{
		"lint": lint(r, formatProto, generate, maintain),
		// Modules come after codegen: generated code (onyx mains, protos) imports packages too.
		"tidy":     lint(r, formatProto, generate, gomod.Step(r, generated.CopiedGoFiles), maintain),
		"codegen":  generate,
		"breaking": format.BreakingProto(r, opts.Base),
	}
	command, ok := nameToCommand[opts.Args.Command]
	if !ok {
		return fmt.Errorf("unknown command %q: want lint, tidy, codegen or breaking", opts.Args.Command)
	}
	return pipeline.Run(ctx, command)
}

// lint runs steps in sequence, alongside niwa.yaml's lint commands.
func lint(r *repo.Repo, steps ...pipeline.Step) pipeline.Step {
	parallel := []pipeline.Step{pipeline.Sequence(steps...)}
	for name, command := range r.Config.Lint.Commands {
		parallel = append(parallel, pipeline.Task(name, func(ctx context.Context) (string, error) {
			_, err := r.Shell(ctx, command)
			return "", err
		}))
	}
	return pipeline.Parallel(parallel...)
}
