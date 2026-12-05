// Package format formats and lints the repository's Go and protobuf sources.
package format

import (
	"context"
	_ "embed"
	"fmt"
	"os"
	"strings"

	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// defaultBufConfig configures buf in a repository without its own buf.yaml. Passed as data: niwa
// runs without its plz data, e.g. baked into an agent workspace.
//
//go:embed buf.yaml
var defaultBufConfig string

// Go simplifies and formats the changed Go files.
func Go(r *repo.Repo) pipeline.Step {
	return pipeline.Task("gofmt", func(ctx context.Context) (string, error) {
		files, err := r.ChangedFiles(ctx, "*.go")
		// gofmt given no files formats stdin.
		if err != nil || len(files) == 0 {
			return "", err
		}
		// gofmt formats its files concurrently: one process beats a fan-out.
		output, err := r.Gofmt(ctx, append([]string{"-l", "-s", "-w"}, files...)...)
		if err != nil {
			return "", err
		}
		return changed(len(lines(output)), len(files)), nil
	})
}

// Proto formats the changed protobuf files with buf.
func Proto(r *repo.Repo) pipeline.Step {
	return pipeline.Task("buf format", func(ctx context.Context) (string, error) {
		files, args, err := bufArgs(ctx, r, "format", "--write", "--diff")
		if err != nil || len(files) == 0 {
			return "", err
		}
		output, err := r.Buf(ctx, args...)
		if err != nil {
			return "", err
		}
		formatted := 0
		for _, line := range lines(output) {
			if strings.HasPrefix(line, "diff ") {
				formatted++
			}
		}
		return changed(formatted, len(files)), nil
	})
}

// LintProto lints the changed protobuf files with buf. Imports resolve from plz-out/gen: run it after codegen.
func LintProto(r *repo.Repo) pipeline.Step {
	return pipeline.Task("buf lint", func(ctx context.Context) (string, error) {
		files, args, err := bufArgs(ctx, r, "lint", "--error-format", "text")
		if err != nil || len(files) == 0 {
			return "", err
		}
		if _, err := r.Buf(ctx, args...); err != nil {
			return "", err
		}
		return fmt.Sprintf("%d files", len(files)), nil
	})
}

// bufArgs lists the changed protobuf files and the arguments running a buf command on them, under the
// repository's buf.yaml or defaultBufConfig when it has none.
func bufArgs(ctx context.Context, r *repo.Repo, command string, flags ...string) ([]string, []string, error) {
	files, err := r.ChangedFiles(ctx, "*.proto")
	if err != nil {
		return nil, nil, err
	}
	bufConfig := r.Path("buf.yaml")
	if _, err := os.Stat(bufConfig); err != nil {
		bufConfig = defaultBufConfig
	}
	args := append([]string{command, "--config", bufConfig, "--exclude-path", "plz-out"}, flags...)
	for _, file := range files {
		args = append(args, "--path", file)
	}
	return files, args, nil
}

func changed(count, total int) string {
	if count == 0 {
		return fmt.Sprintf("%d files", total)
	}
	return fmt.Sprintf("%d files, %d formatted", total, count)
}

func lines(output []byte) []string {
	return strings.FieldsFunc(string(output), func(r rune) bool { return r == '\n' })
}
