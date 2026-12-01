// Package format formats and lints the repository's Go and protobuf sources.
package format

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// Go simplifies and formats every Go file.
func Go(r *repo.Repo) pipeline.Step {
	return pipeline.Task("gofmt", func(ctx context.Context) (string, error) {
		files, err := r.Files(ctx, "*.go")
		if err != nil {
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

// Proto formats then lints every protobuf file with buf, under the repository's buf.yaml or
// defaultConfig when it has none.
func Proto(r *repo.Repo, defaultConfig string) pipeline.Step {
	config := r.Path("buf.yaml")
	if _, err := os.Stat(config); err != nil {
		config = defaultConfig
	}
	var files []string
	bufArgs := func(command string, args ...string) []string {
		args = append([]string{command, "--config", config, "--exclude-path", "plz-out"}, args...)
		for _, file := range files {
			args = append(args, "--path", file)
		}
		return args
	}
	return pipeline.Sequence(
		pipeline.Task("buf format", func(ctx context.Context) (string, error) {
			var err error
			if files, err = r.Files(ctx, "*.proto"); err != nil || len(files) == 0 {
				return "", err
			}
			output, err := r.Buf(ctx, bufArgs("format", "--write", "--diff")...)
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
		}),
		pipeline.Task("buf lint", func(ctx context.Context) (string, error) {
			if len(files) == 0 {
				return "", nil
			}
			if _, err := r.Buf(ctx, bufArgs("lint", "--error-format", "text")...); err != nil {
				return "", err
			}
			return fmt.Sprintf("%d files", len(files)), nil
		}),
	)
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
