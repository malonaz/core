// Package repo is the repository niwa tends: its root, its configuration and its tools.
package repo

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/mod/modfile"

	"github.com/malonaz/core/tools/niwa/config"
)

// Repo is a repository and the tools to work on it.
type Repo struct {
	// Root is the repository's absolute path.
	Root string
	// Module is go.mod's module path.
	Module string
	// Config is the repository's niwa.yaml.
	Config *config.Config

	goTool        string
	gofmtTool     string
	bufTool       string
	apiLinterTool string
}

// Open opens the repository at root with the given go, gofmt, buf and api-linter binaries.
func Open(root, goTool, gofmtTool, bufTool, apiLinterTool string) (*Repo, error) {
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	goMod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		return nil, fmt.Errorf("%s is not a Go module root: %w", root, err)
	}
	configuration, err := config.Load(root)
	if err != nil {
		return nil, err
	}
	return &Repo{
		Root:          root,
		Module:        modfile.ModulePath(goMod),
		Config:        configuration,
		goTool:        absolute(goTool),
		gofmtTool:     absolute(gofmtTool),
		bufTool:       absolute(bufTool),
		apiLinterTool: absolute(apiLinterTool),
	}, nil
}

// Path joins elements onto the repository's root.
func (r *Repo) Path(elements ...string) string {
	return filepath.Join(append([]string{r.Root}, elements...)...)
}

// GoTool returns the resolved go binary path.
func (r *Repo) GoTool() string {
	return r.goTool
}

// SetGoTool updates the go binary path used by Go and analysis tasks.
func (r *Repo) SetGoTool(goTool string) {
	r.goTool = absolute(goTool)
}

// Go runs the go tool.
func (r *Repo) Go(ctx context.Context, args ...string) ([]byte, error) {
	return r.run(ctx, nil, r.goTool, args...)
}

// GoEnv runs the go tool with extra environment variables, such as another GOOS.
func (r *Repo) GoEnv(ctx context.Context, env []string, args ...string) ([]byte, error) {
	return r.run(ctx, env, r.goTool, args...)
}

// Gofmt runs gofmt.
func (r *Repo) Gofmt(ctx context.Context, args ...string) ([]byte, error) {
	return r.run(ctx, nil, r.gofmtTool, args...)
}

// Buf runs buf.
func (r *Repo) Buf(ctx context.Context, args ...string) ([]byte, error) {
	return r.run(ctx, nil, r.bufTool, args...)
}

// BufInDir runs buf in dir rather than the repository root.
func (r *Repo) BufInDir(ctx context.Context, dir string, args ...string) ([]byte, error) {
	return r.runInDir(ctx, dir, nil, r.bufTool, args...)
}

// APILinter runs api-linter.
func (r *Repo) APILinter(ctx context.Context, args ...string) ([]byte, error) {
	return r.run(ctx, nil, r.apiLinterTool, args...)
}

// Plz runs please.
func (r *Repo) Plz(ctx context.Context, args ...string) ([]byte, error) {
	return r.run(ctx, nil, "plz", args...)
}

// Git runs git.
func (r *Repo) Git(ctx context.Context, args ...string) ([]byte, error) {
	return r.run(ctx, nil, "git", args...)
}

// Shell runs a shell command.
func (r *Repo) Shell(ctx context.Context, command string) ([]byte, error) {
	return r.run(ctx, nil, "sh", "-c", command)
}

// Files lists the files git tracks or would track matching the patterns, relative to the root.
func (r *Repo) Files(ctx context.Context, patterns ...string) ([]string, error) {
	present, err := r.gitFiles(ctx, append([]string{"--cached", "--others", "--exclude-standard", "--"}, patterns...)...)
	if err != nil {
		return nil, err
	}
	// Deleted but not yet staged files are still listed as cached.
	deleted, err := r.gitFiles(ctx, append([]string{"--deleted", "--"}, patterns...)...)
	if err != nil {
		return nil, err
	}
	deletedSet := make(map[string]bool, len(deleted))
	for _, file := range deleted {
		deletedSet[file] = true
	}
	return slices.DeleteFunc(present, func(file string) bool { return deletedSet[file] }), nil
}

// MergeBase is the merge-base with origin/master, which CI keeps formatted, linted and generated.
// It is empty in CI, which checks everything, or without an origin/master to compare against.
func (r *Repo) MergeBase(ctx context.Context) string {
	if os.Getenv("CI") != "" {
		return ""
	}
	base, err := r.Git(ctx, "merge-base", "HEAD", "origin/master")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(base))
}

// ChangedFiles lists the Files changed since the MergeBase, or all of them without one.
func (r *Repo) ChangedFiles(ctx context.Context, patterns ...string) ([]string, error) {
	files, err := r.Files(ctx, patterns...)
	base := r.MergeBase(ctx)
	if err != nil || base == "" {
		return files, err
	}
	// Untracked files are in no diff.
	changed, err := r.gitFiles(ctx, append([]string{"--others", "--exclude-standard", "--"}, patterns...)...)
	if err != nil {
		return nil, err
	}
	diff, err := r.Git(ctx, append([]string{"diff", "--name-only", "-z", base, "--"}, patterns...)...)
	if err != nil {
		return nil, err
	}
	changed = append(changed, strings.FieldsFunc(string(diff), func(c rune) bool { return c == 0 })...)
	changedSet := make(map[string]bool, len(changed))
	for _, file := range changed {
		changedSet[file] = true
	}
	// Files leaves out the deleted ones the diff lists.
	return slices.DeleteFunc(files, func(file string) bool { return !changedSet[file] }), nil
}

func (r *Repo) gitFiles(ctx context.Context, args ...string) ([]string, error) {
	output, err := r.Git(ctx, append([]string{"ls-files", "-z"}, args...)...)
	if err != nil {
		return nil, err
	}
	return strings.FieldsFunc(string(output), func(c rune) bool { return c == 0 }), nil
}

// run runs a command at the root, returning its stdout or an error carrying its stderr.
func (r *Repo) run(ctx context.Context, env []string, name string, args ...string) ([]byte, error) {
	return r.runInDir(ctx, r.Root, env, name, args...)
}

func (r *Repo) runInDir(ctx context.Context, dir string, env []string, name string, args ...string) ([]byte, error) {
	var stdout, stderr bytes.Buffer
	command := exec.CommandContext(ctx, name, args...)
	command.Dir = dir
	command.Stdout = &stdout
	command.Stderr = &stderr
	command.Env = os.Environ()
	// Shadow any system go: dependencies resolve with the toolchain we compile with. Only tidy is
	// given one; lint and codegen run without a toolchain.
	if filepath.IsAbs(r.goTool) {
		command.Env = append(command.Env, "PATH="+filepath.Dir(r.goTool)+string(os.PathListSeparator)+os.Getenv("PATH"))
	}
	command.Env = append(command.Env, env...)
	if err := command.Run(); err != nil {
		// Linters report on stdout, everything else on stderr: the failure carries both.
		output := strings.TrimSpace(quiet(stderr.String()) + "\n" + stdout.String())
		subcommand := ""
		if len(args) > 0 {
			subcommand = " " + args[0]
		}
		return nil, fmt.Errorf("%s%s: %w\n%s", filepath.Base(name), subcommand, err, output)
	}
	return stdout.Bytes(), nil
}

// quiet drops go's symlink warnings: app/'s node_modules links are not Go packages.
func quiet(stderr string) string {
	var lines []string
	for _, line := range strings.Split(strings.TrimSpace(stderr), "\n") {
		if !strings.HasPrefix(line, "warning: ignoring symlink ") {
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, "\n")
}

// absolute resolves a tool given by path, leaving one looked up on PATH as is.
func absolute(tool string) string {
	if !strings.ContainsRune(tool, filepath.Separator) {
		return tool
	}
	if path, err := filepath.Abs(tool); err == nil {
		return path
	}
	return tool
}
