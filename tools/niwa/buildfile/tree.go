package buildfile

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/bazelbuild/buildtools/build"
	"golang.org/x/sync/errgroup"
)

// buildFileNames are the names a BUILD file may have; niwa creates the first.
var buildFileNames = []string{"BUILD.plz", "BUILD"}

// pkg is a directory of the repository: its BUILD file and its Go files.
type pkg struct {
	// dir is the directory relative to the root, "" for the root.
	dir string
	// buildFile is the BUILD file's path relative to the root, where it is created when there is none.
	buildFile string
	// content is the BUILD file as read, nil when there is none.
	content []byte
	file    *build.File
	// fileSet holds the names of the directory's files.
	fileSet map[string]bool
	// hasGoFile is set when the directory holds a Go file, building on this platform or not.
	hasGoFile bool
	// nameToSource holds the Go files that build on this platform.
	nameToSource map[string]*source
	// targetSet holds the names of the rules an import may resolve to: all but tests.
	targetSet map[string]bool
	// hasGoRule is set when the BUILD file holds a Go rule.
	hasGoRule bool
	// ruleToGenerator holds the rules generating Go code.
	ruleToGenerator map[string]generator
}

// hasGo reports whether the package holds Go code or rules: Go files, rules generating them, or
// Go rules whose files may be gone.
func (p *pkg) hasGo() bool {
	return p.hasGoFile || p.hasGoRule || len(p.ruleToGenerator) > 0
}

// scan reads the packages of files, the repository's paths relative to root, the third party aside:
// every directory holding a BUILD file or a Go file.
func scan(ctx context.Context, root string, files []string, thirdParty string) (map[string]*pkg, error) {
	dirToPkg := map[string]*pkg{}
	for _, file := range files {
		if hasPathPrefix(file, thirdParty) {
			continue
		}
		dir, name := path.Split(file)
		dir = strings.TrimSuffix(dir, "/")
		p, ok := dirToPkg[dir]
		if !ok {
			p = &pkg{dir: dir, fileSet: map[string]bool{}, nameToSource: map[string]*source{}}
			dirToPkg[dir] = p
		}
		p.fileSet[name] = true
		p.hasGoFile = p.hasGoFile || isGoFile(name)
	}
	eg, ctxEg := errgroup.WithContext(ctx)
	eg.SetLimit(2 * runtime.NumCPU())
	for _, p := range dirToPkg {
		eg.Go(func() error {
			if err := ctxEg.Err(); err != nil {
				return err
			}
			return p.read(root)
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, err
	}
	maps.DeleteFunc(dirToPkg, func(_ string, p *pkg) bool { return p.file == nil && !p.hasGoFile })
	return dirToPkg, nil
}

// read parses the package's BUILD file and Go files.
func (p *pkg) read(root string) error {
	if err := p.readBuildFile(root); err != nil {
		return err
	}
	for name := range p.fileSet {
		if !isGoFile(name) {
			continue
		}
		source, err := parseSource(filepath.Join(root, p.dir, name))
		if err != nil {
			return err
		}
		if source != nil {
			p.nameToSource[name] = source
		}
	}
	return nil
}

func (p *pkg) readBuildFile(root string) error {
	names := slices.DeleteFunc(slices.Clone(buildFileNames), func(name string) bool { return !p.fileSet[name] })
	switch len(names) {
	case 0:
		p.buildFile = path.Join(p.dir, buildFileNames[0])
		return nil
	case 1:
		p.buildFile = path.Join(p.dir, names[0])
	default:
		return fmt.Errorf("%s: ambiguous BUILD files %s", p.dir, strings.Join(names, ", "))
	}
	content, err := os.ReadFile(filepath.Join(root, p.buildFile))
	if err != nil {
		return err
	}
	file, err := build.ParseBuild(p.buildFile, content)
	if err != nil {
		return err
	}
	p.content, p.file = content, file
	p.targetSet = map[string]bool{}
	for _, rule := range rules(file) {
		if rule.Kind() != "go_test" {
			p.targetSet[rule.Name()] = true
		}
		_, isGoRule := kindOrder[rule.Kind()]
		p.hasGoRule = p.hasGoRule || isGoRule
	}
	return nil
}

// rules returns a BUILD file's rules: its top-level calls.
func rules(file *build.File) []*build.Rule {
	var rules []*build.Rule
	for _, statement := range file.Stmt {
		if call, ok := statement.(*build.CallExpr); ok {
			rules = append(rules, build.NewRule(call))
		}
	}
	return rules
}

func findRule(file *build.File, name string) *build.Rule {
	for _, rule := range rules(file) {
		if rule.Name() == name {
			return rule
		}
	}
	return nil
}

func isGoFile(name string) bool {
	return strings.HasSuffix(name, ".go")
}
