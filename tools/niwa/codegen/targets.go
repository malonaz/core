package codegen

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path"
	"slices"
	"strings"

	"github.com/malonaz/core/tools/niwa/repo"
)

// genDir is where please writes the outputs of the targets it builds.
const genDir = "plz-out/gen"

// copyLabel prefixes the label naming where a target's outputs are copied:
// copy_generated_code:{strip prefix}:{destination directory}.
const copyLabel = "copy_generated_code:"

// target is a codegen target as plz query print describes it.
type target struct {
	Labels []string `json:"labels"`
	// Outs are the outputs it declares; OutputDirs, the directories whose contents it outputs.
	Outs       []string `json:"outs"`
	OutputDirs []string `json:"output_dirs"`
}

// destination is where a target's outputs are copied: their path below genDir, less stripPrefix,
// joined onto dir.
type destination struct {
	stripPrefix string
	dir         string
}

// copy is where output, a file below genDir, is copied.
func (d destination) copy(output string) string {
	relative := d.relative(output)
	if relative == "" {
		relative = path.Base(output)
	}
	return path.Join(d.dir, relative)
}

// relative is output's path below genDir, less the strip prefix: empty when it is the prefix.
func (d destination) relative(output string) string {
	relative := strings.TrimPrefix(output, genDir+"/")
	if relative == d.stripPrefix {
		return ""
	}
	if d.stripPrefix != "" {
		relative = strings.TrimPrefix(relative, d.stripPrefix+"/")
	}
	return relative
}

// destination reads the target's copy label, if it has one.
func (t *target) destination() (destination, bool) {
	for _, label := range t.Labels {
		if value, ok := strings.CutPrefix(label, copyLabel); ok {
			stripPrefix, dir, _ := strings.Cut(value, ":")
			if dir == "" {
				dir = "."
			}
			return destination{stripPrefix: stripPrefix, dir: dir}, true
		}
	}
	return destination{}, false
}

// copyPaths lists where the outputs of the target called name are copied: the path of each declared
// output, a file or a directory, or its package's directory when they are only known once built.
func (t *target) copyPaths(name string) []string {
	destination, ok := t.destination()
	if !ok {
		return nil
	}
	directory := packageDirectory(name)
	var paths []string
	for _, out := range t.Outs {
		paths = append(paths, path.Join(destination.dir, destination.relative(path.Join(directory, out))))
	}
	if len(t.Outs) == 0 || len(t.OutputDirs) > 0 {
		paths = append(paths, path.Join(destination.dir, destination.relative(directory)))
	}
	return paths
}

// query describes every target labelled codegen, hidden ones included, by name.
func query(ctx context.Context, r *repo.Repo) (map[string]*target, error) {
	output, err := r.Plz(ctx, "query", "print", "--json", "--include", "codegen", "//...")
	if err != nil {
		return nil, err
	}
	nameToTarget := map[string]*target{}
	if len(strings.TrimSpace(string(output))) == 0 {
		return nameToTarget, nil
	}
	if err := json.Unmarshal(output, &nameToTarget); err != nil {
		return nil, fmt.Errorf("parsing plz query print: %w", err)
	}
	return nameToTarget, nil
}

// build builds the targets in one invocation, returning the outputs it reports below genDir.
// --download fetches them from remote execution even where builds default to --nodownload.
func build(ctx context.Context, r *repo.Repo, nameToTarget map[string]*target) ([]string, error) {
	names := slices.Sorted(maps.Keys(nameToTarget))
	output, err := r.Plz(ctx, append([]string{"build", "--download"}, names...)...)
	if err != nil {
		return nil, err
	}
	var outputs []string
	for _, line := range strings.Split(string(output), "\n") {
		if strings.HasPrefix(line, genDir+"/") {
			outputs = append(outputs, line)
		}
	}
	return outputs, nil
}

// index finds the target owning each output. Declared outputs are their target's; an output_dirs
// target's outputs are only known once built, so they are the package's that declares output_dirs,
// the closest one above them.
type index struct {
	outputToTarget    map[string]*target
	directoryToTarget map[string]*target
}

func newIndex(nameToTarget map[string]*target) (*index, error) {
	i := &index{outputToTarget: map[string]*target{}, directoryToTarget: map[string]*target{}}
	for name, target := range nameToTarget {
		directory := packageDirectory(name)
		for _, out := range target.Outs {
			i.outputToTarget[path.Join(directory, out)] = target
		}
		if len(target.OutputDirs) == 0 {
			continue
		}
		if other, ok := i.directoryToTarget[directory]; ok && !sameDestination(target, other) {
			return nil, fmt.Errorf("%s: output_dirs targets of one package must share their %s label", name, copyLabel)
		}
		i.directoryToTarget[directory] = target
	}
	return i, nil
}

// destination is where output, a path below genDir, is copied, if anywhere.
func (i *index) destination(output string) (destination, bool) {
	owner, ok := i.outputToTarget[output]
	for directory := path.Dir(output); !ok && strings.HasPrefix(directory, genDir); directory = path.Dir(directory) {
		owner, ok = i.directoryToTarget[directory]
	}
	if !ok {
		return destination{}, false
	}
	return owner.destination()
}

// attribute finds the destination of each copied output.
func attribute(index *index, outputs []string) map[string]destination {
	outputToDestination := map[string]destination{}
	for _, output := range outputs {
		if destination, ok := index.destination(output); ok {
			outputToDestination[output] = destination
		}
	}
	return outputToDestination
}

// copyOwners names the targets whose copies files may be: those copied to the closest path at or
// above each file.
func copyOwners(nameToTarget map[string]*target, files []string) map[string]bool {
	pathToNames := map[string][]string{}
	for name, target := range nameToTarget {
		for _, copyPath := range target.copyPaths(name) {
			pathToNames[copyPath] = append(pathToNames[copyPath], name)
		}
	}
	ownerSet := map[string]bool{}
	for _, file := range files {
		for candidate := file; candidate != "."; candidate = path.Dir(candidate) {
			names, ok := pathToNames[candidate]
			if !ok {
				continue
			}
			for _, name := range names {
				ownerSet[name] = true
			}
			break
		}
	}
	return ownerSet
}

// changed narrows nameToTarget to the targets changed since the merge-base, by their sources or by
// their committed copies (stale when a source edit was reverted without them), and those targets lint
// actually reads from plz-out (proto source imports when protos changed, and missing first-party
// generated Go). When lintOnly is set, non-lint targets are dropped even when changed or on a full
// fallback.
func changed(ctx context.Context, r *repo.Repo, nameToTarget map[string]*target, lintOnly bool) (map[string]*target, error) {
	full := func() map[string]*target {
		if lintOnly {
			return lintTargets(nameToTarget, true)
		}
		return nameToTarget
	}
	base := r.MergeBase(ctx)
	if base == "" {
		return full(), nil
	}
	removed, err := r.Git(ctx, "diff", "--name-only", "--diff-filter=DR", base)
	if err != nil || len(strings.TrimSpace(string(removed))) > 0 {
		return full(), err
	}
	diff, err := r.Git(ctx, "diff", "--name-only", "-z", base)
	if err != nil {
		return nil, err
	}
	untracked, err := r.Git(ctx, "ls-files", "-z", "--others", "--exclude-standard")
	if err != nil {
		return nil, err
	}
	files := append(nulSeparated(diff), nulSeparated(untracked)...)
	hasChangedProtos := false
	packageSet := map[string]bool{}
	var packageLabels []string
	for _, file := range files {
		if rebuildsEverything(file) {
			return full(), nil
		}
		if strings.HasSuffix(file, ".proto") {
			hasChangedProtos = true
		}
		if name := path.Base(file); (name == "BUILD" || name == "BUILD.plz") && !packageSet[path.Dir(file)] {
			packageSet[path.Dir(file)] = true
			packageLabels = append(packageLabels, "//"+strings.TrimPrefix(path.Dir(file), ".")+":all")
		}
	}

	changedSet := copyOwners(nameToTarget, files)
	if len(files) > 0 {
		// --inexact maps the files to targets without checking the merge-base out, which would rewrite
		// the working tree under the rest of lint. It misses BUILD file changes, handled below.
		output, err := r.Plz(ctx, append([]string{"query", "changes", "--inexact", "--level", "-1", "--include", "codegen", "--"}, files...)...)
		if err != nil {
			return nil, err
		}
		for _, name := range strings.Fields(string(output)) {
			changedSet[name] = true
		}
	}
	if len(packageLabels) > 0 {
		// An edited BUILD file may change any target of its package, and so their dependents.
		output, err := r.Plz(ctx, append([]string{"query", "revdeps", "--level", "-1", "--hidden"}, packageLabels...)...)
		if err != nil {
			return nil, err
		}
		for _, name := range strings.Fields(string(output)) {
			changedSet[name] = true
		}
		for name := range nameToTarget {
			if pkg, _, _ := strings.Cut(strings.TrimPrefix(name, "//"), ":"); packageSet[pkg] || (pkg == "" && packageSet["."]) {
				changedSet[name] = true
			}
		}
	}

	narrowed := map[string]*target{}
	for name, target := range nameToTarget {
		if lintOnly {
			if (changedSet[name] && isLintTarget(name, target, hasChangedProtos)) || neededByLint(r, name, target, hasChangedProtos) {
				narrowed[name] = target
			}
			continue
		}
		if _, copied := target.destination(); changedSet[name] || (!copied && neededByLint(r, name, target, hasChangedProtos)) {
			narrowed[name] = target
		}
	}
	return narrowed, nil
}

// lintTargets returns the subset of nameToTarget that lint reads (proto source imports and
// first-party generated Go).
func lintTargets(nameToTarget map[string]*target, hasChangedProtos bool) map[string]*target {
	narrowed := map[string]*target{}
	for name, target := range nameToTarget {
		if isLintTarget(name, target, hasChangedProtos) {
			narrowed[name] = target
		}
	}
	return narrowed
}

// isLintTarget reports whether lint reads target from plz-out: proto source imports (#srcs) when
// protos are being linted, or first-party generated Go.
func isLintTarget(name string, target *target, hasChangedProtos bool) bool {
	if strings.HasSuffix(name, "#srcs") {
		return hasChangedProtos
	}
	if strings.HasPrefix(name, "//third_party/") {
		return false
	}
	return slices.Contains(target.Labels, "go") || strings.HasSuffix(name, "#protoc_go") ||
		slices.ContainsFunc(target.Outs, func(out string) bool { return strings.HasSuffix(out, ".go") })
}

// neededByLint reports whether an unchanged codegen target must be built for lint: proto source
// imports (#srcs) when proto files changed, or first-party generated Go whose outputs are not yet
// present under plz-out/gen.
func neededByLint(r *repo.Repo, name string, target *target, hasChangedProtos bool) bool {
	if !isLintTarget(name, target, hasChangedProtos) {
		return false
	}
	if strings.HasSuffix(name, "#srcs") {
		return true
	}
	if len(target.OutputDirs) == 0 && len(target.Outs) > 0 {
		return !outputsExist(r, name, target)
	}
	return true
}

// outputsExist reports whether every declared output of target is already on disk under plz-out/gen.
func outputsExist(r *repo.Repo, name string, target *target) bool {
	directory := packageDirectory(name)
	for _, out := range target.Outs {
		if _, err := os.Stat(r.Path(path.Join(directory, out))); err != nil {
			return false
		}
	}
	return true
}

// rebuildsEverything reports whether changing file may change any target, which plz's file to target
// mapping misses: its configuration, build definitions and plugin pins.
func rebuildsEverything(file string) bool {
	return strings.HasPrefix(file, ".plzconfig") || strings.HasSuffix(file, ".build_defs") ||
		strings.Contains("/"+file, "/build_defs/") || strings.HasPrefix(file, "plugins/")
}

func nulSeparated(output []byte) []string {
	return strings.FieldsFunc(string(output), func(c rune) bool { return c == 0 })
}

// destinationDirectories lists the directories the targets are copied into.
func destinationDirectories(nameToTarget map[string]*target) []string {
	var directories []string
	for _, target := range nameToTarget {
		if destination, ok := target.destination(); ok {
			directories = append(directories, destination.dir)
		}
	}
	slices.Sort(directories)
	return slices.Compact(directories)
}

// packageDirectory is where a target's package writes its outputs: //a/b:c → plz-out/gen/a/b.
func packageDirectory(name string) string {
	pkg, _, _ := strings.Cut(strings.TrimPrefix(name, "//"), ":")
	return path.Join(genDir, pkg)
}

func sameDestination(a, b *target) bool {
	destinationA, okA := a.destination()
	destinationB, okB := b.destination()
	return okA == okB && destinationA == destinationB
}
