package codegen

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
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

// changed narrows nameToTarget to the targets changed since the merge-base, and those copied
// nowhere: lint may read them from plz-out (buf lint's imports, uncopied generated Go). It keeps them
// all without a merge-base, or when files were deleted or renamed since: only a full build tells
// which copies are stale.
func changed(ctx context.Context, r *repo.Repo, nameToTarget map[string]*target) (map[string]*target, error) {
	base := r.MergeBase(ctx)
	if base == "" {
		return nameToTarget, nil
	}
	removed, err := r.Git(ctx, "diff", "--name-only", "--diff-filter=DR", base)
	if err != nil || len(strings.TrimSpace(string(removed))) > 0 {
		return nameToTarget, err
	}
	output, err := r.Plz(ctx, "query", "changes", "--since", base, "--level", "-1", "--include", "codegen")
	if err != nil {
		return nil, err
	}
	changedSet := map[string]bool{}
	for _, name := range strings.Fields(string(output)) {
		changedSet[name] = true
	}
	narrowed := map[string]*target{}
	for name, target := range nameToTarget {
		if _, copied := target.destination(); changedSet[name] || !copied {
			narrowed[name] = target
		}
	}
	return narrowed, nil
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
