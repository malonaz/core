package buildfile

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/bazelbuild/buildtools/build"
)

// keepMarker is the comment keeping a rule as written, or a list entry niwa would drop.
const keepMarker = "# keep"

// kindOrder is the order niwa updates a package's Go rules in: a test reads its library's srcs.
var kindOrder = map[string]int{"go_library": 0, "go_binary": 1, "go_test": 2}

// packageUpdate brings a package's Go rules in step with its Go files.
type packageUpdate struct {
	*pkg
	root     string
	resolver *resolver
	// ruleToSrcs holds the srcs of each rule, deciding which rule owns a file.
	ruleToSrcs map[string][]string
	ruleToKind map[string]string
	// The package's files building on this platform: its library's, its tests' and its external tests'.
	goFiles, testFiles, externalTestFiles []string
	packageName                           string
}

func newPackageUpdate(p *pkg, root string, resolver *resolver) *packageUpdate {
	u := &packageUpdate{
		pkg:        p,
		root:       root,
		resolver:   resolver,
		ruleToSrcs: map[string][]string{},
		ruleToKind: map[string]string{},
	}
	if u.file == nil {
		u.file = &build.File{Path: u.buildFile, Type: build.TypeBuild}
	}
	for _, rule := range rules(u.file) {
		u.ruleToSrcs[rule.Name()] = rule.AttrStrings("srcs")
		u.ruleToKind[rule.Name()] = rule.Kind()
	}
	generatedToRule := map[string]string{}
	for rule, generator := range u.ruleToGenerator {
		for _, file := range generator.files {
			generatedToRule[file] = ":" + rule
		}
	}
	for _, name := range sortedKeys(u.nameToSource) {
		if u.packageName == "" {
			u.packageName = strings.TrimSuffix(u.nameToSource[name].packageName, "_test")
		}
		switch {
		case generatedToRule[name] != "":
			// A copy of generated code is built by the rule generating it.
			u.goFiles = union(u.goFiles, []string{generatedToRule[name]})
		case !isTestFile(name):
			u.goFiles = append(u.goFiles, name)
		case u.nameToSource[name].isExternalTest():
			u.externalTestFiles = append(u.externalTestFiles, name)
		default:
			u.testFiles = append(u.testFiles, name)
		}
	}
	return u
}

// run updates the package's Go rules, then creates those its files lack.
func (u *packageUpdate) run() error {
	var errs []error
	for _, rule := range u.goRules() {
		if err := u.manage(rule); err != nil {
			errs = append(errs, fmt.Errorf("%s: %s: %w", u.buildFile, rule.Name(), err))
		}
	}
	if err := u.create(); err != nil {
		errs = append(errs, fmt.Errorf("%s: %w", u.buildFile, err))
	}
	return errors.Join(errs...)
}

// goRules returns the Go rules niwa manages, in the order it updates them.
func (u *packageUpdate) goRules() []*build.Rule {
	var goRules []*build.Rule
	for _, rule := range rules(u.file) {
		if _, ok := kindOrder[rule.Kind()]; ok && !hasKeepMarker(rule.Call.Comment().Before) {
			goRules = append(goRules, rule)
		}
	}
	sort.SliceStable(goRules, func(i, j int) bool {
		if left, right := kindOrder[goRules[i].Kind()], kindOrder[goRules[j].Kind()]; left != right {
			return left < right
		}
		return goRules[i].Name() < goRules[j].Name()
	})
	return goRules
}

func (u *packageUpdate) manage(rule *build.Rule) error {
	kind, name := rule.Kind(), rule.Name()
	external := rule.AttrLiteral("external") == "True"
	srcs, err := u.existingSrcs(rule)
	if err != nil {
		return err
	}
	ownFiles := u.goFiles
	if kind == "go_test" {
		ownFiles = u.testFiles
		if external {
			ownFiles = u.externalTestFiles
		}
	}
	if !u.contested(name, kind, ownFiles) {
		srcs = union(srcs, ownFiles)
	}
	var deps []string
	if kind == "go_test" && !external {
		deps, srcs = u.packageDeps(rule, srcs)
	}
	if len(srcs) == 0 || kind == "go_test" && !external && !slices.ContainsFunc(srcs, isTestFile) {
		u.file.DelRules("", name)
		delete(u.ruleToSrcs, name)
		delete(u.ruleToKind, name)
		return nil
	}
	switch {
	case external && containsAll(u.testFiles, srcs):
		rule.DelAttr("external")
	case !external && containsAll(u.externalTestFiles, srcs):
		rule.SetAttr("external", &build.Ident{Name: "True"})
	}
	importedDeps, err := u.dependencies(srcs)
	if err != nil {
		return err
	}
	setList(rule, "srcs", srcs)
	setList(rule, "deps", append(deps, importedDeps...))
	u.ruleToSrcs[name] = srcs
	return nil
}

// existingSrcs returns the srcs of a rule still worth keeping: files that exist, and the rules
// generating Go code in this package.
func (u *packageUpdate) existingSrcs(rule *build.Rule) ([]string, error) {
	var srcs []string
	for _, src := range unmarkedStrings(rule.Attr("srcs")) {
		target, ok := parseLabel(src, u.dir)
		switch {
		case !ok && u.fileSet[src]:
			srcs = append(srcs, src)
		case !ok:
			// The file is gone.
		case target.subrepo == "" && target.pkg == u.dir && u.ruleToGenerator[target.name].files != nil:
			srcs = append(srcs, target.relativeTo(u.dir))
		default:
			return nil, fmt.Errorf("srcs: niwa cannot tell which Go files %s generates", src)
		}
	}
	return srcs, nil
}

// contested reports whether another rule owns one of the package files a rule would adopt. A test
// may share its library's files.
func (u *packageUpdate) contested(name, kind string, files []string) bool {
	for _, file := range files {
		owners := u.owners(file)
		if len(owners) == 0 || slices.Contains(owners, name) {
			continue
		}
		if isTestFile(file) {
			return true
		}
		if kind == "go_test" {
			continue
		}
		for _, owner := range owners {
			if u.ruleToKind[owner] != "go_test" {
				return true
			}
		}
	}
	return false
}

func (u *packageUpdate) owners(file string) []string {
	var owners []string
	for _, name := range sortedKeys(u.ruleToSrcs) {
		if slices.Contains(u.ruleToSrcs[name], file) {
			owners = append(owners, name)
		}
	}
	return owners
}

// packageDeps returns the deps of an internal test on its package's library or binary, which compile
// their files into it, and its srcs without those files.
func (u *packageUpdate) packageDeps(rule *build.Rule, srcs []string) ([]string, []string) {
	var deps []string
	for _, dep := range rule.AttrStrings("deps") {
		target, ok := parseLabel(dep, u.dir)
		if !ok || target.subrepo != "" || target.pkg != u.dir {
			continue
		}
		owner := target.name
		if binary, ok := strings.CutSuffix(target.name, "#lib"); ok {
			owner = strings.TrimPrefix(binary, "_")
			if u.ruleToKind[owner] != "go_binary" {
				continue
			}
		} else if u.ruleToKind[owner] != "go_library" {
			continue
		}
		deps = append(deps, target.relativeTo(u.dir))
		srcs = slices.DeleteFunc(srcs, func(src string) bool { return slices.Contains(u.ruleToSrcs[owner], src) })
	}
	return deps, srcs
}

// create adds the rules the package's files lack: a library or binary, an internal test and an
// external test.
func (u *packageUpdate) create() error {
	main := u.packageName == "main"
	var errs []error
	if len(u.goFiles) > 0 && !u.claimed(u.goFiles) {
		kind := "go_library"
		if main {
			kind = "go_binary"
		}
		errs = append(errs, u.add(kind, u.defaultName(), u.goFiles, nil))
	}
	if len(u.testFiles) > 0 && !u.claimed(u.testFiles) {
		srcs, deps := u.testFiles, []string(nil)
		if main {
			srcs = union(u.goFiles, u.testFiles)
		} else if library := u.soleOwner(u.goFiles); u.ruleToKind[library] == "go_library" {
			deps = []string{":" + library}
		}
		errs = append(errs, u.add("go_test", testName(u.externalTestFiles, "internal_test"), srcs, deps))
	}
	if len(u.externalTestFiles) > 0 && !u.claimed(u.externalTestFiles) {
		errs = append(errs, u.add("go_test", testName(u.testFiles, "external_test"), u.externalTestFiles, nil))
	}
	return errors.Join(errs...)
}

// add appends a new rule to the BUILD file.
func (u *packageUpdate) add(kind, name string, srcs, deps []string) error {
	if _, ok := u.ruleToKind[name]; ok {
		return fmt.Errorf("cannot create %s %s: a rule has its name", kind, name)
	}
	importedDeps, err := u.dependencies(srcs)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	rule := build.NewRule(&build.CallExpr{X: &build.Ident{Name: kind}})
	rule.SetAttr("name", &build.StringExpr{Value: name})
	setList(rule, "srcs", srcs)
	if kind == "go_test" && containsAll(u.externalTestFiles, srcs) {
		rule.SetAttr("external", &build.Ident{Name: "True"})
	}
	if kind != "go_test" {
		setList(rule, "visibility", []string{"//..."})
	}
	setList(rule, "deps", append(deps, importedDeps...))
	u.file.Stmt = append(u.file.Stmt, rule.Call)
	u.ruleToSrcs[name] = srcs
	u.ruleToKind[name] = kind
	return nil
}

// defaultName names a package's library after its directory.
func (u *packageUpdate) defaultName() string {
	if u.dir == "" {
		return filepath.Base(u.root)
	}
	return path.Base(u.dir)
}

// testName names a test "test", unless the package has both kinds of tests.
func testName(otherTestFiles []string, name string) string {
	if len(otherTestFiles) == 0 {
		return "test"
	}
	return name
}

func (u *packageUpdate) claimed(files []string) bool {
	return slices.ContainsFunc(files, func(file string) bool { return len(u.owners(file)) > 0 })
}

// soleOwner returns the one rule owning some of files, or "" when there are several or none.
func (u *packageUpdate) soleOwner(files []string) string {
	var owners []string
	for _, file := range files {
		owners = union(owners, u.owners(file))
	}
	if len(owners) != 1 {
		return ""
	}
	return owners[0]
}

// dependencies resolves the imports of srcs to the targets building them.
func (u *packageUpdate) dependencies(srcs []string) ([]string, error) {
	importSet := map[string]bool{}
	for _, src := range srcs {
		sources, err := u.sources(src)
		if err != nil {
			return nil, err
		}
		for _, source := range sources {
			for _, importPath := range source.imports {
				importSet[importPath] = true
			}
		}
	}
	var deps, unresolved []string
	for _, importPath := range sortedKeys(importSet) {
		dep, ok := u.resolver.resolve(importPath, u.dir)
		switch {
		case !ok:
			unresolved = append(unresolved, importPath)
		case dep != "":
			deps = union(deps, []string{dep})
		}
	}
	if len(unresolved) > 0 {
		return nil, fmt.Errorf("no target builds %s", strings.Join(unresolved, ", "))
	}
	return deps, nil
}

// sources returns the Go files of a src: itself, or those its rule generated, read from plz-out or
// their copy.
func (u *packageUpdate) sources(src string) ([]*source, error) {
	if !strings.HasPrefix(src, ":") {
		if file, ok := u.nameToSource[src]; ok {
			return []*source{file}, nil
		}
		return nil, nil
	}
	generator := u.ruleToGenerator[src[1:]]
	var sources []*source
	for _, file := range generator.files {
		path := u.resolver.generated(filepath.Join("plz-out/gen", u.dir, file))
		generated, err := parseSource(filepath.Join(u.root, path))
		switch {
		case errors.Is(err, os.ErrNotExist) && generator.optional:
		case errors.Is(err, os.ErrNotExist):
			// Deps resolved without the generated code would be wrong: fail instead.
			return nil, fmt.Errorf("%s is missing: build the codegen first", path)
		case err != nil:
			return nil, err
		case generated != nil:
			sources = append(sources, generated)
		}
	}
	return sources, nil
}

// setList sets a rule's list attribute to values after the entries marked to keep, deleting it when
// it would be empty.
func setList(rule *build.Rule, key string, values []string) {
	list := &build.ListExpr{}
	if existing, ok := rule.Attr(key).(*build.ListExpr); ok {
		for _, entry := range existing.List {
			if hasKeepMarker(entry.Comment().Suffix) {
				list.List = append(list.List, entry)
			}
		}
	}
	for _, value := range values {
		list.List = append(list.List, &build.StringExpr{Value: value})
	}
	if len(list.List) == 0 {
		rule.DelAttr(key)
		return
	}
	rule.SetAttr(key, list)
}

// unmarkedStrings returns the strings of a list but those marked to keep.
func unmarkedStrings(expr build.Expr) []string {
	list, ok := expr.(*build.ListExpr)
	if !ok {
		return nil
	}
	var values []string
	for _, entry := range list.List {
		if value, ok := entry.(*build.StringExpr); ok && !hasKeepMarker(entry.Comment().Suffix) {
			values = append(values, value.Value)
		}
	}
	return values
}

func hasKeepMarker(comments []build.Comment) bool {
	return slices.ContainsFunc(comments, func(comment build.Comment) bool {
		return strings.EqualFold(strings.TrimSpace(comment.Token), keepMarker)
	})
}

// union appends to list the values it lacks.
func union(list, values []string) []string {
	list = slices.Clone(list)
	for _, value := range values {
		if !slices.Contains(list, value) {
			list = append(list, value)
		}
	}
	return list
}

func containsAll(set, values []string) bool {
	return !slices.ContainsFunc(values, func(value string) bool { return !slices.Contains(set, value) })
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
