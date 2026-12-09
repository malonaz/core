package buildfile

import (
	"path"
	"strings"
)

// resolver maps the import paths of Go files to the targets building them.
type resolver struct {
	module string
	// remap rewrites import path prefixes, longest first.
	remap map[string]string
	// subrepoModules maps Go module paths to the Please subrepo names that build them.
	subrepoModules map[string]string
	// importPathToTarget resolves the imports built outside the repository's own packages.
	importPathToTarget map[string]string
	dirToPkg           map[string]*pkg
	// source is where to read a generated file below plz-out/gen from; nil reads it there.
	source func(generated string) string
}

// generated is where to read a generated file below plz-out/gen from.
func (r *resolver) generated(path string) string {
	if r.source == nil {
		return path
	}
	return r.source(path)
}

// resolve returns the dep a rule of pkg needs to import importPath, "" for the standard library;
// ok is false when no target builds it.
func (r *resolver) resolve(importPath, pkg string) (dep string, ok bool) {
	target, ok := r.target(r.remapped(importPath))
	if !ok || target == (label{}) {
		return "", ok
	}
	return target.relativeTo(pkg), true
}

// target returns the target building importPath, the zero label for the standard library.
func (r *resolver) target(importPath string) (label, bool) {
	if target, ok := r.importPathToTarget[importPath]; ok {
		return parseLabel(target, "")
	}
	if dir, ok := r.firstParty(importPath); ok {
		return r.firstPartyTarget(dir)
	}
	if target, ok := r.subrepoTarget(importPath); ok {
		return target, true
	}
	// Module paths start with a domain name: the standard library's do not.
	if first, _, _ := strings.Cut(importPath, "/"); !strings.Contains(first, ".") {
		return label{}, true
	}
	// A module builds its packages' subpackages when it installs them with "/...".
	for parent := path.Dir(importPath); parent != "."; parent = path.Dir(parent) {
		if target, ok := r.importPathToTarget[parent]; ok {
			return parseLabel(target, "")
		}
	}
	return label{}, false
}

func (r *resolver) subrepoTarget(importPath string) (label, bool) {
	longest := ""
	for modPath := range r.subrepoModules {
		if len(modPath) > len(longest) && hasPathPrefix(importPath, modPath) {
			longest = modPath
		}
	}
	if longest == "" {
		return label{}, false
	}
	relDir := strings.TrimPrefix(strings.TrimPrefix(importPath, longest), "/")
	name := path.Base(relDir)
	if relDir == "" {
		name = path.Base(longest)
	}
	return label{subrepo: r.subrepoModules[longest], pkg: relDir, name: name}, true
}

func (r *resolver) remapped(importPath string) string {
	longest := ""
	for prefix := range r.remap {
		if len(prefix) > len(longest) && hasPathPrefix(importPath, prefix) {
			longest = prefix
		}
	}
	if longest == "" {
		return importPath
	}
	return r.remap[longest] + strings.TrimPrefix(importPath, longest)
}

// firstParty returns the directory of a package of this repository's module.
func (r *resolver) firstParty(importPath string) (string, bool) {
	if !hasPathPrefix(importPath, r.module) {
		return "", false
	}
	return strings.TrimPrefix(strings.TrimPrefix(importPath, r.module), "/"), true
}

// firstPartyTarget returns the rule building the package in dir: the rule named after the directory
// in its own package or in its parent's, else the library niwa creates for its Go files.
func (r *resolver) firstPartyTarget(dir string) (label, bool) {
	name := path.Base(dir)
	if p, ok := r.dirToPkg[dir]; ok && (p.targetSet[name] || p.hasGoFile) {
		return label{pkg: dir, name: name}, true
	}
	parent := strings.TrimSuffix(path.Dir(dir), ".")
	if p, ok := r.dirToPkg[parent]; ok && p.targetSet[name] {
		return label{pkg: parent, name: name}, true
	}
	return label{}, false
}

func hasPathPrefix(importPath, prefix string) bool {
	return importPath == prefix || strings.HasPrefix(importPath, prefix+"/")
}
