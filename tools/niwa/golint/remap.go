package golint

import (
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
)

type remapRule struct {
	copyPrefix   string
	sourcePrefix string
}

// remapper maps source directories whose Go packages are built from a generated copy (gengo/)
// to their copy directory for analysis, and maps reported filenames back to the handwritten source.
type remapper struct {
	root  string
	rules []remapRule
}

func newRemapper(root, module string, importRemap map[string]string) *remapper {
	var rules []remapRule
	for copyImport, sourceImport := range importRemap {
		copyRel, okCopy := moduleRelPath(module, copyImport)
		sourceRel, okSource := moduleRelPath(module, sourceImport)
		if !okCopy || !okSource || copyRel == "" {
			continue
		}
		rules = append(rules, remapRule{
			copyPrefix:   copyRel,
			sourcePrefix: sourceRel,
		})
	}
	// Longest prefix first so more specific remaps win.
	sort.Slice(rules, func(i, j int) bool {
		if len(rules[i].copyPrefix) != len(rules[j].copyPrefix) {
			return len(rules[i].copyPrefix) > len(rules[j].copyPrefix)
		}
		return rules[i].copyPrefix < rules[j].copyPrefix
	})
	return &remapper{root: root, rules: rules}
}

func moduleRelPath(module, importPath string) (string, bool) {
	if importPath == module {
		return "", true
	}
	rel, ok := strings.CutPrefix(importPath, module+"/")
	if !ok {
		return "", false
	}
	return path.Clean(rel), true
}

// IsCopyDir reports whether dir lies under a configured generated-copy prefix (e.g. gengo/, genproto/).
func (m *remapper) IsCopyDir(dir string) bool {
	dir = filepath.ToSlash(filepath.Clean(dir))
	for _, rule := range m.rules {
		if dir == rule.copyPrefix || strings.HasPrefix(dir, rule.copyPrefix+"/") {
			return true
		}
	}
	return false
}

// ResolveDir returns the directory to analyze for a source directory. When a source directory's
// package lives in its gengo copy alongside generated files, ResolveDir returns that copy directory.
func (m *remapper) ResolveDir(dir string) string {
	dir = filepath.ToSlash(filepath.Clean(dir))
	for _, rule := range m.rules {
		var rel string
		if rule.sourcePrefix == "" {
			rel = dir
		} else if dir == rule.sourcePrefix {
			rel = ""
		} else if suffix, ok := strings.CutPrefix(dir, rule.sourcePrefix+"/"); ok {
			rel = suffix
		} else {
			continue
		}
		candidate := path.Join(rule.copyPrefix, rel)
		if dirHasGoFiles(filepath.Join(m.root, filepath.FromSlash(candidate))) {
			return candidate
		}
	}
	return dir
}

// ToSourceDir maps a generated-copy directory (e.g. gengo/payment/store) back to its
// handwritten source directory (payment/store) when that directory contains Go files.
func (m *remapper) ToSourceDir(dir string) string {
	dir = filepath.ToSlash(filepath.Clean(dir))
	for _, rule := range m.rules {
		suffix, ok := strings.CutPrefix(dir, rule.copyPrefix+"/")
		if !ok {
			continue
		}
		sourceRel := path.Join(rule.sourcePrefix, suffix)
		if dirHasGoFiles(filepath.Join(m.root, filepath.FromSlash(sourceRel))) {
			return sourceRel
		}
	}
	return dir
}

// ToSourcePath maps a repo-relative path inside a generated-copy directory back to its handwritten
// source file when that handwritten file exists.
func (m *remapper) ToSourcePath(relPath string) string {
	relPath = filepath.ToSlash(filepath.Clean(relPath))
	for _, rule := range m.rules {
		suffix, ok := strings.CutPrefix(relPath, rule.copyPrefix+"/")
		if !ok {
			continue
		}
		sourceRel := path.Join(rule.sourcePrefix, suffix)
		if _, err := os.Stat(filepath.Join(m.root, filepath.FromSlash(sourceRel))); err == nil {
			return sourceRel
		}
	}
	return relPath
}

func dirHasGoFiles(absDir string) bool {
	entries, err := os.ReadDir(absDir)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".go") {
			return true
		}
	}
	return false
}
