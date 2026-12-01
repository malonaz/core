package buildfile

import (
	"path"
	"strings"
)

// label is a target of this repository: its package, relative to the root ("" for the root), and its name.
type label struct {
	pkg  string
	name string
}

// parseLabel parses a target of this repository written in pkg's BUILD file.
func parseLabel(value, pkg string) (label, bool) {
	switch {
	case strings.HasPrefix(value, ":"):
		return label{pkg: pkg, name: value[1:]}, true
	case strings.HasPrefix(value, "//") && !strings.HasPrefix(value, "///"):
		labelPkg, name, ok := strings.Cut(value[2:], ":")
		if !ok {
			name = path.Base(labelPkg)
		}
		return label{pkg: labelPkg, name: name}, true
	}
	return label{}, false
}

// relativeTo writes the label as pkg's BUILD file does: relative inside pkg, shortened when it is named
// after its package.
func (l label) relativeTo(pkg string) string {
	switch {
	case l.pkg == pkg:
		return ":" + l.name
	case l.pkg != "" && path.Base(l.pkg) == l.name:
		return "//" + l.pkg
	}
	return "//" + l.pkg + ":" + l.name
}
