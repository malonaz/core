package buildfile

import (
	"path"
	"strings"
)

// label is a target of this repository or a subrepo: its subrepo ("" for this repository), its
// package relative to the root ("" for the root), and its name.
type label struct {
	subrepo string
	pkg     string
	name    string
}

// parseLabel parses a Please target written in pkg's BUILD file.
func parseLabel(value, pkg string) (label, bool) {
	switch {
	case strings.HasPrefix(value, ":"):
		return label{pkg: pkg, name: value[1:]}, true
	case strings.HasPrefix(value, "///"):
		subrepo, rest, ok := strings.Cut(value[3:], "//")
		if !ok || subrepo == "" {
			return label{}, false
		}
		labelPkg, name, ok := strings.Cut(rest, ":")
		if !ok {
			if labelPkg == "" {
				return label{}, false
			}
			name = path.Base(labelPkg)
		}
		return label{subrepo: subrepo, pkg: labelPkg, name: name}, true
	case strings.HasPrefix(value, "//"):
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
	if l.subrepo != "" {
		if l.pkg != "" && path.Base(l.pkg) == l.name {
			return "///" + l.subrepo + "//" + l.pkg
		}
		return "///" + l.subrepo + "//" + l.pkg + ":" + l.name
	}
	switch {
	case l.pkg == pkg:
		return ":" + l.name
	case l.pkg != "" && path.Base(l.pkg) == l.name:
		return "//" + l.pkg
	}
	return "//" + l.pkg + ":" + l.name
}
