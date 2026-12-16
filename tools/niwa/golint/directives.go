package golint

import (
	"path/filepath"
	"strings"

	"honnef.co/go/tools/lintcmd/runner"
)

type ignoreRule struct {
	fileLevel bool
	file      string
	line      int
	checks    []string
}

func (r ignoreRule) matches(file string, line int, category string) bool {
	if r.file != file {
		return false
	}
	if !r.fileLevel && r.line != line {
		return false
	}
	lowerCategory := strings.ToLower(category)
	for _, check := range r.checks {
		if matched, _ := filepath.Match(strings.ToLower(check), lowerCategory); matched {
			return true
		}
	}
	return false
}

// parseDirectives converts runner's serialized //lint:ignore and //lint:file-ignore directives into
// ignore rules, reporting diagnostics for malformed directives missing a reason.
func parseDirectives(directives []runner.SerializedDirective, normalizeFile func(string) string) ([]ignoreRule, []Diagnostic) {
	var (
		rules       []ignoreRule
		diagnostics []Diagnostic
	)
	for _, directive := range directives {
		if directive.Command != "ignore" && directive.Command != "file-ignore" {
			continue
		}
		file := normalizeFile(directive.NodePosition.Filename)
		if len(directive.Arguments) < 2 {
			diagnostics = append(diagnostics, Diagnostic{
				File:     file,
				Line:     directive.DirectivePosition.Line,
				Column:   directive.DirectivePosition.Column,
				Category: "directive",
				Message:  "malformed //lint:" + directive.Command + " directive: missing required reason",
			})
			continue
		}
		checks := strings.Split(directive.Arguments[0], ",")
		rules = append(rules, ignoreRule{
			fileLevel: directive.Command == "file-ignore",
			file:      file,
			line:      directive.NodePosition.Line,
			checks:    checks,
		})
	}
	return rules, diagnostics
}

func isIgnored(rules []ignoreRule, diagnostic Diagnostic) bool {
	for _, rule := range rules {
		if rule.matches(diagnostic.File, diagnostic.Line, diagnostic.Category) {
			return true
		}
	}
	return false
}
