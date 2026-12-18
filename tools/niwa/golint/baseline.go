package golint

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"sort"

	"gopkg.in/yaml.v3"
)

// Baseline records pre-existing diagnostic counts per file and check so existing violations
// do not block rollout while any new violation (above the recorded count) fails lint.
type Baseline struct {
	Entries map[string]map[string]int `yaml:"entries"`
}

// LoadBaseline reads a YAML baseline file. A missing file returns an empty baseline.
func LoadBaseline(path string) (*Baseline, error) {
	baseline := &Baseline{}
	content, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return baseline, nil
		}
		return nil, err
	}
	if err := yaml.Unmarshal(content, baseline); err != nil {
		return nil, fmt.Errorf("parsing %s: %w", path, err)
	}
	return baseline, nil
}

// Allowed returns the baselined count for a file and check.
func (b *Baseline) Allowed(file, check string) int {
	if b == nil || b.Entries == nil {
		return 0
	}
	return b.Entries[file][check]
}

// Apply suppresses diagnostics whose (file, category) count is at or below the baselined count.
// When a (file, category) pair exceeds its baseline, every diagnostic in that pair is returned
// so the author can see and fix the regression.
func (b *Baseline) Apply(diagnostics []Diagnostic) []Diagnostic {
	if b == nil || len(b.Entries) == 0 {
		return diagnostics
	}
	type pair struct {
		file     string
		category string
	}
	pairToDiagnostics := map[pair][]Diagnostic{}
	for _, diagnostic := range diagnostics {
		key := pair{file: diagnostic.File, category: diagnostic.Category}
		pairToDiagnostics[key] = append(pairToDiagnostics[key], diagnostic)
	}
	var remaining []Diagnostic
	for key, group := range pairToDiagnostics {
		allowed := b.Allowed(key.file, key.category)
		if len(group) <= allowed {
			continue
		}
		for _, diagnostic := range group {
			if allowed > 0 {
				diagnostic.Message = fmt.Sprintf("%s [baseline allows %d, found %d]", diagnostic.Message, allowed, len(group))
			}
			remaining = append(remaining, diagnostic)
		}
	}
	sortDiagnostics(remaining)
	return remaining
}

// MarshalBaseline serializes diagnostics as a deterministic YAML baseline file.
func MarshalBaseline(diagnostics []Diagnostic) ([]byte, error) {
	entries := map[string]map[string]int{}
	for _, diagnostic := range diagnostics {
		checkToCount := entries[diagnostic.File]
		if checkToCount == nil {
			checkToCount = map[string]int{}
			entries[diagnostic.File] = checkToCount
		}
		checkToCount[diagnostic.Category]++
	}
	var buffer bytes.Buffer
	buffer.WriteString("# Pre-existing Go lint violations baselined for incremental adoption.\n")
	buffer.WriteString("# Do not add new entries: fix violations in new code, or use //lint:ignore <check> <reason> for deliberate exceptions.\n")
	if len(entries) == 0 {
		buffer.WriteString("entries: {}\n")
		return buffer.Bytes(), nil
	}
	buffer.WriteString("entries:\n")
	files := make([]string, 0, len(entries))
	for file := range entries {
		files = append(files, file)
	}
	sort.Strings(files)
	for _, file := range files {
		fmt.Fprintf(&buffer, "  %s:\n", file)
		checkToCount := entries[file]
		checks := make([]string, 0, len(checkToCount))
		for check := range checkToCount {
			checks = append(checks, check)
		}
		sort.Strings(checks)
		for _, check := range checks {
			fmt.Fprintf(&buffer, "    %s: %d\n", check, checkToCount[check])
		}
	}
	return buffer.Bytes(), nil
}
