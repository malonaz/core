// Package config loads niwa.yaml, the few facts about a repository niwa cannot derive.
package config

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"gopkg.in/yaml.v3"
)

// File is the configuration's name at the repository root.
const File = "niwa.yaml"

// Config is a repository's niwa.yaml.
type Config struct {
	Go   Go   `yaml:"go"`
	Lint Lint `yaml:"lint"`
}

// Go configures the Go dependency graph.
type Go struct {
	// ThirdParty is the package holding one go_module per imported third-party package.
	ThirdParty string `yaml:"third_party"`
	// Remap rewrites an import path prefix before it is resolved, for code imported from where
	// it is copied rather than where it is built (genproto/, gengo/).
	Remap map[string]string `yaml:"remap"`
	// Imports resolves import paths no go.mod module builds, such as protos compiled here.
	Imports map[string]string `yaml:"imports"`
	// Patches applies patch targets to a module, keyed by module path.
	Patches map[string][]string `yaml:"patches"`
}

// Lint extends `niwa lint` with the repository's own checks.
type Lint struct {
	// Commands are shell commands run alongside niwa's steps, keyed by the name they report under.
	Commands map[string]string `yaml:"commands"`
	// APILinter lints the protos against Google's AIPs; unset leaves it off (`api_linter: {}` turns it on).
	APILinter *APILinter `yaml:"api_linter"`
}

// APILinter configures the api-linter, applied over niwa's defaults (core's style guide).
type APILinter struct {
	// Config is the repository's api-linter config, its entries applied after niwa's defaults.
	Config string `yaml:"config"`
	// Exclude lists the files and directories never compiled, such as fixtures redeclaring real symbols.
	Exclude []string `yaml:"exclude"`
}

// Load reads root's niwa.yaml, defaulting what it leaves unset.
func Load(root string) (*Config, error) {
	config := &Config{}
	bytes, err := os.ReadFile(filepath.Join(root, File))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	if err := yaml.Unmarshal(bytes, config); err != nil {
		return nil, fmt.Errorf("parsing %s: %w", File, err)
	}
	if config.Go.ThirdParty == "" {
		config.Go.ThirdParty = "third_party/go"
	}
	return config, nil
}
