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
	Go      Go      `yaml:"go"`
	Codegen Codegen `yaml:"codegen"`
	Lint    Lint    `yaml:"lint"`
}

// Codegen configures how generated code is handled.
type Codegen struct {
	// Uncommitted marks generated copies as gitignored rather than committed: `niwa lint`
	// builds only what lint reads without copying into the tree, while `niwa codegen` and
	// `niwa tidy` still materialize copies on demand.
	Uncommitted bool `yaml:"uncommitted"`
}

// Go configures the Go dependency graph.
type Go struct {
	// ThirdParty is the package holding one go_module per imported third-party package.
	ThirdParty string `yaml:"third_party"`
	// HostRedirectConfig is a Please CONFIG key (e.g. "CORE.THIRD_PARTY_GO"). When set,
	// third_party/go/BUILD.plz redirects every go_module target to that package when the config
	// differs from this repository's third-party package.
	HostRedirectConfig string `yaml:"host_redirect_config"`
	// HostRedirectExcludeDirs lists repository-relative directory prefixes (e.g. "tools", "cmd")
	// whose exclusive third-party dependencies are not redirected to the host repository: they
	// stay built inside this subrepo so standalone tools do not require host repos to mirror
	// tool-only dependencies.
	HostRedirectExcludeDirs []string `yaml:"host_redirect_exclude_dirs"`
	// SubrepoModules maps Go module paths to the Please subrepo names that build them.
	SubrepoModules map[string]string `yaml:"subrepo_modules"`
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
	// Go runs go vet, staticcheck (SA, U1000), and core convention analyzers; unset leaves it off (`go: {}` turns it on).
	Go *GoLint `yaml:"go"`
}

// GoLint configures Go static analysis and convention checks.
type GoLint struct {
	// Baseline is a YAML file recording pre-existing diagnostic counts per file and check so new code is blocked.
	Baseline string `yaml:"baseline"`
	// Exclude lists files and directories skipped from Go analysis.
	Exclude []string `yaml:"exclude"`
	// Disable lists check names or globs (e.g. "SA1019", "rnconcat") turned off repository-wide.
	Disable []string `yaml:"disable"`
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
