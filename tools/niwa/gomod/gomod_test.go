package gomod

import (
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/tools/niwa/config"
	"github.com/malonaz/core/tools/niwa/repo"
)

var update = flag.Bool("update", false, "rewrite the golden BUILD file")

// testdata is relative to the repository root, where please runs tests.
const testdata = "tools/niwa/gomod/testdata"

var imports = map[string]string{"example.com/proto/p": "//third_party/proto:p"}

func TestRender(t *testing.T) {
	platformPackages := make([][]listedPackage, len(platforms))
	for i, platform := range platforms {
		output, err := os.ReadFile(filepath.Join(testdata, platform.String()+".json"))
		require.NoError(t, err)
		platformPackages[i], err = decode(output)
		require.NoError(t, err)
	}
	modules := resolve("example.com/root", platformPackages)
	patches := map[string][]string{"example.com/c": {"//third_party/go/patches:c.patch"}}
	content := render(modules, imports, patches)

	golden := filepath.Join(testdata, "third_party.golden")
	if *update {
		require.NoError(t, os.WriteFile(golden, content, 0o644))
	}
	expected, err := os.ReadFile(golden)
	require.NoError(t, err)
	require.Equal(t, string(expected), string(content))
}

func TestIndex(t *testing.T) {
	root := t.TempDir()
	golden, err := os.ReadFile(filepath.Join(testdata, "third_party.golden"))
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(root, "third_party/go"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "third_party/go/BUILD.plz"), golden, 0o644))
	r := &repo.Repo{Root: root, Config: &config.Config{Go: config.Go{ThirdParty: "third_party/go", Imports: imports}}}

	importPathToTarget, err := Index(r)
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"example.com/a":          "//third_party/go:example.com__a",
		"example.com/a/cpu":      "//third_party/go:example.com__a__cpu",
		"example.com/a/internal": "//third_party/go:example.com__a__internal",
		"example.com/a/unixonly": "//third_party/go:example.com__a__unixonly",
		"example.com/c":          "//third_party/go:example.com__c",
		"example.com/proto/p":    "//third_party/proto:p",
	}, importPathToTarget)
}
