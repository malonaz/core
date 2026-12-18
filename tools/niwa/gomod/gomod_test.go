package gomod

import (
	"context"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
	content := render(modules, config.Go{Imports: imports, Patches: patches}, nil)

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

func TestRenderHostRedirectAndIndex(t *testing.T) {
	platformPackages := make([][]listedPackage, len(platforms))
	for i, platform := range platforms {
		output, err := os.ReadFile(filepath.Join(testdata, platform.String()+".json"))
		require.NoError(t, err)
		platformPackages[i], err = decode(output)
		require.NoError(t, err)
	}
	modules := resolve("example.com/root", platformPackages)
	goConfig := config.Go{
		ThirdParty:         "third_party/go",
		HostRedirectConfig: "CORE.THIRD_PARTY_GO",
		Imports:            imports,
	}
	content := render(modules, goConfig, nil)
	rendered := string(content)
	require.Contains(t, rendered, `if CONFIG.CORE.THIRD_PARTY_GO:`)
	require.Contains(t, rendered, `exported_deps = ["@//" + CONFIG.CORE.THIRD_PARTY_GO + ":" + _name]`)
	require.Contains(t, rendered, `"example.com__a"`)
	require.Contains(t, rendered, `"example.com__a__cpu"`)
	require.Contains(t, rendered, `"example.com__a__unixonly"`)
	require.Contains(t, rendered, `"example.com__c"`)
	require.Contains(t, rendered, "\nelse:\n")

	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "third_party/go"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "third_party/go/BUILD.plz"), content, 0o644))
	r := &repo.Repo{Root: root, Config: &config.Config{Go: goConfig}}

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

func TestRenderHostRedirectPartial(t *testing.T) {
	platformPackages := make([][]listedPackage, len(platforms))
	for i, platform := range platforms {
		output, err := os.ReadFile(filepath.Join(testdata, platform.String()+".json"))
		require.NoError(t, err)
		platformPackages[i], err = decode(output)
		require.NoError(t, err)
	}
	modules := resolve("example.com/root", platformPackages)
	goConfig := config.Go{
		ThirdParty:         "third_party/go",
		HostRedirectConfig: "CORE.THIRD_PARTY_GO",
		Imports:            imports,
	}
	// example.com/c is redirected; example.com/a/cpu is also redirected (mixed module example.com/a);
	// example.com/a, example.com/a/internal, and example.com/a/unixonly stay local to the subrepo.
	redirectedSet := map[string]bool{
		"example.com/c":     true,
		"example.com/a/cpu": true,
	}
	content := render(modules, goConfig, redirectedSet)
	rendered := string(content)

	redirectStart := strings.Index(rendered, "if CONFIG.CORE.THIRD_PARTY_GO:")
	require.Greater(t, redirectStart, 0)
	unconditional := rendered[:redirectStart]
	redirectBlock := rendered[redirectStart:]

	// Config settings, local-only targets, and mixed-module downloads live outside the redirect block.
	require.Contains(t, unconditional, `name = "__config_linux_amd64"`)
	require.Contains(t, unconditional, `name = "example.com__a"`)
	require.Contains(t, unconditional, `name = "example.com__a__unixonly"`)
	require.Contains(t, unconditional, `module = "example.com/a"`)
	require.NotContains(t, unconditional, `name = "example.com__a__cpu"`)
	require.NotContains(t, unconditional, `name = "example.com__c"`)

	// Only fully-redirected module downloads and redirected targets appear in the redirect block.
	require.Contains(t, redirectBlock, `"example.com__c"`)
	require.Contains(t, redirectBlock, `"example.com__a__cpu"`)
	require.NotContains(t, redirectBlock, `"example.com__a__unixonly"`)
	require.NotContains(t, redirectBlock, `"example.com__a",`)

	// Index still discovers both unconditional and fallback go_module targets.
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "third_party/go"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "third_party/go/BUILD.plz"), content, 0o644))
	r := &repo.Repo{Root: root, Config: &config.Config{Go: goConfig}}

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

func TestRenderSubrepoModules(t *testing.T) {
	platformPackages := make([][]listedPackage, len(platforms))
	for i, platform := range platforms {
		output, err := os.ReadFile(filepath.Join(testdata, platform.String()+".json"))
		require.NoError(t, err)
		platformPackages[i], err = decode(output)
		require.NoError(t, err)
	}
	modules := resolve("example.com/root", platformPackages)
	content := render(modules, config.Go{
		Imports:        imports,
		SubrepoModules: map[string]string{"example.com/c": "sub"},
	}, nil)
	rendered := string(content)
	require.NotContains(t, rendered, `name = "example.com__c"`)
	require.Contains(t, rendered, `deps = ["///sub//:c"]`)
	require.Contains(t, rendered, `":__config_linux_amd64": ["///sub//:c"]`)

	target, ok := subrepoTarget("github.com/malonaz/core/go/aip", map[string]string{"github.com/malonaz/core": "core"})
	require.True(t, ok)
	require.Equal(t, "///core//go/aip", target)
}

func TestWalkMatchesGoList(t *testing.T) {
	base := t.TempDir()
	writeFile := func(relPath, content string) {
		full := filepath.Join(base, relPath)
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte(content), 0o644))
	}

	// Third-party module A with OS- and arch-specific packages and a nested ignored submodule.
	writeFile("mod_a/go.mod", "module example.com/a\n\ngo 1.24\n")
	writeFile("mod_a/a.go", "package a\n\nimport _ \"example.com/a/cpu\"\n")
	writeFile("mod_a/a_linux.go", "package a\n\nimport _ \"example.com/a/linuxonly\"\n")
	writeFile("mod_a/a_darwin.go", "package a\n\nimport _ \"example.com/b\"\n")
	writeFile("mod_a/a_windows.go", "package a\n\nimport _ \"example.com/never\"\n")
	writeFile("mod_a/doc.go", "package documentation\n\nimport _ \"example.com/never\"\n")
	writeFile("mod_a/a_test.go", "package a\n\nimport _ \"example.com/never\"\n")
	writeFile("mod_a/cpu/cpu_arm64.go", "package cpu\n\nimport _ \"example.com/c\"\n")
	writeFile("mod_a/cpu/cpu_amd64.go", "package cpu\n")
	writeFile("mod_a/linuxonly/linuxonly.go", "//go:build linux\n\npackage linuxonly\n\nimport _ \"example.com/c\"\n")
	writeFile("mod_a/nested/go.mod", "module example.com/a/nested\n\ngo 1.24\n")
	writeFile("mod_a/nested/nested.go", "package nested\n")

	// Third-party module B with a cgo-guarded import.
	writeFile("mod_b/go.mod", "module example.com/b\n\ngo 1.24\n")
	writeFile("mod_b/b.go", "//go:build cgo\n\npackage b\n\nimport _ \"example.com/c\"\n")

	// Third-party module C (leaf package, zero third-party imports).
	writeFile("mod_c/go.mod", "module example.com/c\n\ngo 1.24\n")
	writeFile("mod_c/c.go", "package c\n\nimport \"fmt\"\n\nvar _ = fmt.Sprint\n")

	// Unused module to ensure ignored directories and testdata are skipped.
	writeFile("mod_ignored/go.mod", "module example.com/ignored\n\ngo 1.24\n")
	writeFile("mod_ignored/ignored.go", "package ignored\n")

	// Main repository module with ignore directive, testdata, nested submodule, external test,
	// and a >16 KiB header before imports.
	longComment := strings.Repeat("// padding comment line\n", 900)
	writeFile("repo/go.mod", `module example.com/root

go 1.24

require (
	example.com/a v1.0.0
	example.com/b v1.0.0
	example.com/c v1.0.0
	example.com/ignored v1.0.0
)

replace (
	example.com/a => ../mod_a
	example.com/b => ../mod_b
	example.com/c => ../mod_c
	example.com/ignored => ../mod_ignored
)

ignore ignored_dir
`)
	writeFile("repo/main.go", longComment+"package root\n\nimport _ \"example.com/a\"\n")
	writeFile("repo/main_test.go", "package root_test\n\nimport _ \"example.com/b\"\n")
	writeFile("repo/testdata/sample.go", "package sample\n\nimport _ \"example.com/ignored\"\n")
	writeFile("repo/ignored_dir/skip.go", "package skip\n\nimport _ \"example.com/ignored\"\n")
	writeFile("repo/submod/go.mod", "module example.com/root/submod\n\ngo 1.24\n")
	writeFile("repo/submod/sub.go", "package submod\n\nimport _ \"example.com/ignored\"\n")

	goBin := "tools/go/toolchain/bin/go"
	if _, err := os.Stat(goBin); err != nil {
		goBin, err = exec.LookPath("go")
		require.NoError(t, err)
	}
	goBin, err := filepath.Abs(goBin)
	require.NoError(t, err)
	t.Setenv("GOCACHE", filepath.Join(base, "gocache"))
	t.Setenv("GOMODCACHE", filepath.Join(base, "gomodcache"))
	r, err := repo.Open(filepath.Join(base, "repo"), goBin, "gofmt", "buf", "api-linter")
	require.NoError(t, err)

	ctx := context.Background()
	walkedPackages, redirectedSet, err := list(ctx, r, nil)
	require.NoError(t, err)
	require.Nil(t, redirectedSet)
	walkedRendered := string(render(resolve(r.Module, walkedPackages), config.Go{}, nil))

	goListPackages := make([][]listedPackage, len(platforms))
	for i, target := range platforms {
		env := []string{"GOOS=" + target.os, "GOARCH=" + target.arch, "CGO_ENABLED=1"}
		output, err := r.GoEnv(ctx, env, "list", "-e", "-deps", "-test", "-json=ImportPath,ForTest,Standard,Module,Imports", r.Module+"/...")
		require.NoError(t, err)
		goListPackages[i], err = decode(output)
		require.NoError(t, err)
	}
	goListRendered := string(render(resolve(r.Module, goListPackages), config.Go{}, nil))

	require.Equal(t, goListRendered, walkedRendered)
}

func TestWalkHostRedirectExcludeDirs(t *testing.T) {
	base := t.TempDir()
	writeFile := func(relPath, content string) {
		full := filepath.Join(base, relPath)
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte(content), 0o644))
	}

	writeFile("mod_shared/go.mod", "module example.com/shared\n\ngo 1.24\n")
	writeFile("mod_shared/shared.go", "package shared\n")

	writeFile("mod_lib/go.mod", "module example.com/lib\n\ngo 1.24\n")
	writeFile("mod_lib/lib.go", "package lib\n\nimport _ \"example.com/shared\"\n")

	writeFile("mod_toolonly/go.mod", "module example.com/toolonly\n\ngo 1.24\n")
	writeFile("mod_toolonly/toolonly.go", "package toolonly\n\nimport _ \"example.com/shared\"\n")

	writeFile("repo/go.mod", `module example.com/root

go 1.24

require (
	example.com/lib v1.0.0
	example.com/shared v1.0.0
	example.com/toolonly v1.0.0
)

replace (
	example.com/lib => ../mod_lib
	example.com/shared => ../mod_shared
	example.com/toolonly => ../mod_toolonly
)
`)
	writeFile("repo/niwa.yaml", "go:\n  host_redirect_config: CORE.THIRD_PARTY_GO\n  host_redirect_exclude_dirs:\n    - tools\n    - cmd\n")
	writeFile("repo/go/pkg/pkg.go", "package pkg\n\nimport _ \"example.com/lib\"\n")
	writeFile("repo/tools/mytool/main.go", "package main\n\nimport _ \"example.com/toolonly\"\n")

	goBin := "tools/go/toolchain/bin/go"
	if _, err := os.Stat(goBin); err != nil {
		goBin, err = exec.LookPath("go")
		require.NoError(t, err)
	}
	goBin, err := filepath.Abs(goBin)
	require.NoError(t, err)
	t.Setenv("GOCACHE", filepath.Join(base, "gocache"))
	t.Setenv("GOMODCACHE", filepath.Join(base, "gomodcache"))
	r, err := repo.Open(filepath.Join(base, "repo"), goBin, "gofmt", "buf", "api-linter")
	require.NoError(t, err)

	_, redirectedSet, err := list(context.Background(), r, nil)
	require.NoError(t, err)
	require.Equal(t, map[string]bool{
		"example.com/lib":    true,
		"example.com/shared": true,
	}, redirectedSet)
}

func TestReleaseTags(t *testing.T) {
	require.Equal(t, []string{"go1.1", "go1.2", "go1.3"}, releaseTags("go1.3.2"))
	require.Equal(t, []string{"go1.1", "go1.2"}, releaseTags("go1.2rc1"))
	require.Nil(t, releaseTags("devel"))
}

func TestIgnoredByGoMod(t *testing.T) {
	patterns := []ignorePattern{
		{anchored: false, path: "node_modules"},
		{anchored: true, path: "app/generated"},
	}
	require.True(t, ignoredByGoMod("node_modules", patterns))
	require.True(t, ignoredByGoMod("app/kantoku/node_modules/pkg", patterns))
	require.True(t, ignoredByGoMod("app/generated/foo", patterns))
	require.False(t, ignoredByGoMod("other/app/generated/foo", patterns))
	require.False(t, ignoredByGoMod("app/kantoku/src", patterns))
}

func TestWalkErrors(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "go.mod"), []byte("module example.com/root\n"), 0o644))
	r, err := repo.Open(root, filepath.Join(root, "missing-go"), "gofmt", "buf", "api-linter")
	require.NoError(t, err)
	_, _, err = list(context.Background(), r, nil)
	require.Error(t, err)
}

func TestCollectRepoFilesExtra(t *testing.T) {
	root := t.TempDir()
	write := func(file, content string) {
		require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(root, file)), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(root, file), []byte(content), 0o644))
	}
	write("go.mod", "module example.com/root\n")
	write(".gitignore", "/genproto/\n*.tmpl.go\n")
	write("svc/svc.go", "package svc\n")
	write("svc/service.tmpl.go", "package svc\n")
	write("genproto/v1/a.pb.go", "package v1\n")

	r, err := repo.Open(root, "go", "gofmt", "buf", "api-linter")
	require.NoError(t, err)
	ctx := context.Background()
	_, err = r.Git(ctx, "init")
	require.NoError(t, err)
	_, err = r.Git(ctx, "add", "go.mod", ".gitignore", "svc/svc.go")
	require.NoError(t, err)

	dirToFiles, err := collectRepoFiles(ctx, r, nil, []string{"svc/service.tmpl.go", "genproto/v1/a.pb.go", "svc/svc.go"})
	require.NoError(t, err)
	require.Equal(t, map[string][]string{
		filepath.Join(root, "svc"):         {"svc.go", "service.tmpl.go"},
		filepath.Join(root, "genproto/v1"): {"a.pb.go"},
	}, dirToFiles)
}
