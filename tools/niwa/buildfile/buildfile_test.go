package buildfile

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// index is the third-party index the tests resolve against.
var index = map[string]string{
	"github.com/stretchr/testify/require": "//third_party/go:github.com__stretchr__testify__require",
	"google.golang.org/grpc":              "//third_party/go:google.golang.org__grpc",
	"example.com/protos/status":           "//third_party/proto:status",
}

func TestUpdate(t *testing.T) {
	tests := []struct {
		name  string
		files map[string]string
		// source maps a generated file to where it is read from, when not plz-out.
		source map[string]string
		// want holds the BUILD files afterwards, "" for one deleted.
		want    map[string]string
		wantErr string
	}{
		{
			name: "updates srcs and deps, keeping marked entries",
			files: map[string]string{
				"lib/BUILD": `
go_library(
    name = "lib",
    srcs = ["gone.go", "a.go"],
    visibility = ["//..."],
    deps = ["//stale", "//kept",  # keep
    ],
)
`,
				"lib/a.go":         "package lib\n\nimport (\n\t\"fmt\"\n\n\t\"google.golang.org/grpc/codes\"\n)\n",
				"lib/b.go":         "package lib\n\nimport \"example.com/repo/other\"\n",
				"lib/c_linux.go":   "package lib\n",
				"lib/c_windows.go": "package lib\n\nimport \"example.com/repo/windows\"\n",
				"other/BUILD":      "go_library(\n    name = \"other\",\n    srcs = [\"other.go\"],\n)\n",
				"other/other.go":   "package other\n",
			},
			want: map[string]string{
				"lib/BUILD": `go_library(
    name = "lib",
    srcs = [
        "a.go",
        "b.go",
        "c_linux.go",
    ],
    visibility = ["//..."],
    deps = [
        "//kept",  # keep
        "//other",
        "//third_party/go:google.golang.org__grpc",
    ],
)
`,
			},
		},
		{
			name: "creates the rules of a new package",
			files: map[string]string{
				"pkg/pkg.go":        "package pkg\n\nimport \"example.com/protos/status\"\n",
				"pkg/pkg_test.go":   "package pkg\n\nimport \"testing\"\n",
				"pkg/x_test.go":     "package pkg_test\n\nimport (\n\t\"example.com/repo/pkg\"\n\t\"github.com/stretchr/testify/require\"\n)\n",
				"tool/main.go":      "package main\n\nimport \"example.com/repo/pkg\"\n",
				"tool/main_test.go": "package main\n",
			},
			want: map[string]string{
				"pkg/BUILD.plz": `go_library(
    name = "pkg",
    srcs = ["pkg.go"],
    visibility = ["//..."],
    deps = ["//third_party/proto:status"],
)

go_test(
    name = "internal_test",
    srcs = ["pkg_test.go"],
    deps = [":pkg"],
)

go_test(
    name = "external_test",
    srcs = ["x_test.go"],
    external = True,
    deps = [
        ":pkg",
        "//third_party/go:github.com__stretchr__testify__require",
    ],
)
`,
				"tool/BUILD.plz": `go_binary(
    name = "tool",
    srcs = ["main.go"],
    visibility = ["//..."],
    deps = ["//pkg"],
)

go_test(
    name = "test",
    srcs = [
        "main.go",
        "main_test.go",
    ],
    deps = ["//pkg"],
)
`,
			},
		},
		{
			name: "resolves generated code from plz-out and remapped imports",
			files: map[string]string{
				"gen/BUILD": `
onyx_service_src(
    name = "copied.go",
    manifest = "//elsewhere:manifest",
)

go_library(
    name = "gen",
    srcs = [":copied.go"],
)
`,
				// A copy of the generated code is built by the rule generating it.
				"gen/copied.go":             "package gen\n",
				"gen/own.go":                "package gen\n\nimport \"example.com/repo/genproto/other\"\n",
				"plz-out/gen/gen/copied.go": "package gen\n\nimport \"github.com/stretchr/testify/require\"\n",
				"other/BUILD":               "go_library(\n    name = \"other\",\n    srcs = [\"other.go\"],\n)\n",
				"other/other.go":            "package other\n",
			},
			want: map[string]string{
				"gen/BUILD": `onyx_service_src(
    name = "copied.go",
    manifest = "//elsewhere:manifest",
)

go_library(
    name = "gen",
    srcs = [
        "own.go",
        ":copied.go",
    ],
    deps = [
        "//other",
        "//third_party/go:github.com__stretchr__testify__require",
    ],
)
`,
			},
		},
		{
			name: "deletes rules whose files are gone, and an emptied BUILD file",
			files: map[string]string{
				"lib/BUILD": `subinclude("//build_defs:go")

go_library(
    name = "lib",
    srcs = ["gone.go"],
)

go_test(
    name = "test",
    srcs = ["gone_test.go"],
    deps = [":lib"],
)
`,
				"lib/README.md": "",
			},
			want: map[string]string{"lib/BUILD": ""},
		},
		{
			name: "keeps a marked rule as written",
			files: map[string]string{
				"lib/BUILD": `# keep
go_library(
    name = "lib",
    srcs = ["a.go"],
    deps = ["//anything"],
)
`,
				"lib/a.go": "package lib\n",
			},
			want: map[string]string{
				"lib/BUILD": `# keep
go_library(
    name = "lib",
    srcs = ["a.go"],
    deps = ["//anything"],
)
`,
			},
		},
		{
			name: "resolves generated code from its copy when plz-out lacks it",
			files: map[string]string{
				"gen/BUILD":     "onyx_service_src(\n    name = \"copied.go\",\n    manifest = \"//x\",\n)\n\ngo_library(\n    name = \"gen\",\n    srcs = [\":copied.go\"],\n)\n",
				"gen/copied.go": "package gen\n\nimport \"github.com/stretchr/testify/require\"\n",
			},
			source: map[string]string{"plz-out/gen/gen/copied.go": "gen/copied.go"},
			want: map[string]string{
				"gen/BUILD": "onyx_service_src(\n    name = \"copied.go\",\n    manifest = \"//x\",\n)\n\ngo_library(\n    name = \"gen\",\n    srcs = [\":copied.go\"],\n    deps = [\"//third_party/go:github.com__stretchr__testify__require\"],\n)\n",
			},
		},
		{
			name: "fails when generated code is missing",
			files: map[string]string{
				"gen/BUILD": "onyx_service_src(\n    name = \"copied.go\",\n    manifest = \"//x\",\n)\n\ngo_library(\n    name = \"gen\",\n    srcs = [\":copied.go\"],\n)\n",
			},
			wantErr: "plz-out/gen/gen/copied.go is missing: build the codegen first",
		},
		{
			name: "resolves subrepo module imports without stripping or duplicating",
			files: map[string]string{
				"go/aip/BUILD": `go_library(
    name = "aip",
    srcs = ["aip.go"],
    deps = [
        "///core//go/aip",
        "///core//go/kept",  # keep
    ],
)
`,
				"go/aip/aip.go": "package aip\n\nimport (\n\t\"github.com/malonaz/core/genproto/ai/v1\"\n\t\"github.com/malonaz/core/go/aip\"\n)\n",
			},
			want: map[string]string{
				"go/aip/BUILD": `go_library(
    name = "aip",
    srcs = ["aip.go"],
    deps = [
        "///core//go/aip",
        "///core//go/kept",  # keep
        "///core//malonaz/ai/v1",
    ],
)
`,
			},
		},
		{
			name: "fails on an import no target builds, leaving the BUILD file",
			files: map[string]string{
				"lib/BUILD": "go_library(\n    name = \"lib\",\n    srcs = [\"a.go\"],\n)\n",
				"lib/a.go":  "package lib\n\nimport \"example.org/nowhere\"\n",
			},
			want: map[string]string{
				"lib/BUILD": "go_library(\n    name = \"lib\",\n    srcs = [\"a.go\"],\n)\n",
			},
			wantErr: "lib/BUILD: lib: no target builds example.org/nowhere",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			var files []string
			for file, content := range test.files {
				path := filepath.Join(root, file)
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
				require.NoError(t, os.WriteFile(path, []byte(strings.TrimPrefix(content, "\n")), 0o644))
				// plz-out is ignored by git: niwa only reads it for generated code.
				if !strings.HasPrefix(file, "plz-out/") {
					files = append(files, file)
				}
			}
			sort.Strings(files)
			dirToPkg, err := scan(context.Background(), root, files, "third_party/go")
			require.NoError(t, err)
			resolver := &resolver{
				module: "example.com/repo",
				remap: map[string]string{
					"example.com/repo/genproto":        "example.com/repo",
					"github.com/malonaz/core/genproto": "github.com/malonaz/core/malonaz",
				},
				subrepoModules:     map[string]string{"github.com/malonaz/core": "core"},
				importPathToTarget: index,
				dirToPkg:           dirToPkg,
				source: func(generated string) string {
					if copy, ok := test.source[generated]; ok {
						return copy
					}
					return generated
				},
			}
			_, err = update(context.Background(), root, resolver)
			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
			} else {
				require.NoError(t, err)
			}
			for file, want := range test.want {
				content, err := os.ReadFile(filepath.Join(root, file))
				if want == "" {
					require.ErrorIs(t, err, os.ErrNotExist, file)
					continue
				}
				require.NoError(t, err)
				require.Equal(t, want, string(content), file)
			}
		})
	}
}
