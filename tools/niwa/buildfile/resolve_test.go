package buildfile

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResolve(t *testing.T) {
	resolver := &resolver{
		module: "example.com/repo",
		remap: map[string]string{
			"example.com/repo/genproto":        "example.com/repo/proto",
			"github.com/malonaz/core/genproto": "github.com/malonaz/core/malonaz",
		},
		subrepoModules: map[string]string{
			"github.com/malonaz/core": "core",
		},
		importPathToTarget: map[string]string{
			"example.com/module":                "//third_party/go:example.com__module",
			"example.com/protos/status":         "//third_party/proto:status",
			"example.com/module/sub/pkg":        "//third_party/go:example.com__module__sub__pkg",
			"github.com/malonaz/core/go/custom": "///core//go/custom:alt",
		},
		dirToPkg: map[string]*pkg{
			"lib":         {targetSet: map[string]bool{"lib": true}},
			"proto/v1":    {targetSet: map[string]bool{"v1": true}},
			"parent":      {targetSet: map[string]bool{"child": true}},
			"new":         {hasGoFile: true},
			"lib/nothing": {targetSet: map[string]bool{"other": true}},
		},
	}
	tests := []struct {
		importPath string
		pkg        string
		wantDep    string
		wantOk     bool
	}{
		{importPath: "fmt", pkg: "lib", wantOk: true},
		{importPath: "net/http", pkg: "lib", wantOk: true},
		{importPath: "example.com/module", pkg: "lib", wantDep: "//third_party/go:example.com__module", wantOk: true},
		{importPath: "example.com/module/sub/pkg", pkg: "lib", wantDep: "//third_party/go:example.com__module__sub__pkg", wantOk: true},
		{importPath: "example.com/module/other", pkg: "lib", wantDep: "//third_party/go:example.com__module", wantOk: true},
		{importPath: "example.com/protos/status", pkg: "lib", wantDep: "//third_party/proto:status", wantOk: true},
		{importPath: "example.com/repo/lib", pkg: "other", wantDep: "//lib", wantOk: true},
		{importPath: "example.com/repo/lib", pkg: "lib", wantDep: ":lib", wantOk: true},
		{importPath: "example.com/repo/genproto/v1", pkg: "lib", wantDep: "//proto/v1", wantOk: true},
		{importPath: "example.com/repo/parent/child", pkg: "lib", wantDep: "//parent:child", wantOk: true},
		{importPath: "example.com/repo/new", pkg: "lib", wantDep: "//new", wantOk: true},
		{importPath: "github.com/malonaz/core/go/aip", pkg: "lib", wantDep: "///core//go/aip", wantOk: true},
		{importPath: "github.com/malonaz/core/go/aip", pkg: "go/aip", wantDep: "///core//go/aip", wantOk: true},
		{importPath: "github.com/malonaz/core/genproto/ai/v1", pkg: "lib", wantDep: "///core//malonaz/ai/v1", wantOk: true},
		{importPath: "github.com/malonaz/core", pkg: "lib", wantDep: "///core//:core", wantOk: true},
		{importPath: "github.com/malonaz/core/go/custom", pkg: "lib", wantDep: "///core//go/custom:alt", wantOk: true},
		{importPath: "example.com/repo/lib/nothing", pkg: "lib"},
		{importPath: "example.org/unknown", pkg: "lib"},
	}
	for _, test := range tests {
		t.Run(test.importPath, func(t *testing.T) {
			dep, ok := resolver.resolve(test.importPath, test.pkg)
			require.Equal(t, test.wantOk, ok)
			require.Equal(t, test.wantDep, dep)
		})
	}
}

func TestLabel(t *testing.T) {
	tests := []struct {
		value, pkg, relativeTo, want string
	}{
		{value: ":a", pkg: "x/y", relativeTo: "x/y", want: ":a"},
		{value: ":a", pkg: "x/y", relativeTo: "z", want: "//x/y:a"},
		{value: "//x/y:y", pkg: "z", relativeTo: "z", want: "//x/y"},
		{value: "//x/y", pkg: "z", relativeTo: "x/y", want: ":y"},
		{value: "//:root", pkg: "z", relativeTo: "z", want: "//:root"},
		{value: "///core//x:y", pkg: "z", relativeTo: "z", want: "///core//x:y"},
		{value: "///core//x/y:y", pkg: "z", relativeTo: "z", want: "///core//x/y"},
		{value: "///core//x/y", pkg: "z", relativeTo: "x/y", want: "///core//x/y"},
		{value: "///core//:root", pkg: "z", relativeTo: "z", want: "///core//:root"},
	}
	for _, test := range tests {
		t.Run(test.value, func(t *testing.T) {
			parsed, ok := parseLabel(test.value, test.pkg)
			require.True(t, ok)
			require.Equal(t, test.want, parsed.relativeTo(test.relativeTo))
		})
	}
	for _, value := range []string{"file.go", "@core//x", "///core", "////x:y", "///core//"} {
		_, ok := parseLabel(value, "z")
		require.False(t, ok, value)
	}
}
