package codegen

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/tools/niwa/repo"
)

func TestAttribute(t *testing.T) {
	genproto := destination{stripPrefix: "proto", dir: "genproto"}
	nameToTarget := map[string]*target{
		"//proto/v1:_v1#protoc_go": {Labels: []string{"codegen", "copy_generated_code:proto:genproto"}, OutputDirs: []string{"out_dir/**"}},
		"//proto/v1:_v1#protoc_js": {Labels: []string{"codegen", "copy_generated_code:proto:genproto"}, OutputDirs: []string{"out_dir/**"}},
		"//proto/v1:handwritten":   {Labels: []string{"codegen", "copy_generated_code:proto:genproto"}, Outs: []string{"extra.go"}},
		"//cmd/server:main.go":     {Labels: []string{"codegen", "copy_generated_code::"}, Outs: []string{"main.go"}},
		"//cmd/server:descriptor":  {Labels: []string{"codegen"}, OutputDirs: []string{"out_dir/**"}},
		"//cmd/server:k8s":         {Labels: []string{"codegen"}, Outs: []string{"k8s.yaml"}},
	}
	outputs := []string{
		"plz-out/gen/proto/v1/a.pb.go",
		"plz-out/gen/proto/v1/a_pb.ts",
		"plz-out/gen/proto/v1/extra.go",
		"plz-out/gen/cmd/server/main.go",
		"plz-out/gen/cmd/server/descriptor.pb",
		"plz-out/gen/cmd/server/k8s.yaml",
	}

	index, err := newIndex(nameToTarget)
	require.NoError(t, err)
	require.Equal(t, map[string]destination{
		"plz-out/gen/proto/v1/a.pb.go":   genproto,
		"plz-out/gen/proto/v1/a_pb.ts":   genproto,
		"plz-out/gen/proto/v1/extra.go":  genproto,
		"plz-out/gen/cmd/server/main.go": {dir: "."},
	}, attribute(index, outputs))

	generated := &Codegen{index: index, options: Options{Copy: true}}
	require.Equal(t, "genproto/v1/a.pb.go", generated.Source("plz-out/gen/proto/v1/a.pb.go"))
	require.Equal(t, "cmd/server/main.go", generated.Source("plz-out/gen/cmd/server/main.go"))
	require.Equal(t, "plz-out/gen/cmd/server/descriptor.pb", generated.Source("plz-out/gen/cmd/server/descriptor.pb"), "copied nowhere")

	uncommitted := &Codegen{index: index, options: Options{Copy: false}}
	require.Equal(t, "plz-out/gen/proto/v1/a.pb.go", uncommitted.Source("plz-out/gen/proto/v1/a.pb.go"), "reads plz-out when copy is disabled")
	require.Equal(t, "plz-out/gen/cmd/server/main.go", uncommitted.Source("plz-out/gen/cmd/server/main.go"), "reads plz-out when copy is disabled")
}

func TestSyncInPlaceCleanup(t *testing.T) {
	root := t.TempDir()
	write := func(file, content string) {
		require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(root, file)), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(root, file), []byte(content), 0o644))
	}
	write("plz-out/gen/cmd/a/main.go", "a")
	write("plz-out/gen/cmd/b/main.go", "b")
	write("cmd/a/handwritten.go", "keep")
	r := &repo.Repo{Root: root}

	first, err := plan(r, map[string]destination{
		"plz-out/gen/cmd/a/main.go": {dir: "."},
		"plz-out/gen/cmd/b/main.go": {dir: "."},
	})
	require.NoError(t, err)
	summary, err := sync(context.Background(), r, []string{"."}, first, true)
	require.NoError(t, err)
	require.Equal(t, ". 2 files, 2 written", summary)

	// Second full sync drops cmd/b/main.go (e.g. after switching branches): it and its empty dir go.
	second, err := plan(r, map[string]destination{
		"plz-out/gen/cmd/a/main.go": {dir: "."},
	})
	require.NoError(t, err)
	summary, err = sync(context.Background(), r, []string{"."}, second, true)
	require.NoError(t, err)
	require.Equal(t, ". 1 files, 1 deleted", summary)

	_, err = os.Stat(filepath.Join(root, "cmd/b"))
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(filepath.Join(root, "cmd/a/handwritten.go"))
	require.NoError(t, err)
}

func TestAttributeAmbiguous(t *testing.T) {
	nameToTarget := map[string]*target{
		"//proto/v1:go": {Labels: []string{"copy_generated_code:proto:genproto"}, OutputDirs: []string{"out_dir/**"}},
		"//proto/v1:js": {Labels: []string{"copy_generated_code:proto:gents"}, OutputDirs: []string{"out_dir/**"}},
	}
	_, err := newIndex(nameToTarget)
	require.Error(t, err)
}

func TestSync(t *testing.T) {
	for _, deleteStale := range []bool{true, false} {
		t.Run(map[bool]string{true: "full", false: "partial"}[deleteStale], func(t *testing.T) { testSync(t, deleteStale) })
	}
}

func testSync(t *testing.T, deleteStale bool) {
	root := t.TempDir()
	write := func(file, content string) {
		require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(root, file)), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(root, file), []byte(content), 0o644))
	}
	write("plz-out/gen/proto/v1/a.pb.go", "a")
	write("plz-out/gen/proto/v1/b.pb.go", "b")
	write("plz-out/gen/app/generated/aip/index.ts", "index")
	write("plz-out/gen/cmd/server/main.go", "main")
	write("genproto/v1/a.pb.go", "a")
	write("genproto/v1/b.pb.go", "stale content")
	write("genproto/v1/BUILD.plz", "kept beside copies")
	write("genproto/v1/removed.pb.go", "gone")
	write("genproto/old/BUILD.plz", "gone with its directory")
	write("genproto/old/deep/removed.pb.go", "gone")
	write("cmd/server/main.go", "old main")
	write("cmd/server/server.go", "not a copy")
	r := &repo.Repo{Root: root}

	outputToDestination := map[string]destination{
		"plz-out/gen/proto/v1/a.pb.go":   {stripPrefix: "proto", dir: "genproto"},
		"plz-out/gen/proto/v1/b.pb.go":   {stripPrefix: "proto", dir: "genproto"},
		"plz-out/gen/app/generated/aip":  {stripPrefix: "app/generated/aip", dir: "gents/aip"},
		"plz-out/gen/cmd/server/main.go": {dir: "."},
	}
	fileToSource, err := plan(r, outputToDestination)
	require.NoError(t, err)
	summary, err := sync(context.Background(), r, []string{".", "genproto", "gents", "gents/aip"}, fileToSource, deleteStale)
	require.NoError(t, err)
	if !deleteStale {
		// A partial build does not know every copy: stale ones stay.
		require.Equal(t, ". 1 files, 1 written; genproto 2 files, 1 written; gents 1 files, 1 written", summary)
		_, err := os.Stat(filepath.Join(root, "genproto/v1/removed.pb.go"))
		require.NoError(t, err)
		return
	}
	require.Equal(t, ". 1 files, 1 written; genproto 2 files, 1 written, 3 deleted; gents 1 files, 1 written", summary)

	for file, content := range map[string]string{
		"genproto/v1/a.pb.go":   "a",
		"genproto/v1/b.pb.go":   "b",
		"genproto/v1/BUILD.plz": "kept beside copies",
		"gents/aip/index.ts":    "index",
		"cmd/server/main.go":    "main",
		"cmd/server/server.go":  "not a copy",
	} {
		actual, err := os.ReadFile(filepath.Join(root, file))
		require.NoError(t, err, file)
		require.Equal(t, content, string(actual), file)
	}
	for _, file := range []string{"genproto/v1/removed.pb.go", "genproto/old"} {
		_, err := os.Stat(filepath.Join(root, file))
		require.ErrorIs(t, err, os.ErrNotExist, file)
	}
}

func TestCopyOwners(t *testing.T) {
	nameToTarget := map[string]*target{
		"//ads/v1:_v1#protoc_go":            {Labels: []string{"copy_generated_code::genproto"}, OutputDirs: []string{"out_dir/**"}},
		"//ads/v1:_v1#protoc_js":            {Labels: []string{"copy_generated_code::genproto"}, OutputDirs: []string{"out_dir/**"}},
		"//ads/store:handwritten":           {Labels: []string{"copy_generated_code::gengo"}},
		"//ads/service:service.tmpl.go":     {Labels: []string{"copy_generated_code::"}, Outs: []string{"service.tmpl.go"}},
		"//ads/service:descriptor":          {Labels: []string{"codegen"}, OutputDirs: []string{"out_dir/**"}},
		"//app:generated_aip":               {Labels: []string{"copy_generated_code:app/generated/aip:gents/aip"}, Outs: []string{"generated/aip"}},
		"//app:generated_stores":            {Labels: []string{"copy_generated_code:app/generated:gents"}, Outs: []string{"generated/hooks", "generated/store"}},
		"//tools/proto:genproto_thirdparty": {Labels: []string{"copy_generated_code:tools/proto/genproto:genproto"}, Outs: []string{"genproto"}},
	}
	fileToWant := map[string]map[string]bool{
		"genproto/ads/v1/annotations_pb.ts": {"//ads/v1:_v1#protoc_go": true, "//ads/v1:_v1#protoc_js": true},
		"genproto/google/type/date_pb.ts":   {"//tools/proto:genproto_thirdparty": true},
		"gengo/ads/store/store.go":          {"//ads/store:handwritten": true},
		"gents/aip/ads/v1.ts":               {"//app:generated_aip": true},
		"gents/store/ads.ts":                {"//app:generated_stores": true},
		"ads/service/service.tmpl.go":       {"//ads/service:service.tmpl.go": true},
		"ads/service/service.go":            {},
		"ads/v1/annotations.proto":          {},
	}
	actual := map[string]map[string]bool{}
	for file := range fileToWant {
		actual[file] = copyOwners(nameToTarget, []string{file})
	}
	require.Equal(t, fileToWant, actual)
}

func TestRebuildsEverything(t *testing.T) {
	fileToWant := map[string]bool{
		".plzconfig":                          true,
		".plzconfig.remote":                   true,
		"tools/proto/github_proto.build_defs": true,
		"app/build_defs/deploy":               true,
		"plugins/BUILD":                       true,
		"gateway/telephony/v1/BUILD":          false,
		"gateway/telephony/v1/a.proto":        false,
		"go.mod":                              false,
	}
	actual := map[string]bool{}
	for file := range fileToWant {
		actual[file] = rebuildsEverything(file)
	}
	require.Equal(t, fileToWant, actual)
}

func TestNeededByLint(t *testing.T) {
	root := t.TempDir()
	existing := filepath.Join(root, "plz-out/gen/cmd/existing/existing_main.go")
	require.NoError(t, os.MkdirAll(filepath.Dir(existing), 0o755))
	require.NoError(t, os.WriteFile(existing, []byte("package main\n"), 0o644))
	r := &repo.Repo{Root: root}

	cases := []struct {
		name             string
		target           *target
		hasChangedProtos bool
		want             bool
	}{
		{
			name:             "//third_party/proto/google/api:_google__api#srcs",
			target:           &target{Labels: []string{"codegen"}},
			hasChangedProtos: false,
			want:             false,
		},
		{
			name:             "//third_party/proto/google/api:_google__api#srcs",
			target:           &target{Labels: []string{"codegen"}},
			hasChangedProtos: true,
			want:             true,
		},
		{
			name:             "//third_party/proto/google/api:_google__api#protoc_go",
			target:           &target{Labels: []string{"codegen", "proto"}, OutputDirs: []string{"out_dir/**"}},
			hasChangedProtos: true,
			want:             false,
		},
		{
			name:             "//third_party/proto/google/api:_google__api#protoc_js",
			target:           &target{Labels: []string{"codegen", "proto"}, OutputDirs: []string{"out_dir/**"}},
			hasChangedProtos: true,
			want:             false,
		},
		{
			name:             "//cmd/server:k8s",
			target:           &target{Labels: []string{"codegen", "k8s"}, OutputDirs: []string{"_k8s"}},
			hasChangedProtos: true,
			want:             false,
		},
		{
			name:             "//cmd/server:_descriptor_set#protoc_bin",
			target:           &target{Labels: []string{"codegen", "proto"}, OutputDirs: []string{"out_dir/**"}},
			hasChangedProtos: true,
			want:             false,
		},
		{
			name:             "//app/kenji/common:generated_graphql",
			target:           &target{Labels: []string{"codegen"}, Outs: []string{"generated/graphql"}},
			hasChangedProtos: true,
			want:             false,
		},
		{
			name:             "//gateway/web:_handler#protoc_go",
			target:           &target{Labels: []string{"codegen", "proto"}, OutputDirs: []string{"out_dir/**"}},
			hasChangedProtos: false,
			want:             true,
		},
		{
			name:             "//cmd/missing:missing_main.go",
			target:           &target{Labels: []string{"codegen", "go"}, Outs: []string{"missing_main.go"}},
			hasChangedProtos: false,
			want:             true,
		},
		{
			name:             "//cmd/existing:existing_main.go",
			target:           &target{Labels: []string{"codegen", "go"}, Outs: []string{"existing_main.go"}},
			hasChangedProtos: false,
			want:             false,
		},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, neededByLint(r, tc.name, tc.target, tc.hasChangedProtos), "%s (hasChangedProtos=%v)", tc.name, tc.hasChangedProtos)
	}
}
