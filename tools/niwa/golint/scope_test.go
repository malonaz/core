package golint

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExpandReverseImporters(t *testing.T) {
	root := t.TempDir()
	module := "example.com/app"
	writeTestFiles(t, root, map[string]string{
		"go.mod":                   "module example.com/app\ngo 1.24\n",
		"genproto/user/v1/user.go": "package userv1\ntype User struct{}\n",
		"payment/store/custom.go":  "package store\n",
		"gengo/payment/store/custom.go": `package store
import _ "example.com/app/genproto/user/v1"
`,
		"payment/service/service.go": `package service
import _ "example.com/app/gengo/payment/store"
`,
		"cmd/server/main.go": `package main
import _ "example.com/app/payment/service"
`,
		"unrelated/pkg.go": "package unrelated\n",
	})

	allGoFiles := []string{
		"genproto/user/v1/user.go",
		"payment/store/custom.go",
		"gengo/payment/store/custom.go",
		"payment/service/service.go",
		"cmd/server/main.go",
		"unrelated/pkg.go",
	}
	remapper := newRemapper(root, module, map[string]string{
		"example.com/app/gengo":    "example.com/app",
		"example.com/app/genproto": "example.com/app",
	})

	t.Run("leaf change scopes to leaf only", func(t *testing.T) {
		dirs := expandReverseImporters(root, module, allGoFiles, []string{"unrelated/pkg.go"}, remapper)
		patterns := resolveDirsToPatterns(dirs, "third_party/go", nil, remapper)
		require.Equal(t, []string{"./unrelated"}, patterns)
	})

	t.Run("remapped gengo package propagates to transitive callers", func(t *testing.T) {
		dirs := expandReverseImporters(root, module, allGoFiles, []string{"payment/store/custom.go"}, remapper)
		patterns := resolveDirsToPatterns(dirs, "third_party/go", nil, remapper)
		require.Equal(t, []string{"./cmd/server", "./gengo/payment/store", "./payment/service"}, patterns)
	})

	t.Run("regenerated genproto propagates to callers without linting genproto", func(t *testing.T) {
		dirs := expandReverseImporters(root, module, allGoFiles, []string{"genproto/user/v1/user.go"}, remapper)
		patterns := resolveDirsToPatterns(dirs, "third_party/go", nil, remapper)
		require.Equal(t, []string{"./cmd/server", "./gengo/payment/store", "./payment/service"}, patterns)
	})

	t.Run("deleted file in shared package still propagates to callers", func(t *testing.T) {
		dirs := expandReverseImporters(root, module, allGoFiles, []string{"payment/service/deleted.go"}, remapper)
		patterns := resolveDirsToPatterns(dirs, "third_party/go", nil, remapper)
		require.Equal(t, []string{"./cmd/server", "./payment/service"}, patterns)
	})
}

func TestNeedsFullRepo(t *testing.T) {
	require.True(t, needsFullRepo([]string{"go.mod"}, ""))
	require.True(t, needsFullRepo([]string{"niwa.yaml"}, ""))
	require.True(t, needsFullRepo([]string{"plugins/core_version.build_defs"}, ""))
	require.True(t, needsFullRepo([]string{"tools/niwa/golint/golint.go"}, ""))
	require.True(t, needsFullRepo([]string{"golint-baseline.yaml"}, "golint-baseline.yaml"))
	require.False(t, needsFullRepo([]string{"payment/service/charge.go", "payment/v1/payment.proto"}, "golint-baseline.yaml"))
}

func TestBatchSizeFromBytes(t *testing.T) {
	const giB = 1024 * 1024 * 1024
	require.Equal(t, 25, batchSizeFromBytes(0))
	require.Equal(t, 10, batchSizeFromBytes(2*giB))
	require.Equal(t, 25, batchSizeFromBytes(6*giB))
	require.Equal(t, 40, batchSizeFromBytes(12*giB))
	require.Equal(t, 60, batchSizeFromBytes(16*giB))
	require.Equal(t, 100, batchSizeFromBytes(32*giB))
}
