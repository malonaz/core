package diff_service

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/gengo/diff/store"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
)

const sampleMultiFilePatch = `diff --git a/README.md b/README.md
index 1111111..2222222 100644
--- a/README.md
+++ b/README.md
@@ -1,3 +1,4 @@
 # Title
-Old line
+New line
+Extra line
 Footer
diff --git a/pkg/added.go b/pkg/added.go
new file mode 100644
index 0000000..3333333
--- /dev/null
+++ b/pkg/added.go
@@ -0,0 +1,3 @@
+package pkg
+
+func Hello() string { return "hi" }
diff --git a/pkg/removed.go b/pkg/removed.go
deleted file mode 100644
index 4444444..0000000
--- a/pkg/removed.go
+++ /dev/null
@@ -1,2 +0,0 @@
-package pkg
-var dead = true
diff --git a/pkg/old_name.go b/pkg/new_name.go
similarity index 85%
rename from pkg/old_name.go
rename to pkg/new_name.go
index 5555555..6666666 100644
--- a/pkg/old_name.go
+++ b/pkg/new_name.go
@@ -1,2 +1,2 @@
 package pkg
-var x = 1
+var x = 2
diff --git a/assets/logo.png b/assets/logo.png
new file mode 100644
index 0000000..7777777
Binary files /dev/null and b/assets/logo.png differ
`

func TestParseUnifiedDiff(t *testing.T) {
	parsed, err := parseUnifiedDiff(sampleMultiFilePatch)
	require.NoError(t, err)
	require.Len(t, parsed.files, 5)
	require.EqualValues(t, 6, parsed.additions)
	require.EqualValues(t, 4, parsed.deletions)

	require.Equal(t, &diffpb.DiffFile{
		Path:       "README.md",
		ChangeType: diffpb.DiffFileChangeType_DIFF_FILE_CHANGE_TYPE_MODIFIED,
		Additions:  2,
		Deletions:  1,
	}, parsed.files[0])
	require.Equal(t, &diffpb.DiffFile{
		Path:       "pkg/added.go",
		ChangeType: diffpb.DiffFileChangeType_DIFF_FILE_CHANGE_TYPE_ADDED,
		Additions:  3,
		Deletions:  0,
	}, parsed.files[1])
	require.Equal(t, &diffpb.DiffFile{
		Path:       "pkg/removed.go",
		ChangeType: diffpb.DiffFileChangeType_DIFF_FILE_CHANGE_TYPE_DELETED,
		Additions:  0,
		Deletions:  2,
	}, parsed.files[2])
	require.Equal(t, &diffpb.DiffFile{
		Path:       "pkg/new_name.go",
		OldPath:    "pkg/old_name.go",
		ChangeType: diffpb.DiffFileChangeType_DIFF_FILE_CHANGE_TYPE_RENAMED,
		Additions:  1,
		Deletions:  1,
	}, parsed.files[3])
	require.Equal(t, &diffpb.DiffFile{
		Path:       "assets/logo.png",
		ChangeType: diffpb.DiffFileChangeType_DIFF_FILE_CHANGE_TYPE_ADDED,
		Binary:     true,
	}, parsed.files[4])
}

func TestParseUnifiedDiff_SpecialCases(t *testing.T) {
	t.Run("SpacesAndNoNewline", func(t *testing.T) {
		patch := `diff --git a/docs/my guide.md b/docs/my guide.md
index 1111111..2222222 100644
--- a/docs/my guide.md
+++ b/docs/my guide.md
@@ -1 +1,2 @@
-+++ old marker
+--- new marker
+second line
\ No newline at end of file
`
		parsed, err := parseUnifiedDiff(patch)
		require.NoError(t, err)
		require.Len(t, parsed.files, 1)
		require.Equal(t, "docs/my guide.md", parsed.files[0].GetPath())
		require.EqualValues(t, 2, parsed.files[0].GetAdditions())
		require.EqualValues(t, 1, parsed.files[0].GetDeletions())
	})

	t.Run("EmptyNewFileAndPureRename", func(t *testing.T) {
		patch := `diff --git a/empty.txt b/empty.txt
new file mode 100644
index 0000000..e69de29
diff --git a/a.txt b/b.txt
similarity index 100%
rename from a.txt
rename to b.txt
`
		parsed, err := parseUnifiedDiff(patch)
		require.NoError(t, err)
		require.Len(t, parsed.files, 2)
		require.Equal(t, diffpb.DiffFileChangeType_DIFF_FILE_CHANGE_TYPE_ADDED, parsed.files[0].GetChangeType())
		require.Equal(t, "empty.txt", parsed.files[0].GetPath())
		require.Equal(t, diffpb.DiffFileChangeType_DIFF_FILE_CHANGE_TYPE_RENAMED, parsed.files[1].GetChangeType())
		require.Equal(t, "a.txt", parsed.files[1].GetOldPath())
		require.Equal(t, "b.txt", parsed.files[1].GetPath())
	})

	t.Run("QuotedPaths", func(t *testing.T) {
		patch := `diff --git "a/dir/hello\tworld.txt" "b/dir/hello\tworld.txt"
new file mode 100644
index 0000000..1111111
--- /dev/null
+++ "b/dir/hello\tworld.txt"
@@ -0,0 +1 @@
+ok
`
		parsed, err := parseUnifiedDiff(patch)
		require.NoError(t, err)
		require.Len(t, parsed.files, 1)
		require.Equal(t, "dir/hello\tworld.txt", parsed.files[0].GetPath())
		require.EqualValues(t, 1, parsed.files[0].GetAdditions())
	})
}

func TestParseUnifiedDiff_MalformedAndLimits(t *testing.T) {
	for _, tc := range []struct {
		name  string
		patch string
	}{
		{name: "Empty", patch: ""},
		{name: "NotAUnifiedDiff", patch: "hello world\n+not a diff\n"},
		{name: "GarbageBeforeHeader", patch: "random preamble\ndiff --git a/x b/x\n"},
		{name: "BrokenHeader", patch: "diff --git a/only_one_path\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseUnifiedDiff(tc.patch)
			require.Error(t, err)
		})
	}

	t.Run("ExceedsMaxDiffFiles", func(t *testing.T) {
		var builder strings.Builder
		for i := 0; i <= maxDiffFiles; i++ {
			fmt.Fprintf(&builder, "diff --git a/f%d b/f%d\nnew file mode 100644\n", i, i)
		}
		_, err := parseUnifiedDiff(builder.String())
		require.Error(t, err)
	})
}

func TestSliceUnifiedDiff(t *testing.T) {
	full, files, err := sliceUnifiedDiff(sampleMultiFilePatch, nil)
	require.NoError(t, err)
	require.Equal(t, sampleMultiFilePatch, full)
	require.Len(t, files, 5)

	sliced, files, err := sliceUnifiedDiff(sampleMultiFilePatch, []string{"pkg/added.go", "pkg/old_name.go"})
	require.NoError(t, err)
	require.Len(t, files, 2)
	require.Equal(t, "pkg/added.go", files[0].GetPath())
	require.Equal(t, "pkg/new_name.go", files[1].GetPath())
	require.Contains(t, sliced, "diff --git a/pkg/added.go b/pkg/added.go")
	require.Contains(t, sliced, "diff --git a/pkg/old_name.go b/pkg/new_name.go")
	require.NotContains(t, sliced, "README.md")

	empty, files, err := sliceUnifiedDiff(sampleMultiFilePatch, []string{"does/not/exist.go"})
	require.NoError(t, err)
	require.Empty(t, empty)
	require.Empty(t, files)
}

func TestPatchZstdRoundTrip(t *testing.T) {
	compressed := store.CompressPatch(sampleMultiFilePatch)
	require.NotEmpty(t, compressed)
	require.Less(t, len(compressed), len(sampleMultiFilePatch))

	decompressed, err := store.DecompressPatch(compressed)
	require.NoError(t, err)
	require.Equal(t, sampleMultiFilePatch, decompressed)
}

func TestParseUnifiedDiff_CRLF(t *testing.T) {
	crlfPatch := strings.ReplaceAll(sampleMultiFilePatch, "\n", "\r\n")
	parsed, err := parseUnifiedDiff(crlfPatch)
	require.NoError(t, err)
	require.Len(t, parsed.files, 5)
	require.Equal(t, "pkg/new_name.go", parsed.files[3].GetPath())
	require.Equal(t, "pkg/old_name.go", parsed.files[3].GetOldPath())
	require.Equal(t, diffpb.DiffFileChangeType_DIFF_FILE_CHANGE_TYPE_RENAMED, parsed.files[3].GetChangeType())
	require.True(t, parsed.files[4].GetBinary())
	require.Equal(t, "assets/logo.png", parsed.files[4].GetPath())
}
