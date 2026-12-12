package workspace_service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"

	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func readTestFile(t *testing.T, path string) string {
	t.Helper()
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(content)
}

func TestEditFile(t *testing.T) {
	service, directory := newTestService(t)
	path := filepath.Join(directory, "file.go")
	writeTestFile(t, path, "1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n11\n12\n")

	// The snippet shows 4 lines either side of the new lines.
	editFileRequest := &pb.EditFileRequest{Path: "file.go", OldStr: "6\n", NewStr: "six\nsix\n"}
	editFileResponse, err := service.EditFile(context.Background(), editFileRequest)
	require.NoError(t, err)
	expected := &pb.EditFileResponse{
		StartLine: 6,
		Snippet:   "     2\t2\n     3\t3\n     4\t4\n     5\t5\n     6\tsix\n     7\tsix\n     8\t7\n     9\t8\n    10\t9\n    11\t10\n    12\t11\n",
	}
	grpcrequire.Equal(t, expected, editFileResponse)
	require.Equal(t, "1\n2\n3\n4\n5\nsix\nsix\n7\n8\n9\n10\n11\n12\n", readTestFile(t, path))

	// At the file's start the snippet stops at its first line.
	editFileRequest = &pb.EditFileRequest{Path: path, OldStr: "1\n2", NewStr: "one"}
	editFileResponse, err = service.EditFile(context.Background(), editFileRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.EditFileResponse{StartLine: 1, Snippet: "     1\tone\n     2\t3\n     3\t4\n     4\t5\n     5\tsix\n"}, editFileResponse)
}

func TestEditFileErrors(t *testing.T) {
	service, directory := newTestService(t)
	path := filepath.Join(directory, "file.go")
	writeTestFile(t, path, "a := 1\nb := 1\n")

	for name, testCase := range map[string]struct {
		request *pb.EditFileRequest
		code    codes.Code
		message string
	}{
		"no match": {
			request: &pb.EditFileRequest{Path: "file.go", OldStr: "c := 2", NewStr: "c := 3"},
			code:    codes.FailedPrecondition,
			message: "No replacement was performed, old_str `c := 2` did not appear verbatim in file.go.",
		},
		"several matches": {
			request: &pb.EditFileRequest{Path: "file.go", OldStr: ":= 1", NewStr: ":= 0"},
			code:    codes.FailedPrecondition,
			message: "No replacement was performed. Multiple occurrences of old_str `:= 1` in lines [1 2]. Please ensure it is unique",
		},
		"missing file": {request: &pb.EditFileRequest{Path: "missing.go", OldStr: "a", NewStr: "b"}, code: codes.NotFound},
		"directory":    {request: &pb.EditFileRequest{Path: ".", OldStr: "a", NewStr: "b"}, code: codes.FailedPrecondition},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := service.EditFile(context.Background(), testCase.request)
			grpcrequire.Error(t, testCase.code, err)
			require.ErrorContains(t, err, testCase.message)
		})
	}
	require.Equal(t, "a := 1\nb := 1\n", readTestFile(t, path))
}

func TestOccurrenceLines(t *testing.T) {
	// A multi-line occurrence pushes the next one's line past its own newlines.
	require.Equal(t, []int32{1, 4}, occurrenceLines("x\ny\nz\nx\ny\n", "x\ny\n"))
	// A mid-line occurrence reports the line it begins on.
	require.Equal(t, []int32{2}, occurrenceLines("a\nb c\n", "c"))
}

func TestEditFileConcurrent(t *testing.T) {
	service, directory := newTestService(t)
	path := filepath.Join(directory, "file.go")

	const count = 20
	var initial, expected strings.Builder
	for index := range count {
		fmt.Fprintf(&initial, "line-%02d\n", index)
		fmt.Fprintf(&expected, "edited-%02d\n", index)
	}
	writeTestFile(t, path, initial.String())

	eg, ctxEg := errgroup.WithContext(context.Background())
	for index := range count {
		eg.Go(func() error {
			editFileRequest := &pb.EditFileRequest{
				Path:   "file.go",
				OldStr: fmt.Sprintf("line-%02d\n", index),
				NewStr: fmt.Sprintf("edited-%02d\n", index),
			}
			_, err := service.EditFile(ctxEg, editFileRequest)
			return err
		})
	}
	require.NoError(t, eg.Wait())
	require.Equal(t, expected.String(), readTestFile(t, path))
}

func TestEditFileSymlink(t *testing.T) {
	service, directory := newTestService(t)
	target := filepath.Join(directory, "target.go")
	link := filepath.Join(directory, "link.go")
	writeTestFile(t, target, "before\n")
	require.NoError(t, os.Symlink(target, link))

	editFileRequest := &pb.EditFileRequest{Path: "link.go", OldStr: "before", NewStr: "after"}
	_, err := service.EditFile(context.Background(), editFileRequest)
	require.NoError(t, err)

	info, err := os.Lstat(link)
	require.NoError(t, err)
	require.NotZero(t, info.Mode()&os.ModeSymlink)
	require.Equal(t, "after\n", readTestFile(t, target))
}

func TestEditFileBatch(t *testing.T) {
	service, directory := newTestService(t)
	path := filepath.Join(directory, "file.go")
	writeTestFile(t, path, "1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n")

	editFileRequest := &pb.EditFileRequest{
		Path: "file.go",
		Edits: []*pb.FileEdit{
			{OldStr: "2\n", NewStr: "two\n"},
			{OldStr: "9\n", NewStr: "nine\n"},
		},
	}
	editFileResponse, err := service.EditFile(context.Background(), editFileRequest)
	require.NoError(t, err)
	snippet1 := "     1\t1\n     2\ttwo\n     3\t3\n     4\t4\n     5\t5\n     6\t6\n     7\t7\n"
	snippet2 := "     5\t5\n     6\t6\n     7\t7\n     8\t8\n     9\tnine\n    10\t10\n    11\t\n"
	expected := &pb.EditFileResponse{
		StartLine: 2,
		Snippet:   snippet1 + "     ...\n" + snippet2,
		Results: []*pb.EditFileResult{
			{StartLine: 2, Snippet: snippet1},
			{StartLine: 9, Snippet: snippet2},
		},
	}
	grpcrequire.Equal(t, expected, editFileResponse)
	require.Equal(t, "1\ntwo\n3\n4\n5\n6\n7\n8\nnine\n10\n", readTestFile(t, path))

	// A failing second edit leaves the file completely untouched (atomic).
	_, err = service.EditFile(context.Background(), &pb.EditFileRequest{
		Path: "file.go",
		Edits: []*pb.FileEdit{
			{OldStr: "two\n", NewStr: "TWO\n"},
			{OldStr: "missing\n", NewStr: "nope\n"},
		},
	})
	grpcrequire.Error(t, codes.FailedPrecondition, err)
	require.ErrorContains(t, err, "edit 2: No replacement was performed")
	require.Equal(t, "1\ntwo\n3\n4\n5\n6\n7\n8\nnine\n10\n", readTestFile(t, path))

	// Mutual exclusion and empty-edit validation.
	_, err = service.EditFile(context.Background(), &pb.EditFileRequest{
		Path:   "file.go",
		OldStr: "two\n",
		Edits:  []*pb.FileEdit{{OldStr: "nine\n", NewStr: "NINE\n"}},
	})
	grpcrequire.Error(t, codes.InvalidArgument, err)
	_, err = service.EditFile(context.Background(), &pb.EditFileRequest{Path: "file.go"})
	grpcrequire.Error(t, codes.InvalidArgument, err)
}
