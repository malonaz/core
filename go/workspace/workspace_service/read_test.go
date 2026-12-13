package workspace_service

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestRead(t *testing.T) {
	service, directory := newTestService(t)
	writeTestFile(t, filepath.Join(directory, "file.go"), "package main\nfunc One() {}\nfunc Two() {}\nfunc Three() {}\n")
	writeTestFile(t, filepath.Join(directory, "notes.txt"), "one\ntwo\nthree\n")
	writeTestFile(t, filepath.Join(directory, "empty.txt"), "")

	readRequest := &pb.ReadRequest{
		Files: []*workspacepb.FileRead{
			{Path: "file.go", StartLine: 2, EndLine: 3},
			{Path: "file.go", StartLine: 3, EndLine: 4},
			{Path: "notes.txt", StartLine: 2, EndLine: 2},
			{Path: "notes.txt"},
			{Path: "empty.txt"},
		},
	}
	readResponse, err := service.Read(context.Background(), readRequest)
	require.NoError(t, err)
	expected := &pb.ReadResponse{
		Results: []*workspacepb.FileReadResult{
			{
				Path:       "file.go",
				Content:    "     2\tfunc One() {}\n     3\tfunc Two() {}\n",
				TotalLines: 4,
			},
			{
				Path:       "file.go",
				Content:    "     4\tfunc Three() {}\n",
				TotalLines: 4,
			},
			{
				Path:       "notes.txt",
				Content:    "     2\ttwo\n",
				TotalLines: 3,
			},
			{
				Path:       "notes.txt",
				Content:    "     1\tone\n     ...\n     3\tthree\n",
				TotalLines: 3,
			},
			{
				Path:       "empty.txt",
				TotalLines: 0,
			},
		},
	}
	grpcrequire.Equal(t, expected, readResponse)
}

func TestReadBudgetAndDefault(t *testing.T) {
	service, directory := newTestService(t)
	writeTestFile(t, filepath.Join(directory, "a"), "one\ntwo\n")
	writeTestFile(t, filepath.Join(directory, "b"), "x\n")

	// Budget is split fairly and unused bytes roll forward.
	readRequest := &pb.ReadRequest{
		MaxBytes: 24,
		Files:    []*workspacepb.FileRead{{Path: "a"}, {Path: "b"}},
	}
	readResponse, err := service.Read(context.Background(), readRequest)
	require.NoError(t, err)
	expected := &pb.ReadResponse{
		Results: []*workspacepb.FileReadResult{
			{Path: "a", Content: "     1\tone\n", TotalLines: 2, Truncated: true},
			{Path: "b", Content: "     1\tx\n", TotalLines: 1},
		},
	}
	grpcrequire.Equal(t, expected, readResponse)

	// Default max_bytes is 64 KiB (a ~32 KiB file fits untruncated when max_bytes is omitted).
	large := strings.Repeat("0123456789abcdef0123456789abcde\n", 1000)
	writeTestFile(t, filepath.Join(directory, "large.txt"), large)
	defaultRequest := &pb.ReadRequest{
		Files: []*workspacepb.FileRead{{Path: "large.txt"}},
	}
	defaultResponse, err := service.Read(context.Background(), defaultRequest)
	require.NoError(t, err)
	require.Len(t, defaultResponse.Results, 1)
	require.False(t, defaultResponse.Results[0].Truncated)
	require.Equal(t, int32(1000), defaultResponse.Results[0].TotalLines)
	require.Greater(t, len(defaultResponse.Results[0].Content), 32<<10)
}

func TestReadErrors(t *testing.T) {
	service, directory := newTestService(t)
	writeTestFile(t, filepath.Join(directory, "ok.txt"), "alpha\nbeta\n")
	writeTestFile(t, filepath.Join(directory, "binary"), "\x00")
	writeTestFile(t, filepath.Join(directory, "invalid_utf8"), "\xff\xfe")
	writeTestFile(t, filepath.Join(directory, "empty.txt"), "")

	// Per-file failures do not abort the rest of the batch.
	readRequest := &pb.ReadRequest{
		Files: []*workspacepb.FileRead{
			{Path: "."},
			{Path: "binary"},
			{Path: "invalid_utf8"},
			{Path: "ok.txt", StartLine: 10},
			{Path: "empty.txt", StartLine: 2},
			{Path: "ok.txt"},
		},
	}
	readResponse, err := service.Read(context.Background(), readRequest)
	require.NoError(t, err)
	expected := &pb.ReadResponse{
		Results: []*workspacepb.FileReadResult{
			{Path: ".", Error: "path is a directory; pass a file path"},
			{Path: "binary", Error: "expected UTF-8 text of at most 2 MiB"},
			{Path: "invalid_utf8", Error: "expected UTF-8 text of at most 2 MiB"},
			{Path: "ok.txt", TotalLines: 2, Error: "start_line 10 exceeds file length (2 lines)"},
			{Path: "empty.txt", Error: "start_line 2 exceeds file length (0 lines)"},
			{Path: "ok.txt", Content: "     1\talpha\n     2\tbeta\n", TotalLines: 2},
		},
	}
	grpcrequire.Equal(t, expected, readResponse)

	// Missing file reports an error on that entry.
	missingRequest := &pb.ReadRequest{Files: []*workspacepb.FileRead{{Path: "missing.txt"}}}
	missingResponse, err := service.Read(context.Background(), missingRequest)
	require.NoError(t, err)
	require.Len(t, missingResponse.Results, 1)
	require.NotEmpty(t, missingResponse.Results[0].Error)

	// Request-level validation errors.
	for name, invalidRequest := range map[string]*pb.ReadRequest{
		"empty files":        {},
		"negative max_bytes": {Files: []*workspacepb.FileRead{{Path: "ok.txt"}}, MaxBytes: -1},
		"excess max_bytes":   {Files: []*workspacepb.FileRead{{Path: "ok.txt"}}, MaxBytes: 65537},
		"empty path":         {Files: []*workspacepb.FileRead{{Path: ""}}},
		"inverted range":     {Files: []*workspacepb.FileRead{{Path: "ok.txt", StartLine: 5, EndLine: 2}}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := service.Read(context.Background(), invalidRequest)
			grpcrequire.Error(t, codes.InvalidArgument, err)
		})
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = service.Read(ctx, missingRequest)
	grpcrequire.Error(t, codes.Canceled, err)
}
