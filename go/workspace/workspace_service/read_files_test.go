package workspace_service

import (
	"bytes"
	"context"
	"image"
	"image/color"
	"image/gif"
	"image/jpeg"
	"image/png"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/ai"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestReadFiles(t *testing.T) {
	service, directory := newTestService(t)
	writeTestFile(t, filepath.Join(directory, "file.go"), "package main\n\tfunc One() {}\nfunc Two() {}\nfunc Three() {}\n")
	writeTestFile(t, filepath.Join(directory, "notes.txt"), "one\ntwo\nthree\n")
	writeTestFile(t, filepath.Join(directory, "empty.txt"), "")

	readFilesRequest := &pb.ReadFilesRequest{
		Files: []*workspacepb.FileRead{
			{Path: "file.go", StartLine: 2, EndLine: 3},
			{Path: "file.go", StartLine: 3, EndLine: 4},
			{Path: "notes.txt", StartLine: 2, EndLine: 2},
			{Path: "notes.txt"},
			{Path: "empty.txt"},
		},
	}
	readFilesResponse, err := service.ReadFiles(context.Background(), readFilesRequest)
	require.NoError(t, err)
	expected := &pb.ReadFilesResponse{
		Results: []*workspacepb.FileReadResult{
			{
				Path:       "file.go",
				Content:    "     2→\tfunc One() {}\n     3→func Two() {}\n",
				TotalLines: 4,
			},
			{
				Path:       "file.go",
				Content:    "     4→func Three() {}\n",
				TotalLines: 4,
			},
			{
				Path:       "notes.txt",
				Content:    "     2→two\n",
				TotalLines: 3,
			},
			{
				Path:       "notes.txt",
				Content:    "     1→one\n     ...\n     3→three\n",
				TotalLines: 3,
			},
			{
				Path:       "empty.txt",
				TotalLines: 0,
			},
		},
	}
	grpcrequire.Equal(t, expected, readFilesResponse)
}

func TestReadFilesBudgetAndDefault(t *testing.T) {
	service, directory := newTestService(t)
	writeTestFile(t, filepath.Join(directory, "a"), "one\ntwo\n")
	writeTestFile(t, filepath.Join(directory, "b"), "x\n")

	// Budget is split fairly and unused bytes roll forward.
	readFilesRequest := &pb.ReadFilesRequest{
		MaxBytes: 28,
		Files:    []*workspacepb.FileRead{{Path: "a"}, {Path: "b"}},
	}
	readFilesResponse, err := service.ReadFiles(context.Background(), readFilesRequest)
	require.NoError(t, err)
	expected := &pb.ReadFilesResponse{
		Results: []*workspacepb.FileReadResult{
			{Path: "a", Content: "     1→one\n", TotalLines: 2, Truncated: true},
			{Path: "b", Content: "     1→x\n", TotalLines: 1},
		},
	}
	grpcrequire.Equal(t, expected, readFilesResponse)

	// Default max_bytes is 64 KiB (a ~32 KiB file fits untruncated when max_bytes is omitted).
	large := strings.Repeat("0123456789abcdef0123456789abcde\n", 1000)
	writeTestFile(t, filepath.Join(directory, "large.txt"), large)
	defaultRequest := &pb.ReadFilesRequest{
		Files: []*workspacepb.FileRead{{Path: "large.txt"}},
	}
	defaultResponse, err := service.ReadFiles(context.Background(), defaultRequest)
	require.NoError(t, err)
	require.Len(t, defaultResponse.Results, 1)
	require.False(t, defaultResponse.Results[0].Truncated)
	require.Equal(t, int32(1000), defaultResponse.Results[0].TotalLines)
	require.Greater(t, len(defaultResponse.Results[0].Content), 32<<10)
}

func TestReadFilesErrors(t *testing.T) {
	service, directory := newTestService(t)
	writeTestFile(t, filepath.Join(directory, "ok.txt"), "alpha\nbeta\n")
	writeTestFile(t, filepath.Join(directory, "binary"), "\x00")
	writeTestFile(t, filepath.Join(directory, "invalid_utf8"), "\xff\xfe")
	writeTestFile(t, filepath.Join(directory, "empty.txt"), "")

	// Per-file failures do not abort the rest of the batch.
	readFilesRequest := &pb.ReadFilesRequest{
		Files: []*workspacepb.FileRead{
			{Path: "."},
			{Path: "binary"},
			{Path: "invalid_utf8"},
			{Path: "ok.txt", StartLine: 10},
			{Path: "empty.txt", StartLine: 2},
			{Path: "ok.txt"},
		},
	}
	readFilesResponse, err := service.ReadFiles(context.Background(), readFilesRequest)
	require.NoError(t, err)
	expected := &pb.ReadFilesResponse{
		Results: []*workspacepb.FileReadResult{
			{Path: ".", Error: &statuspb.Status{Code: int32(codes.FailedPrecondition), Message: "path is a directory; pass a file path"}},
			{Path: "binary", Error: &statuspb.Status{Code: int32(codes.FailedPrecondition), Message: "expected UTF-8 text of at most 2 MiB"}},
			{Path: "invalid_utf8", Error: &statuspb.Status{Code: int32(codes.FailedPrecondition), Message: "expected UTF-8 text of at most 2 MiB"}},
			{Path: "ok.txt", TotalLines: 2, Error: &statuspb.Status{Code: int32(codes.OutOfRange), Message: "start_line 10 exceeds file length (2 lines)"}},
			{Path: "empty.txt", Error: &statuspb.Status{Code: int32(codes.OutOfRange), Message: "start_line 2 exceeds file length (0 lines)"}},
			{Path: "ok.txt", Content: "     1→alpha\n     2→beta\n", TotalLines: 2},
		},
	}
	grpcrequire.Equal(t, expected, readFilesResponse)

	// Missing file reports NOT_FOUND on that entry.
	missingRequest := &pb.ReadFilesRequest{Files: []*workspacepb.FileRead{{Path: "missing.txt"}}}
	missingResponse, err := service.ReadFiles(context.Background(), missingRequest)
	require.NoError(t, err)
	require.Len(t, missingResponse.Results, 1)
	require.Equal(t, int32(codes.NotFound), missingResponse.Results[0].GetError().GetCode())
	require.NotEmpty(t, missingResponse.Results[0].GetError().GetMessage())

	// Request-level validation errors.
	for name, invalidRequest := range map[string]*pb.ReadFilesRequest{
		"empty files":        {},
		"negative max_bytes": {Files: []*workspacepb.FileRead{{Path: "ok.txt"}}, MaxBytes: -1},
		"excess max_bytes":   {Files: []*workspacepb.FileRead{{Path: "ok.txt"}}, MaxBytes: 65537},
		"empty path":         {Files: []*workspacepb.FileRead{{Path: ""}}},
		"inverted range":     {Files: []*workspacepb.FileRead{{Path: "ok.txt", StartLine: 5, EndLine: 2}}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := service.ReadFiles(context.Background(), invalidRequest)
			grpcrequire.Error(t, codes.InvalidArgument, err)
		})
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = service.ReadFiles(ctx, missingRequest)
	grpcrequire.Error(t, codes.Canceled, err)
}

func encodeTestPNG(t *testing.T, width, height int) []byte {
	t.Helper()
	source := image.NewRGBA(image.Rect(0, 0, width, height))
	source.Set(0, 0, color.RGBA{R: 255, G: 0, B: 0, A: 255})
	var buffer bytes.Buffer
	require.NoError(t, png.Encode(&buffer, source))
	return buffer.Bytes()
}

func encodeTestJPEG(t *testing.T, width, height int) []byte {
	t.Helper()
	source := image.NewRGBA(image.Rect(0, 0, width, height))
	source.Set(0, 0, color.RGBA{R: 0, G: 255, B: 0, A: 255})
	var buffer bytes.Buffer
	require.NoError(t, jpeg.Encode(&buffer, source, &jpeg.Options{Quality: 80}))
	return buffer.Bytes()
}

func encodeTestGIF(t *testing.T, width, height int) []byte {
	t.Helper()
	palette := color.Palette{color.Black, color.White}
	source := image.NewPaletted(image.Rect(0, 0, width, height), palette)
	source.SetColorIndex(0, 0, 1)
	var buffer bytes.Buffer
	require.NoError(t, gif.Encode(&buffer, source, nil))
	return buffer.Bytes()
}

func writeTestBytes(t *testing.T, path string, data []byte) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, data, 0o644))
}

func TestReadFilesImages(t *testing.T) {
	service, directory := newTestService(t)

	pngBytes := encodeTestPNG(t, 12, 8)
	jpegBytes := encodeTestJPEG(t, 16, 10)
	gifBytes := encodeTestGIF(t, 6, 4)
	minimalWebPBytes := []byte("RIFF\x04\x00\x00\x00WEBP")

	writeTestBytes(t, filepath.Join(directory, "screen.png"), pngBytes)
	writeTestBytes(t, filepath.Join(directory, "photo.jpg"), jpegBytes)
	writeTestBytes(t, filepath.Join(directory, "anim.gif"), gifBytes)
	writeTestBytes(t, filepath.Join(directory, "minimal.webp"), minimalWebPBytes)

	readFilesRequest := &pb.ReadFilesRequest{
		Files: []*workspacepb.FileRead{
			{Path: "screen.png"},
			{Path: "photo.jpg"},
			{Path: "anim.gif"},
			{Path: "minimal.webp"},
		},
	}
	readFilesResponse, err := service.ReadFiles(context.Background(), readFilesRequest)
	require.NoError(t, err)
	expected := &pb.ReadFilesResponse{
		Results: []*workspacepb.FileReadResult{
			{Path: "screen.png", Image: ai.NewImageFromData(pngBytes, "image/png")},
			{Path: "photo.jpg", Image: ai.NewImageFromData(jpegBytes, "image/jpeg")},
			{Path: "anim.gif", Image: ai.NewImageFromData(gifBytes, "image/gif")},
			{Path: "minimal.webp", Image: ai.NewImageFromData(minimalWebPBytes, "image/webp")},
		},
	}
	grpcrequire.Equal(t, expected, readFilesResponse)
}

func TestReadFilesMixedBatchAndImageErrors(t *testing.T) {
	service, directory := newTestService(t)

	// A 3 MiB PNG exceeds the 2 MiB text cap but fits within the 5 MiB image cap,
	// and must not consume the text max_bytes budget for subsequent text files.
	largePNG := make([]byte, 3<<20)
	copy(largePNG, encodeTestPNG(t, 4, 4))
	oversizedPNG := make([]byte, maxReadImageBytes+1)
	copy(oversizedPNG, encodeTestPNG(t, 2, 2))

	writeTestBytes(t, filepath.Join(directory, "large.png"), largePNG)
	writeTestBytes(t, filepath.Join(directory, "too_big.png"), oversizedPNG)
	writeTestBytes(t, filepath.Join(directory, "bitmap.bmp"), []byte("BM\x00\x00\x00\x00\x00\x00\x00\x00"))
	writeTestFile(t, filepath.Join(directory, "notes.txt"), "hello\nworld\n")

	readFilesRequest := &pb.ReadFilesRequest{
		MaxBytes: 32,
		Files: []*workspacepb.FileRead{
			{Path: "large.png"},
			{Path: "large.png", StartLine: 1, EndLine: 2},
			{Path: "too_big.png"},
			{Path: "bitmap.bmp"},
			{Path: "notes.txt"},
		},
	}
	readFilesResponse, err := service.ReadFiles(context.Background(), readFilesRequest)
	require.NoError(t, err)
	expected := &pb.ReadFilesResponse{
		Results: []*workspacepb.FileReadResult{
			{Path: "large.png", Image: ai.NewImageFromData(largePNG, "image/png")},
			{
				Path:  "large.png",
				Error: &statuspb.Status{Code: int32(codes.InvalidArgument), Message: "line ranges are not supported for image files"},
			},
			{
				Path:  "too_big.png",
				Error: &statuspb.Status{Code: int32(codes.ResourceExhausted), Message: "image exceeds 5 MiB limit (5242881 bytes)"},
			},
			{
				Path:  "bitmap.bmp",
				Error: &statuspb.Status{Code: int32(codes.FailedPrecondition), Message: "expected UTF-8 text of at most 2 MiB"},
			},
			{
				Path:       "notes.txt",
				Content:    "     1→hello\n     2→world\n",
				TotalLines: 2,
			},
		},
	}
	grpcrequire.Equal(t, expected, readFilesResponse)
}
