package workspace_service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	defaultReadMaxBytes = 64 << 10
	maxReadMaxBytes     = 64 << 10
	maxReadFileBytes    = 2 << 20
	maxReadFiles        = 16
	// Arrow separates the line number from tab-indented code unambiguously.
	lineNumberFormat = "%6d→%s\n"
)

var errExpectedUTF8Text = errors.New("expected UTF-8 text of at most 2 MiB")

// ReadFiles reserves a byte share for every remaining file, rolling unused bytes forward.
func (s *Service) ReadFiles(ctx context.Context, request *pb.ReadFilesRequest) (*pb.ReadFilesResponse, error) {
	files := request.GetFiles()
	remaining := int(request.GetMaxBytes())
	if len(files) == 0 || len(files) > maxReadFiles || remaining < 0 || remaining > maxReadMaxBytes {
		return nil, status.Errorf(codes.InvalidArgument, "expected 1–%d files and max_bytes between 0 and %d", maxReadFiles, maxReadMaxBytes).Err()
	}
	for index, fileRead := range files {
		if fileRead.GetPath() == "" {
			return nil, status.Errorf(codes.InvalidArgument, "file %d: path is required", index+1).Err()
		}
		if fileRead.GetStartLine() < 0 || fileRead.GetEndLine() < 0 {
			return nil, status.Errorf(codes.InvalidArgument, "file %d: start_line and end_line must be non-negative", index+1).Err()
		}
		if fileRead.GetEndLine() > 0 && fileRead.GetEndLine() < fileRead.GetStartLine() {
			return nil, status.Errorf(codes.InvalidArgument, "file %d: end_line must not precede start_line", index+1).Err()
		}
	}
	if remaining == 0 {
		remaining = defaultReadMaxBytes
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	response := &pb.ReadFilesResponse{
		Results: make([]*workspacepb.FileReadResult, 0, len(files)),
	}
	pathToLineSet := map[string]map[int]bool{}
	for index, fileRead := range files {
		if err := ctx.Err(); err != nil {
			return nil, status.FromError(err, "reading files").Err()
		}
		budget := remaining / (len(files) - index)
		result := s.readFile(fileRead, budget, pathToLineSet)
		response.Results = append(response.Results, result)
		remaining -= len(result.Content)
	}
	return response, nil
}

func (s *Service) readFile(fileRead *workspacepb.FileRead, budget int, pathToLineSet map[string]map[int]bool) *workspacepb.FileReadResult {
	result := &workspacepb.FileReadResult{
		Path: strings.ToValidUTF8(fileRead.GetPath(), "?"),
	}
	resolvedPath := filepath.Clean(s.resolvePath(fileRead.GetPath()))
	info, err := os.Stat(resolvedPath)
	if err != nil {
		result.Error = fileReadStatus(fileErrorCode(err), err.Error())
		return result
	}
	if info.IsDir() {
		result.Error = fileReadStatus(codes.FailedPrecondition, "path is a directory; pass a file path")
		return result
	}
	content, err := readTextFile(resolvedPath, info)
	if err != nil {
		code := fileErrorCode(err)
		if errors.Is(err, errExpectedUTF8Text) {
			code = codes.FailedPrecondition
		}
		result.Error = fileReadStatus(code, err.Error())
		return result
	}
	if content == "" {
		if fileRead.GetStartLine() > 1 {
			result.Error = fileReadStatus(codes.OutOfRange, fmt.Sprintf("start_line %d exceeds file length (0 lines)", fileRead.GetStartLine()))
		}
		return result
	}

	lines := strings.Split(strings.TrimSuffix(content, "\n"), "\n")
	result.TotalLines = int32(len(lines))
	start := max(0, int(fileRead.GetStartLine())-1)
	if start >= len(lines) {
		result.Error = fileReadStatus(codes.OutOfRange, fmt.Sprintf("start_line %d exceeds file length (%d lines)", fileRead.GetStartLine(), len(lines)))
		return result
	}
	end := len(lines)
	if fileRead.GetEndLine() > 0 {
		end = min(end, int(fileRead.GetEndLine()))
	}

	lineSet := pathToLineSet[resolvedPath]
	if lineSet == nil {
		lineSet = map[int]bool{}
		pathToLineSet[resolvedPath] = lineSet
	}

	var output strings.Builder
	previousLine := -1
	for line := start; line < end; line++ {
		if lineSet[line] {
			continue
		}
		gap := ""
		if previousLine >= 0 && line > previousLine+1 {
			gap = "     ...\n"
		}
		text := fmt.Sprintf(lineNumberFormat, line+1, lines[line])
		if output.Len()+len(gap)+len(text) > budget {
			result.Truncated = true
			break
		}
		output.WriteString(gap)
		output.WriteString(text)
		lineSet[line] = true
		previousLine = line
	}
	result.Content = output.String()
	return result
}

func fileReadStatus(code codes.Code, message string) *statuspb.Status {
	return &statuspb.Status{
		Code:    int32(code),
		Message: strings.ToValidUTF8(message, "?"),
	}
}

func readTextFile(path string, info os.FileInfo) (string, error) {
	if !info.Mode().IsRegular() || info.Size() > maxReadFileBytes {
		return "", errExpectedUTF8Text
	}
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxReadFileBytes+1))
	if err != nil {
		return "", err
	}
	if len(data) > maxReadFileBytes || bytes.IndexByte(data, 0) >= 0 || !utf8.Valid(data) {
		return "", errExpectedUTF8Text
	}
	return string(data), nil
}
