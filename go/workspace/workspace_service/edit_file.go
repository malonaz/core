package workspace_service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"google.golang.org/grpc/codes"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	// snippetContextLines is how many lines the snippet shows either side of the edit, as Anthropic's str_replace does.
	snippetContextLines = 4
	maxBatchEdits       = 64
)

// EditFile implements the interface. Each old_string must occur exactly once.
func (s *Service) EditFile(ctx context.Context, request *pb.EditFileRequest) (*pb.EditFileResponse, error) {
	if request.GetPath() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "path is required").Err()
	}
	edits := request.GetEdits()
	if len(edits) == 0 || len(edits) > maxBatchEdits {
		return nil, status.Errorf(codes.InvalidArgument, "expected 1–%d edits", maxBatchEdits).Err()
	}
	for index, edit := range edits {
		if edit.GetOldString() == "" {
			return nil, status.Errorf(codes.InvalidArgument, "edit %d: old_string is required", index+1).Err()
		}
	}

	s.editMutex.Lock()
	defer s.editMutex.Unlock()

	path := s.resolvePath(request.GetPath())
	info, err := os.Stat(path)
	if err != nil {
		return nil, fileError(err)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, fileError(err)
	}

	edited := string(content)
	results := make([]*workspacepb.FileEditResult, 0, len(edits))
	for index, edit := range edits {
		oldString, newString := edit.GetOldString(), edit.GetNewString()
		prefix := ""
		if len(edits) > 1 {
			prefix = fmt.Sprintf("edit %d: ", index+1)
		}
		switch startLines := occurrenceLines(edited, oldString); len(startLines) {
		case 0:
			return nil, status.Errorf(codes.FailedPrecondition, "%sNo replacement was performed, old_string `%s` did not appear verbatim in %s.", prefix, oldString, request.GetPath()).Err()
		case 1:
		default:
			return nil, status.Errorf(codes.FailedPrecondition, "%sNo replacement was performed. Multiple occurrences of old_string `%s` in lines %v. Please ensure it is unique", prefix, oldString, startLines).Err()
		}
		// The 0-based line the edit starts on.
		replacementLine := strings.Count(edited[:strings.Index(edited, oldString)], "\n")
		edited = strings.Replace(edited, oldString, newString, 1)
		editSnippet := snippet(edited, replacementLine, strings.Count(newString, "\n"))
		results = append(results, &workspacepb.FileEditResult{
			StartLine: int32(replacementLine + 1),
			Snippet:   editSnippet,
		})
	}
	if err := writeFileAtomically(path, []byte(edited), info.Mode().Perm()); err != nil {
		return nil, fileError(err)
	}
	return &pb.EditFileResponse{Results: results}, nil
}

// writeFileAtomically replaces path via a temporary file in its target directory so concurrent readers never observe a
// truncated file, resolving symlinks so the link itself is preserved.
func writeFileAtomically(path string, data []byte, mode os.FileMode) error {
	target, err := filepath.EvalSymlinks(path)
	if err != nil {
		return err
	}
	temporaryFile, err := os.CreateTemp(filepath.Dir(target), ".edit-*")
	if err != nil {
		return err
	}
	temporaryPath := temporaryFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(temporaryPath)
		}
	}()
	if err := temporaryFile.Chmod(mode); err != nil {
		_ = temporaryFile.Close()
		return err
	}
	if _, err := temporaryFile.Write(data); err != nil {
		_ = temporaryFile.Close()
		return err
	}
	if err := temporaryFile.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporaryPath, target); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// occurrenceLines returns the 1-based line each non-overlapping occurrence of substr begins on.
func occurrenceLines(content, substr string) []int32 {
	var lines []int32
	line, scanned := 1, 0
	for {
		index := strings.Index(content[scanned:], substr)
		if index == -1 {
			return lines
		}
		line += strings.Count(content[scanned:scanned+index], "\n")
		lines = append(lines, int32(line))
		// Count the newlines inside the occurrence as we skip past it.
		line += strings.Count(substr, "\n")
		scanned += index + len(substr)
	}
}

// snippet returns the edited lines, from the 0-based replacementLine over newLineCount more, with
// snippetContextLines either side, numbered as <line>→<text>.
func snippet(content string, replacementLine, newLineCount int) string {
	lines := strings.Split(content, "\n")
	start := max(0, replacementLine-snippetContextLines)
	end := min(len(lines), replacementLine+snippetContextLines+newLineCount+1)
	var builder strings.Builder
	for index := start; index < end; index++ {
		fmt.Fprintf(&builder, lineNumberFormat, index+1, lines[index])
	}
	return builder.String()
}
