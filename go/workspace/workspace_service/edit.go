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

// Edit implements the interface. Each old_str must occur exactly once.
func (s *Service) Edit(ctx context.Context, request *pb.EditRequest) (*pb.EditResponse, error) {
	edits, batched, err := resolveFileEdits(request)
	if err != nil {
		return nil, err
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
	results := make([]*workspacepb.EditResult, 0, len(edits))
	for index, edit := range edits {
		oldStr, newStr := edit.GetOldStr(), edit.GetNewStr()
		prefix := ""
		if batched {
			prefix = fmt.Sprintf("edit %d: ", index+1)
		}
		switch startLines := occurrenceLines(edited, oldStr); len(startLines) {
		case 0:
			return nil, status.Errorf(codes.FailedPrecondition, "%sNo replacement was performed, old_str `%s` did not appear verbatim in %s.", prefix, oldStr, request.GetPath()).Err()
		case 1:
		default:
			return nil, status.Errorf(codes.FailedPrecondition, "%sNo replacement was performed. Multiple occurrences of old_str `%s` in lines %v. Please ensure it is unique", prefix, oldStr, startLines).Err()
		}
		// The 0-based line the edit starts on.
		replacementLine := strings.Count(edited[:strings.Index(edited, oldStr)], "\n")
		edited = strings.Replace(edited, oldStr, newStr, 1)
		editSnippet := snippet(edited, replacementLine, strings.Count(newStr, "\n"))
		results = append(results, &workspacepb.EditResult{
			StartLine: int32(replacementLine + 1),
			Snippet:   editSnippet,
		})
	}
	if err := writeFileAtomically(path, []byte(edited), info.Mode().Perm()); err != nil {
		return nil, fileError(err)
	}

	if batched {
		return &pb.EditResponse{Results: results}, nil
	}
	return &pb.EditResponse{
		StartLine: results[0].GetStartLine(),
		Snippet:   results[0].GetSnippet(),
	}, nil
}

func resolveFileEdits(request *pb.EditRequest) ([]*workspacepb.FileEdit, bool, error) {
	hasSingle := request.GetOldStr() != "" || request.GetNewStr() != ""
	hasBatch := len(request.GetEdits()) > 0
	if hasSingle && hasBatch {
		return nil, false, status.Errorf(codes.InvalidArgument, "either old_str or edits must be set, not both").Err()
	}
	if hasBatch {
		if len(request.GetEdits()) > maxBatchEdits {
			return nil, false, status.Errorf(codes.InvalidArgument, "at most %d edits per call", maxBatchEdits).Err()
		}
		for index, edit := range request.GetEdits() {
			if edit.GetOldStr() == "" {
				return nil, false, status.Errorf(codes.InvalidArgument, "edit %d: old_str is required", index+1).Err()
			}
		}
		return request.GetEdits(), true, nil
	}
	if request.GetOldStr() == "" {
		return nil, false, status.Errorf(codes.InvalidArgument, "either old_str or edits must be set").Err()
	}
	return []*workspacepb.FileEdit{{OldStr: request.GetOldStr(), NewStr: request.GetNewStr()}}, false, nil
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
// snippetContextLines either side, numbered as by `cat -n`.
func snippet(content string, replacementLine, newLineCount int) string {
	lines := strings.Split(content, "\n")
	start := max(0, replacementLine-snippetContextLines)
	end := min(len(lines), replacementLine+snippetContextLines+newLineCount+1)
	var builder strings.Builder
	for index := start; index < end; index++ {
		fmt.Fprintf(&builder, "%6d\t%s\n", index+1, lines[index])
	}
	return builder.String()
}
