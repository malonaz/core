package workspace_service

import (
	"context"
	"fmt"
	"os"
	"strings"

	"google.golang.org/grpc/codes"

	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// snippetContextLines is how many lines the snippet shows either side of the edit, as Anthropic's str_replace does.
const snippetContextLines = 4

// EditFile implements the interface. It mirrors Anthropic's text editor str_replace: old_str must occur exactly once.
func (s *Service) EditFile(ctx context.Context, request *pb.EditFileRequest) (*pb.EditFileResponse, error) {
	path := s.resolvePath(request.GetPath())
	info, err := os.Stat(path)
	if err != nil {
		return nil, fileError(err)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, fileError(err)
	}
	oldStr, newStr := request.GetOldStr(), request.GetNewStr()
	switch startLines := occurrenceLines(string(content), oldStr); len(startLines) {
	case 0:
		return nil, status.Errorf(codes.FailedPrecondition, "No replacement was performed, old_str `%s` did not appear verbatim in %s.", oldStr, request.GetPath()).Err()
	case 1:
	default:
		return nil, status.Errorf(codes.FailedPrecondition, "No replacement was performed. Multiple occurrences of old_str `%s` in lines %v. Please ensure it is unique", oldStr, startLines).Err()
	}
	edited := strings.Replace(string(content), oldStr, newStr, 1)
	if err := os.WriteFile(path, []byte(edited), info.Mode()); err != nil {
		return nil, fileError(err)
	}
	// The 0-based line the edit starts on.
	replacementLine := strings.Count(string(content)[:strings.Index(string(content), oldStr)], "\n")
	return &pb.EditFileResponse{
		StartLine: int32(replacementLine + 1),
		Snippet:   snippet(edited, replacementLine, strings.Count(newStr, "\n")),
	}, nil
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
