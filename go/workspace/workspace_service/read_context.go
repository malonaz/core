package workspace_service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const maxContextFileBytes = 2 << 20

// ReadContext reserves a share for every remaining query, rolling unused bytes forward.
func (s *Service) ReadContext(ctx context.Context, request *pb.ReadContextRequest) (*pb.ReadContextResponse, error) {
	queries := request.GetQueries()
	remaining := int(request.GetMaxBytes())
	if len(queries) == 0 || len(queries) > 16 || remaining < 0 || remaining > 65536 {
		return nil, status.Errorf(codes.InvalidArgument, "expected 1–16 queries and max_bytes between 0 and 65536").Err()
	}
	if remaining == 0 {
		remaining = 20 << 10
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	response := &pb.ReadContextResponse{}
	pathToLineSet := map[string]map[int]bool{}
	for index, query := range queries {
		result := s.readQuery(ctx, query, remaining/(len(queries)-index), pathToLineSet)
		if ctx.Err() != nil {
			return nil, status.FromError(ctx.Err(), "reading context").Err()
		}
		result.Error = strings.ToValidUTF8(result.Error, "?")
		response.Results = append(response.Results, result)
		remaining -= len(result.Content)
	}
	return response, nil
}

func (s *Service) readQuery(ctx context.Context, query *workspacepb.ContextQuery, budget int, pathToLineSet map[string]map[int]bool) *workspacepb.ContextResult {
	result := &workspacepb.ContextResult{}
	var patterns []string
	if query.GetPattern() != "" {
		patterns = append(patterns, query.GetPattern())
	}
	for _, symbol := range query.GetSymbols() {
		patterns = append(patterns, `\b`+regexp.QuoteMeta(symbol)+`\b`)
	}
	var pattern *regexp.Regexp
	var err error
	if len(patterns) > 0 {
		pattern, err = regexp.Compile(strings.Join(patterns, "|"))
		if err != nil {
			result.Error = err.Error()
			return result
		}
	}
	path := s.resolvePath(query.GetPath())
	info, err := os.Stat(path)
	if err != nil {
		result.Error = err.Error()
		return result
	}
	paths := []string{path}
	if info.IsDir() {
		if pattern == nil {
			result.Error = "directory requires pattern or symbols"
			return result
		}
		paths, result.Truncated, err = matchingPaths(ctx, path, pattern.String())
		if err != nil {
			result.Error = err.Error()
			return result
		}
	}
	var output strings.Builder
	for _, filename := range paths {
		if ctx.Err() != nil {
			break
		}
		content, err := readTextFile(filename)
		if err != nil {
			result.Error = err.Error()
			break
		}
		lines := strings.Split(strings.TrimSuffix(content, "\n"), "\n")
		if content == "" {
			continue
		}
		ranges := contextRanges(filename, content, lines, query, pattern, budget-output.Len())
		if pathToLineSet[filename] == nil {
			pathToLineSet[filename] = map[int]bool{}
		}
		label := filename
		if !filepath.IsAbs(query.GetPath()) {
			label, _ = filepath.Rel(s.directory, filename)
		}
		header := strings.ToValidUTF8(label, "?") + ":\n"
		for _, span := range ranges {
			for line := span.start; line < span.end; line++ {
				if pathToLineSet[filename][line] {
					continue
				}
				text := fmt.Sprintf("%6d\t%s\n", line+1, lines[line])
				if output.Len()+len(header)+len(text) > budget {
					result.Truncated = true
					result.Content = output.String()
					return result
				}
				output.WriteString(header)
				header = ""
				output.WriteString(text)
				pathToLineSet[filename][line] = true
			}
		}
	}
	result.Content = output.String()
	return result
}

// Let ripgrep prune ignored trees before opening or parsing files in the pod.
func matchingPaths(ctx context.Context, path, pattern string) ([]string, bool, error) {
	command := exec.CommandContext(ctx, "rg", "--no-config", "--files-with-matches", "--null", "--sort", "path", "--max-filesize", fmt.Sprint(maxContextFileBytes), "-e", pattern, "--", path)
	stdout, err := command.StdoutPipe()
	if err != nil {
		return nil, false, err
	}
	var diagnostic bytes.Buffer
	command.Stderr = &diagnostic
	if err := command.Start(); err != nil {
		return nil, false, err
	}
	const limit = 128 << 10
	data, readError := io.ReadAll(io.LimitReader(stdout, limit))
	truncated := len(data) == limit
	if truncated || readError != nil {
		_ = command.Process.Kill()
	}
	err = command.Wait()
	if readError != nil {
		return nil, false, readError
	}
	if err != nil && !truncated {
		if command.ProcessState.ExitCode() == 1 {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("search: %w: %.512s", err, diagnostic.String())
	}
	paths := strings.Split(string(data), "\x00")
	paths = paths[:len(paths)-1]
	return paths[:min(64, len(paths))], truncated || len(paths) > 64, nil
}

func readTextFile(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() > maxContextFileBytes {
		return "", fmt.Errorf("%s: expected a regular file of at most 2 MiB", path)
	}
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxContextFileBytes+1))
	if err != nil {
		return "", err
	}
	if len(data) > maxContextFileBytes || bytes.IndexByte(data, 0) >= 0 || !utf8.Valid(data) {
		return "", errors.New("expected UTF-8 text of at most 2 MiB")
	}
	return string(data), nil
}

// lineSpan is zero-based and half-open.
type lineSpan struct{ start, end int }

func contextRanges(path, content string, lines []string, query *workspacepb.ContextQuery, pattern *regexp.Regexp, budget int) []lineSpan {
	if pattern == nil {
		end := len(lines)
		if query.GetEndLine() > 0 {
			end = min(end, int(query.GetEndLine()))
		}
		return []lineSpan{{max(0, int(query.GetStartLine())-1), end}}
	}
	wholeFile := len(lines) <= 40 && len(content)+7*len(lines) <= budget
	var functions []lineSpan
	if filepath.Ext(path) == ".go" && !wholeFile {
		files := token.NewFileSet()
		file, err := parser.ParseFile(files, path, content, parser.SkipObjectResolution)
		if err == nil {
			for _, declaration := range file.Decls {
				function, ok := declaration.(*ast.FuncDecl)
				if !ok {
					continue
				}
				start := files.PositionFor(function.Pos(), false)
				end := files.PositionFor(function.End(), false)
				// Prefer the matching lines over a prefix of an oversized function.
				if end.Offset-start.Offset+7*(end.Line-start.Line+1) <= budget {
					functions = append(functions, lineSpan{start.Line - 1, end.Line})
				}
			}
		}
	}
	var ranges []lineSpan
	for index, line := range lines {
		if !pattern.MatchString(line) {
			continue
		}
		if wholeFile {
			return []lineSpan{{0, len(lines)}}
		}
		for len(functions) > 0 && functions[0].end <= index {
			functions = functions[1:]
		}
		span := lineSpan{max(0, index-snippetContextLines), min(len(lines), index+snippetContextLines+1)}
		if len(functions) > 0 && functions[0].start <= index {
			span = functions[0]
		}
		if n := len(ranges); n > 0 && span.start <= ranges[n-1].end {
			ranges[n-1].start = min(ranges[n-1].start, span.start)
			ranges[n-1].end = max(ranges[n-1].end, span.end)
		} else {
			ranges = append(ranges, span)
		}
	}
	return ranges
}
