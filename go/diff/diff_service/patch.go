package diff_service

import (
	"fmt"
	"strconv"
	"strings"

	diffpb "github.com/malonaz/core/genproto/diff/v1"
)

const (
	maxPatchBytes         = 10 << 20
	maxCombinedPatchBytes = 16 << 20
	maxDiffFiles          = 5000
)

type patchSection struct {
	file *diffpb.DiffFile
	raw  string
}

type parsedPatch struct {
	files     []*diffpb.DiffFile
	additions int32
	deletions int32
	sections  []patchSection
}

// parseUnifiedDiff parses a unified git diff (`diff --git ...`), computing authoritative
// per-file summaries and totals while preserving each file's raw section for path slicing.
func parseUnifiedDiff(patch string) (*parsedPatch, error) {
	if len(patch) == 0 {
		return nil, fmt.Errorf("patch is empty")
	}
	if len(patch) > maxPatchBytes {
		return nil, fmt.Errorf("patch exceeds maximum size of %d bytes", maxPatchBytes)
	}
	return parseGitUnifiedDiff(patch)
}

// parseGitUnifiedDiff parses a git-generated unified diff without the pushed-patch byte cap.
// An empty diff is valid and returns zero files.
func parseGitUnifiedDiff(patch string) (*parsedPatch, error) {
	if len(strings.TrimSpace(patch)) == 0 {
		return &parsedPatch{}, nil
	}

	rawSections, err := splitDiffSections(patch)
	if err != nil {
		return nil, err
	}
	if len(rawSections) > maxDiffFiles {
		return nil, fmt.Errorf("patch touches %d files, exceeding limit of %d", len(rawSections), maxDiffFiles)
	}

	result := &parsedPatch{
		files:    make([]*diffpb.DiffFile, 0, len(rawSections)),
		sections: make([]patchSection, 0, len(rawSections)),
	}
	for _, raw := range rawSections {
		file, err := parseDiffSection(raw)
		if err != nil {
			return nil, err
		}
		result.files = append(result.files, file)
		result.additions += file.GetAdditions()
		result.deletions += file.GetDeletions()
		result.sections = append(result.sections, patchSection{file: file, raw: raw})
	}
	return result, nil
}

// sliceUnifiedDiff parses a stored unified diff and, if paths is non-empty, returns only
// the file sections whose path or old_path appears in paths.
func sliceUnifiedDiff(patch string, paths []string) (string, []*diffpb.DiffFile, error) {
	parsed, err := parseUnifiedDiff(patch)
	if err != nil {
		return "", nil, err
	}
	if len(paths) == 0 {
		return patch, parsed.files, nil
	}

	pathSet := make(map[string]struct{}, len(paths))
	for _, path := range paths {
		pathSet[path] = struct{}{}
	}

	var builder strings.Builder
	matched := make([]*diffpb.DiffFile, 0, len(paths))
	for _, section := range parsed.sections {
		_, matchPath := pathSet[section.file.GetPath()]
		_, matchOld := pathSet[section.file.GetOldPath()]
		if !matchPath && !(section.file.GetOldPath() != "" && matchOld) {
			continue
		}
		builder.WriteString(section.raw)
		matched = append(matched, section.file)
	}
	return builder.String(), matched, nil
}

func splitDiffSections(patch string) ([]string, error) {
	var starts []int
	offset := 0
	for offset < len(patch) {
		lineEnd := strings.IndexByte(patch[offset:], '\n')
		var line string
		var nextOffset int
		if lineEnd == -1 {
			line = patch[offset:]
			nextOffset = len(patch)
		} else {
			line = patch[offset : offset+lineEnd]
			nextOffset = offset + lineEnd + 1
		}
		if strings.HasPrefix(line, "diff --git ") {
			starts = append(starts, offset)
		}
		offset = nextOffset
	}
	if len(starts) == 0 {
		return nil, fmt.Errorf("patch must contain at least one 'diff --git' header")
	}
	if strings.TrimSpace(patch[:starts[0]]) != "" {
		return nil, fmt.Errorf("unexpected content before first 'diff --git' header")
	}

	sections := make([]string, len(starts))
	for i, start := range starts {
		end := len(patch)
		if i+1 < len(starts) {
			end = starts[i+1]
		}
		sections[i] = patch[start:end]
	}
	return sections, nil
}

func parseDiffSection(raw string) (*diffpb.DiffFile, error) {
	lines := strings.Split(raw, "\n")
	if len(lines) == 0 {
		return nil, fmt.Errorf("invalid diff section header")
	}
	headerLine := strings.TrimSuffix(lines[0], "\r")
	if !strings.HasPrefix(headerLine, "diff --git ") {
		return nil, fmt.Errorf("invalid diff section header")
	}

	headerOld, headerNew, err := parseDiffGitHeader(headerLine)
	if err != nil {
		return nil, err
	}

	var (
		oldPath    = headerOld
		newPath    = headerNew
		renameFrom string
		renameTo   string
		isNew      bool
		isDeleted  bool
		isRenamed  bool
		isBinary   bool
		inHunk     bool
		additions  int32
		deletions  int32
	)

	for _, rawLine := range lines[1:] {
		line := strings.TrimSuffix(rawLine, "\r")
		if strings.HasPrefix(line, "@@ ") {
			inHunk = true
			continue
		}
		if inHunk {
			if strings.HasPrefix(line, "+") {
				additions++
			} else if strings.HasPrefix(line, "-") {
				deletions++
			}
			continue
		}

		switch {
		case strings.HasPrefix(line, "new file mode "):
			isNew = true
		case strings.HasPrefix(line, "deleted file mode "):
			isDeleted = true
		case strings.HasPrefix(line, "rename from "):
			isRenamed = true
			renameFrom = unquoteGitPath(strings.TrimPrefix(line, "rename from "))
		case strings.HasPrefix(line, "rename to "):
			isRenamed = true
			renameTo = unquoteGitPath(strings.TrimPrefix(line, "rename to "))
		case strings.HasPrefix(line, "--- "):
			path := parsePlusMinusPath(strings.TrimPrefix(line, "--- "))
			if path == "/dev/null" {
				isNew = true
			} else if path != "" {
				oldPath = path
			}
		case strings.HasPrefix(line, "+++ "):
			path := parsePlusMinusPath(strings.TrimPrefix(line, "+++ "))
			if path == "/dev/null" {
				isDeleted = true
			} else if path != "" {
				newPath = path
			}
		case strings.HasPrefix(line, "Binary files ") && strings.HasSuffix(line, " differ"):
			isBinary = true
		case line == "GIT binary patch":
			isBinary = true
		}
	}

	if renameFrom != "" {
		oldPath = renameFrom
	}
	if renameTo != "" {
		newPath = renameTo
	}

	file := &diffpb.DiffFile{
		Additions: additions,
		Deletions: deletions,
		Binary:    isBinary,
	}
	switch {
	case isNew:
		file.ChangeType = diffpb.DiffFileChangeType_DIFF_FILE_CHANGE_TYPE_ADDED
		file.Path = newPath
	case isDeleted:
		file.ChangeType = diffpb.DiffFileChangeType_DIFF_FILE_CHANGE_TYPE_DELETED
		file.Path = oldPath
	case isRenamed || (oldPath != "" && newPath != "" && oldPath != newPath):
		file.ChangeType = diffpb.DiffFileChangeType_DIFF_FILE_CHANGE_TYPE_RENAMED
		file.Path = newPath
		file.OldPath = oldPath
	default:
		file.ChangeType = diffpb.DiffFileChangeType_DIFF_FILE_CHANGE_TYPE_MODIFIED
		file.Path = newPath
		if file.Path == "" {
			file.Path = oldPath
		}
	}

	if file.Path == "" {
		return nil, fmt.Errorf("could not determine file path from header %q", lines[0])
	}
	return file, nil
}

func parseDiffGitHeader(line string) (string, string, error) {
	rest := strings.TrimPrefix(line, "diff --git ")
	first, after, err := readGitToken(rest)
	if err != nil {
		return "", "", fmt.Errorf("parsing diff header %q: %w", line, err)
	}
	after = strings.TrimLeft(after, " ")
	var second string
	if len(after) > 0 && after[0] == '"' {
		second, _, err = readGitToken(after)
		if err != nil {
			return "", "", fmt.Errorf("parsing diff header %q: %w", line, err)
		}
	} else {
		second = after
	}
	oldPath := stripGitPrefix(first, "a/")
	newPath := stripGitPrefix(second, "b/")
	if oldPath == "" || newPath == "" {
		return "", "", fmt.Errorf("invalid diff header %q", line)
	}
	return oldPath, newPath, nil
}

func readGitToken(input string) (string, string, error) {
	if len(input) == 0 {
		return "", "", fmt.Errorf("unexpected end of header")
	}
	if input[0] == '"' {
		escaped := false
		for i := 1; i < len(input); i++ {
			if escaped {
				escaped = false
				continue
			}
			if input[i] == '\\' {
				escaped = true
				continue
			}
			if input[i] == '"' {
				unquoted, err := strconv.Unquote(input[:i+1])
				if err != nil {
					return "", "", err
				}
				return unquoted, input[i+1:], nil
			}
		}
		return "", "", fmt.Errorf("unterminated quoted path")
	}
	// Unquoted git header token: split on " b/" when present so paths with spaces still parse.
	if idx := strings.Index(input, " b/"); idx != -1 {
		return input[:idx], input[idx+1:], nil
	}
	if idx := strings.IndexByte(input, ' '); idx != -1 {
		return input[:idx], input[idx+1:], nil
	}
	return input, "", nil
}

func parsePlusMinusPath(raw string) string {
	// Strip optional trailing tab/timestamp emitted by some diff tools.
	if idx := strings.IndexByte(raw, '\t'); idx != -1 {
		raw = raw[:idx]
	}
	raw = unquoteGitPath(raw)
	if raw == "/dev/null" {
		return raw
	}
	if strings.HasPrefix(raw, "a/") {
		return strings.TrimPrefix(raw, "a/")
	}
	if strings.HasPrefix(raw, "b/") {
		return strings.TrimPrefix(raw, "b/")
	}
	return raw
}

func unquoteGitPath(raw string) string {
	if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
		if unquoted, err := strconv.Unquote(raw); err == nil {
			return unquoted
		}
	}
	return raw
}

func stripGitPrefix(path, prefix string) string {
	return strings.TrimPrefix(path, prefix)
}
