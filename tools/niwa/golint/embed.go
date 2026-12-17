package golint

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
)

var embedDirectiveMarker = []byte("//go:embed")

// buildEmbedOverlay scans Go source files for //go:embed directives whose targets do not exist on disk
// (such as Please-generated resources like descriptor_set.bin or font files) and returns an in-memory
// packages.Config.Overlay with empty placeholders so go list and type-checking succeed without mutating
// the working tree.
func buildEmbedOverlay(root string, relFiles []string) map[string][]byte {
	type fileMatch struct {
		absPath string
		content []byte
	}

	workers := min(max(runtime.GOMAXPROCS(0), 1), 8)
	jobs := make(chan string, len(relFiles))
	for _, relFile := range relFiles {
		jobs <- relFile
	}
	close(jobs)

	var (
		mutex   sync.Mutex
		matches []fileMatch
		wg      sync.WaitGroup
	)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for relFile := range jobs {
				absPath := filepath.Join(root, relFile)
				content, err := os.ReadFile(absPath)
				if err != nil || !bytes.Contains(content, embedDirectiveMarker) {
					continue
				}
				mutex.Lock()
				matches = append(matches, fileMatch{absPath: absPath, content: content})
				mutex.Unlock()
			}
		}()
	}
	wg.Wait()

	overlay := map[string][]byte{}
	fset := token.NewFileSet()
	for _, match := range matches {
		parsed, err := parser.ParseFile(fset, match.absPath, match.content, parser.ParseComments)
		if err != nil {
			continue
		}
		dir := filepath.Dir(match.absPath)
		for _, decl := range parsed.Decls {
			genDecl, ok := decl.(*ast.GenDecl)
			if !ok || genDecl.Tok != token.VAR {
				continue
			}
			for _, spec := range genDecl.Specs {
				valueSpec, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				patterns := embedPatternsFromGroups(genDecl.Doc, valueSpec.Doc)
				if len(patterns) == 0 {
					continue
				}
				singleFile := isSingleFileEmbedType(valueSpec.Type)
				for _, pattern := range patterns {
					includeHidden := strings.HasPrefix(pattern, "all:")
					cleanPattern := strings.TrimPrefix(pattern, "all:")
					globMatches, _ := filepath.Glob(filepath.Join(dir, cleanPattern))
					if matchesHaveEmbeddableFiles(globMatches, includeHidden) {
						continue
					}
					stubPath := stubPathForEmbed(dir, cleanPattern, singleFile)
					overlay[stubPath] = []byte{}
				}
			}
		}
	}
	return overlay
}

func embedPatternsFromGroups(groups ...*ast.CommentGroup) []string {
	var patterns []string
	for _, group := range groups {
		if group == nil {
			continue
		}
		for _, comment := range group.List {
			rest, ok := strings.CutPrefix(comment.Text, "//go:embed")
			if !ok || len(rest) == 0 || (rest[0] != ' ' && rest[0] != '\t') {
				continue
			}
			patterns = append(patterns, parseEmbedArgs(rest)...)
		}
	}
	return patterns
}

func parseEmbedArgs(s string) []string {
	var args []string
	s = strings.TrimSpace(s)
	for len(s) > 0 {
		if s[0] == '"' || s[0] == '`' {
			quote := s[0]
			end := 1
			for end < len(s) {
				if quote == '"' && s[end] == '\\' && end+1 < len(s) {
					end += 2
					continue
				}
				if s[end] == quote {
					end++
					break
				}
				end++
			}
			raw := s[:end]
			if unquoted, err := strconv.Unquote(raw); err == nil {
				args = append(args, unquoted)
			}
			s = strings.TrimSpace(s[end:])
			continue
		}
		end := strings.IndexAny(s, " \t")
		if end == -1 {
			args = append(args, s)
			break
		}
		args = append(args, s[:end])
		s = strings.TrimSpace(s[end:])
	}
	return args
}

func isSingleFileEmbedType(expr ast.Expr) bool {
	switch typed := expr.(type) {
	case *ast.Ident:
		return typed.Name == "string"
	case *ast.ArrayType:
		ident, ok := typed.Elt.(*ast.Ident)
		return typed.Len == nil && ok && ident.Name == "byte"
	default:
		return false
	}
}

func matchesHaveEmbeddableFiles(matches []string, includeHidden bool) bool {
	for _, match := range matches {
		info, err := os.Stat(match)
		if err != nil {
			continue
		}
		if !info.IsDir() {
			return true
		}
		if dirHasEmbeddableFile(match, includeHidden) {
			return true
		}
	}
	return false
}

func dirHasEmbeddableFile(root string, includeHidden bool) bool {
	found := false
	_ = filepath.WalkDir(root, func(p string, entry os.DirEntry, err error) error {
		if err != nil || found {
			return nil
		}
		if p == root {
			return nil
		}
		name := entry.Name()
		if !includeHidden && (strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")) {
			if entry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if !entry.IsDir() {
			found = true
			return filepath.SkipAll
		}
		return nil
	})
	return found
}

func stubPathForEmbed(dir, pattern string, singleFile bool) string {
	if singleFile {
		return filepath.Join(dir, pattern)
	}
	if strings.ContainsAny(pattern, "*?[") {
		return filepath.Join(dir, expandGlobStub(pattern))
	}
	base := filepath.Base(pattern)
	// Directory embeds (no file extension, or dot-prefixed dirs like .sgpt/lores) need a file inside
	// so go:embed sees a non-empty directory.
	if filepath.Ext(base) == "" || strings.HasPrefix(base, ".") {
		return filepath.Join(dir, pattern, "stub")
	}
	return filepath.Join(dir, pattern)
}

func expandGlobStub(pattern string) string {
	var builder strings.Builder
	for i := 0; i < len(pattern); i++ {
		switch pattern[i] {
		case '*':
			builder.WriteString("stub")
		case '?':
			builder.WriteByte('x')
		case '[':
			end := strings.IndexByte(pattern[i+1:], ']')
			if end == -1 {
				builder.WriteByte('[')
				continue
			}
			// Pick the first literal character from the character class (skipping leading '^'/'!').
			classBody := pattern[i+1 : i+1+end]
			ch := byte('a')
			if len(classBody) > 0 && classBody[0] != '^' && classBody[0] != '!' {
				ch = classBody[0]
			}
			builder.WriteByte(ch)
			i += end + 1
		default:
			builder.WriteByte(pattern[i])
		}
	}
	return builder.String()
}
