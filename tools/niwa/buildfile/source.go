package buildfile

import (
	"bytes"
	"fmt"
	"go/build"
	"go/parser"
	"go/scanner"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// source is what niwa reads of a Go file: its package clause and its imports.
type source struct {
	packageName string
	imports     []string
}

// headSize is how much of a Go file niwa reads first: its imports sit at the top.
const headSize = 16 << 10

// parseSource reads the Go file at path, returning nil when its build constraints exclude it here.
func parseSource(path string) (*source, error) {
	head, complete, err := readHead(path)
	if err != nil {
		return nil, err
	}
	source, ended, err := parseHead(path, head)
	if complete || err == nil && ended {
		return source, err
	}
	// The imports may run past the head.
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	source, _, err = parseHead(path, content)
	return source, err
}

// readHead reads the first headSize bytes of a file, reporting whether that is all of it.
func readHead(path string) ([]byte, bool, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, false, err
	}
	defer file.Close()
	head := make([]byte, headSize)
	n, err := io.ReadFull(file, head)
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return head[:n], true, nil
	}
	return head, false, err
}

// parseHead parses the head of a Go file, reporting whether it ended its imports.
func parseHead(path string, head []byte) (*source, bool, error) {
	context := build.Default
	context.OpenFile = func(string) (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(head)), nil }
	if match, err := context.MatchFile(filepath.Dir(path), filepath.Base(path)); err != nil || !match {
		return nil, false, err
	}
	fileSet := token.NewFileSet()
	file, err := parser.ParseFile(fileSet, path, head, parser.ImportsOnly)
	if err != nil {
		return nil, false, err
	}
	source := &source{packageName: file.Name.Name}
	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return nil, false, fmt.Errorf("%s: import %s: %w", path, spec.Path.Value, err)
		}
		source.imports = append(source.imports, importPath)
	}
	importsEnd := file.Name.End()
	if len(file.Imports) > 0 {
		importsEnd = file.Imports[len(file.Imports)-1].End()
	}
	return source, endsImports(head[fileSet.Position(importsEnd).Offset:]), nil
}

// endsImports reports whether the rest of a head after its last import holds a declaration, proving
// no import follows.
func endsImports(rest []byte) bool {
	var tokens scanner.Scanner
	tokens.Init(token.NewFileSet().AddFile("", -1, len(rest)), rest, nil, 0)
	for {
		switch _, kind, _ := tokens.Scan(); kind {
		case token.RPAREN, token.SEMICOLON:
		case token.EOF, token.IMPORT, token.ILLEGAL:
			return false
		default:
			return true
		}
	}
}

func isTestFile(name string) bool {
	return strings.HasSuffix(name, "_test.go")
}

// isExternalTest reports whether a test file belongs to the package's external test package.
func (s *source) isExternalTest() bool {
	return strings.HasSuffix(s.packageName, "_test")
}
