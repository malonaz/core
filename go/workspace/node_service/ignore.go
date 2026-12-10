package node_service

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"strings"

	"github.com/go-git/go-git/v5/plumbing/format/gitignore"
	"github.com/go-git/go-git/v5/plumbing/format/index"
)

// maxGitFileBytes caps the git files read: a repository with a larger one ignores nothing.
const maxGitFileBytes = 64 << 20

// ignorer tells which paths of a copy its git repositories ignore, as `git status` would: each
// repository's .git/info/exclude and .gitignore files (no global excludes), never a path it tracks.
// The copy is untrusted, so git's files are parsed here rather than handed to git.
type ignorer struct {
	root *os.Root
	// repositories enclose the walk's current path, outermost first.
	repositories []*repository
}

// repository is a git work tree in a copy.
type repository struct {
	// dir is relative to the copy: "." for the copy itself.
	dir      string
	patterns []gitignore.Pattern
	// tracked holds the index's paths and their parent directories, relative to dir.
	tracked map[string]bool
	// unknown repositories ignore nothing: their .git file is malformed or their index is unreadable.
	unknown bool
}

// enterDirectory reports whether to skip the directory at name, else loads the repository rooted
// there and its .gitignore. Directories arrive parents first, as fs.WalkDir visits them.
func (i *ignorer) enterDirectory(name string) (bool, error) {
	if i.ignored(name, true) {
		return true, nil
	}
	if _, err := i.root.Lstat(path.Join(name, ".git")); err == nil {
		i.repositories = append(i.repositories, i.openRepository(name))
	} else if !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	repository := i.enclosing(name)
	if repository == nil || repository.unknown {
		return false, nil
	}
	content, err := i.readGitFile(path.Join(name, ".gitignore"))
	if err != nil {
		repository.unknown = true
		return false, nil
	}
	repository.patterns = append(repository.patterns, parsePatterns(content, components(repository.relative(name)))...)
	return false, nil
}

// ignored reports whether the innermost repository enclosing name ignores it.
func (i *ignorer) ignored(name string, isDir bool) bool {
	if path.Base(name) == ".git" {
		return false
	}
	repository := i.enclosing(name)
	if repository == nil || repository.unknown {
		return false
	}
	relative := repository.relative(name)
	if repository.tracked[relative] {
		return false
	}
	return gitignore.NewMatcher(repository.patterns).Match(components(relative), isDir)
}

// enclosing returns the innermost repository enclosing name, dropping those the walk has left.
func (i *ignorer) enclosing(name string) *repository {
	for n := len(i.repositories); n > 0; n-- {
		repository := i.repositories[n-1]
		if repository.dir == "." || name == repository.dir || strings.HasPrefix(name, repository.dir+"/") {
			return repository
		}
		i.repositories = i.repositories[:n-1]
	}
	return nil
}

// openRepository reads the index and info/exclude of the repository at dir, resolving linked
// worktree gitdir files (and commondir) within the copy root when reachable.
func (i *ignorer) openRepository(dir string) *repository {
	repository := &repository{dir: dir, tracked: map[string]bool{}, unknown: true}
	gitDir, reachable, ok := i.resolveGitDir(dir)
	if !ok {
		return repository
	}
	if !reachable {
		// Gitdir lives outside this copy: still apply .gitignore rules without index or info/exclude.
		repository.unknown = false
		return repository
	}
	indexBytes, err := i.readGitFile(path.Join(gitDir, "index"))
	if err != nil {
		return repository
	}
	if indexBytes != nil {
		idx := &index.Index{}
		if err := index.NewDecoder(bytes.NewReader(indexBytes)).Decode(idx); err != nil {
			return repository
		}
		for _, entry := range idx.Entries {
			// Sparse indexes hold directories, with a trailing slash.
			for name := strings.TrimSuffix(entry.Name, "/"); name != "."; name = path.Dir(name) {
				repository.tracked[name] = true
			}
		}
	}
	commonDir, ok := i.resolveCommonDir(gitDir)
	if !ok {
		return repository
	}
	if commonDir != "" {
		excludeBytes, err := i.readGitFile(path.Join(commonDir, "info", "exclude"))
		if err != nil {
			return repository
		}
		repository.patterns = parsePatterns(excludeBytes, nil)
	}
	repository.unknown = false
	return repository
}

// resolveGitDir locates dir's git directory within the copy root. ok is false if .git is neither
// a directory nor a valid gitdir pointer file. reachable is false when a valid gitdir pointer
// targets a directory outside or absent from the copy root.
func (i *ignorer) resolveGitDir(dir string) (string, bool, bool) {
	gitPath := path.Join(dir, ".git")
	info, err := i.root.Lstat(gitPath)
	if err != nil {
		return "", false, false
	}
	if info.IsDir() {
		return gitPath, true, true
	}
	if !info.Mode().IsRegular() {
		return "", false, false
	}
	content, err := i.readGitFile(gitPath)
	if err != nil {
		return "", false, false
	}
	target, ok := parseGitDirFile(content)
	if !ok {
		return "", false, false
	}
	resolved, reachable := i.resolveDirInRoot(dir, target)
	return resolved, reachable, true
}

// resolveCommonDir resolves gitDir's commondir file if present, else returns gitDir.
// Returns ("", true) when commondir exists but points outside the copy root, and ("", false) on error.
func (i *ignorer) resolveCommonDir(gitDir string) (string, bool) {
	content, err := i.readGitFile(path.Join(gitDir, "commondir"))
	if err != nil {
		return "", false
	}
	if content == nil {
		return gitDir, true
	}
	target := strings.TrimSpace(strings.TrimRight(string(content), "\r\n"))
	if target == "" || strings.ContainsAny(target, "\r\n\x00") {
		return "", false
	}
	resolved, reachable := i.resolveDirInRoot(gitDir, target)
	if !reachable {
		return "", true
	}
	return resolved, true
}

// resolveDirInRoot resolves target (relative to baseDir, or absolute with an unknown mount prefix)
// to a directory inside i.root.
func (i *ignorer) resolveDirInRoot(baseDir, target string) (string, bool) {
	if !strings.HasPrefix(target, "/") {
		resolved := path.Join(baseDir, target)
		if resolved == ".." || strings.HasPrefix(resolved, "../") {
			return "", false
		}
		info, err := i.root.Lstat(resolved)
		if err != nil || !info.IsDir() {
			return "", false
		}
		return resolved, true
	}
	// Worktrees created inside a pod record absolute paths under the pod's mount point; strip
	// leading path segments to locate the target inside the copy root.
	cleaned := strings.TrimPrefix(path.Clean(target), "/")
	for candidate := cleaned; candidate != ""; {
		if i.isGitDir(candidate) {
			return candidate, true
		}
		_, rest, ok := strings.Cut(candidate, "/")
		if !ok {
			break
		}
		candidate = rest
	}
	return "", false
}

func (i *ignorer) isGitDir(dir string) bool {
	info, err := i.root.Lstat(dir)
	if err != nil || !info.IsDir() {
		return false
	}
	for _, marker := range []string{"HEAD", "index", "commondir", "info/exclude"} {
		if _, err := i.root.Lstat(path.Join(dir, marker)); err == nil {
			return true
		}
	}
	return false
}

// parseGitDirFile parses a gitfile ("gitdir: <path>") and returns the target path.
func parseGitDirFile(content []byte) (string, bool) {
	line := strings.TrimRight(string(content), "\r\n")
	target, ok := strings.CutPrefix(line, "gitdir:")
	if !ok {
		return "", false
	}
	target = strings.TrimSpace(target)
	if target == "" || strings.ContainsAny(target, "\r\n\x00") {
		return "", false
	}
	return target, true
}

// readGitFile returns a file's content, nil if it does not exist.
func (i *ignorer) readGitFile(name string) ([]byte, error) {
	file, err := i.root.Open(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	content, err := io.ReadAll(io.LimitReader(file, maxGitFileBytes+1))
	if err != nil {
		return nil, err
	}
	if len(content) > maxGitFileBytes {
		return nil, fmt.Errorf("%s is over %d bytes", name, maxGitFileBytes)
	}
	return content, nil
}

// relative returns name relative to the repository, "" for its own directory.
func (r *repository) relative(name string) string {
	if r.dir == "." {
		if name == "." {
			return ""
		}
		return name
	}
	return strings.TrimPrefix(strings.TrimPrefix(name, r.dir), "/")
}

// parsePatterns parses a gitignore file's lines, skipping blanks and comments, as go-git does.
func parsePatterns(content []byte, domain []string) []gitignore.Pattern {
	var patterns []gitignore.Pattern
	scanner := bufio.NewScanner(bytes.NewReader(content))
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "#") && strings.TrimSpace(line) != "" {
			patterns = append(patterns, gitignore.ParsePattern(line, domain))
		}
	}
	return patterns
}

// components splits a relative path, nil for "".
func components(relative string) []string {
	if relative == "" {
		return nil
	}
	return strings.Split(relative, "/")
}
