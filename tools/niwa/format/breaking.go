package format

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// BreakingProto checks protobuf wire/JSON compatibility against the merge-base with baseRef.
// Because third-party protos live untracked under plz-out/gen/third_party/proto, it builds a
// descriptor image of the merge-base tree with those protos symlinked in, then runs `buf breaking`.
func BreakingProto(r *repo.Repo, baseRef string) pipeline.Step {
	return pipeline.Task("buf breaking", func(ctx context.Context) (string, error) {
		return runBreakingProto(ctx, r, baseRef)
	})
}

// AdvisoryBreakingProto runs BreakingProto as a non-blocking warning during `plz lint`
// (both locally and in CI). When running under GitHub Actions, each finding is also emitted
// as a `::warning::` annotation so wire breaks surface on the PR diff.
func AdvisoryBreakingProto(r *repo.Repo, baseRef string) pipeline.Step {
	return pipeline.WarnTask("buf breaking", func(ctx context.Context) (string, error) {
		if _, err := resolveMergeBase(ctx, r, baseRef); err != nil {
			return "no base", nil
		}
		summary, err := runBreakingProto(ctx, r, baseRef)
		if err != nil && os.Getenv("GITHUB_ACTIONS") == "true" {
			emitGitHubBreakingWarnings(err.Error())
		}
		return summary, err
	})
}

func emitGitHubBreakingWarnings(output string) {
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		parts := strings.SplitN(line, ":", 4)
		if len(parts) == 4 && strings.HasSuffix(parts[0], ".proto") {
			fmt.Printf("::warning file=%s,line=%s,col=%s,title=Protobuf breaking change::%s\n", parts[0], parts[1], parts[2], strings.TrimSpace(parts[3]))
		}
	}
}

func runBreakingProto(ctx context.Context, r *repo.Repo, baseRef string) (string, error) {
	mergeBase, err := resolveMergeBase(ctx, r, baseRef)
	if err != nil {
		return "", err
	}
	if mergeBase == "" {
		return "no base", nil
	}
	modified, deletedOrRenamed, err := changedBaseProtos(ctx, r, mergeBase)
	if err != nil {
		return "", err
	}
	if len(modified) == 0 && len(deletedOrRenamed) == 0 {
		return "no proto changes", nil
	}
	hasBaseProtos, err := refHasProtos(ctx, r, mergeBase)
	if err != nil {
		return "", err
	}
	if !hasBaseProtos {
		return "no base protos", nil
	}
	if err := ensureThirdPartyProtos(ctx, r); err != nil {
		return "", err
	}

	baseDir, err := os.MkdirTemp("", "niwa-buf-breaking-*")
	if err != nil {
		return "", fmt.Errorf("creating temp dir for base protos: %w", err)
	}
	defer os.RemoveAll(baseDir)

	if err := extractBaseProtos(ctx, r, mergeBase, baseDir); err != nil {
		return "", err
	}
	baseBufConfig, err := prepareBaseBufConfig(ctx, r, mergeBase, baseDir)
	if err != nil {
		return "", err
	}
	if err := linkThirdPartyProtos(r, baseDir); err != nil {
		return "", err
	}

	// Scope buf build/breaking to modified files when no proto was deleted or renamed:
	// ~0.6s instead of walking and compiling the entire repository.
	var pathFlags []string
	if len(deletedOrRenamed) == 0 {
		pathFlags = make([]string, 0, len(modified)*2)
		for _, file := range modified {
			pathFlags = append(pathFlags, "--path", file)
		}
	}

	baseImage := filepath.Join(baseDir, "base.binpb")
	buildArgs := append([]string{"build", "--config", baseBufConfig, "--exclude-path", "plz-out"}, pathFlags...)
	buildArgs = append(buildArgs, "-o", baseImage)
	if _, err := r.BufInDir(ctx, baseDir, buildArgs...); err != nil {
		return "", fmt.Errorf("building merge-base descriptor image: %w", err)
	}

	headBufConfig := r.Path("buf.yaml")
	if _, err := os.Stat(headBufConfig); err != nil {
		headBufConfig = defaultBufConfig
	}
	breakingArgs := append([]string{"breaking", "--config", headBufConfig, "--exclude-path", "plz-out"}, pathFlags...)
	breakingArgs = append(breakingArgs, "--against", baseImage, "--error-format", "text")
	if _, err := r.Buf(ctx, breakingArgs...); err != nil {
		return "", err
	}
	return fmt.Sprintf("against %s", mergeBase[:min(8, len(mergeBase))]), nil
}

func resolveMergeBase(ctx context.Context, r *repo.Repo, baseRef string) (string, error) {
	if baseRef == "" {
		return "", nil
	}
	output, err := r.Git(ctx, "merge-base", "HEAD", baseRef)
	if err != nil {
		return "", fmt.Errorf("resolving merge-base with %s: %w", baseRef, err)
	}
	return strings.TrimSpace(string(output)), nil
}

func changedBaseProtos(ctx context.Context, r *repo.Repo, mergeBase string) (modified []string, deletedOrRenamed []string, err error) {
	excludes := rootBufExcludes(r)
	filter := func(raw []byte) []string {
		files := strings.FieldsFunc(string(raw), func(c rune) bool { return c == 0 })
		if len(excludes) == 0 {
			return files
		}
		return slices.DeleteFunc(files, func(file string) bool { return isExcluded(file, excludes) })
	}
	modRaw, err := r.Git(ctx, "diff", "--diff-filter=MT", "--name-only", "-z", mergeBase, "--", "*.proto")
	if err != nil {
		return nil, nil, err
	}
	delRaw, err := r.Git(ctx, "diff", "--diff-filter=DR", "--name-only", "-z", mergeBase, "--", "*.proto")
	if err != nil {
		return nil, nil, err
	}
	return filter(modRaw), filter(delRaw), nil
}

func refHasProtos(ctx context.Context, r *repo.Repo, ref string) (bool, error) {
	output, err := r.Git(ctx, "ls-tree", "-r", "--name-only", ref)
	if err != nil {
		return false, err
	}
	for _, line := range lines(output) {
		if strings.HasSuffix(line, ".proto") {
			return true, nil
		}
	}
	return false, nil
}

func ensureThirdPartyProtos(ctx context.Context, r *repo.Repo) error {
	sourceDir := r.Path("third_party", "proto")
	if _, err := os.Stat(sourceDir); err != nil {
		return nil
	}
	outputDir := r.Path("plz-out", "gen", "third_party", "proto")
	if _, err := os.Stat(outputDir); err == nil {
		return nil
	}
	if _, err := r.Plz(ctx, "build", "-p", "-v", "notice", "--download", "//third_party/proto/..."); err != nil {
		return fmt.Errorf("building //third_party/proto/...: %w", err)
	}
	return nil
}

func extractBaseProtos(ctx context.Context, r *repo.Repo, mergeBase, destDir string) error {
	archive, err := r.Git(ctx, "archive", "--format=tar", mergeBase, "--", "*.proto")
	if err != nil {
		return fmt.Errorf("archiving base protos at %s: %w", mergeBase, err)
	}
	return extractTar(archive, destDir)
}

func extractTar(archive []byte, destDir string) error {
	reader := tar.NewReader(bytes.NewReader(archive))
	cleanDest := filepath.Clean(destDir)
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("reading base proto archive: %w", err)
		}
		target := filepath.Join(cleanDest, filepath.Clean(header.Name))
		if target != cleanDest && !strings.HasPrefix(target, cleanDest+string(filepath.Separator)) {
			return fmt.Errorf("archive path escapes temp dir: %s", header.Name)
		}
		switch header.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			file, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
			if err != nil {
				return err
			}
			if _, err := io.Copy(file, reader); err != nil {
				_ = file.Close()
				return err
			}
			if err := file.Close(); err != nil {
				return err
			}
		}
	}
}

func prepareBaseBufConfig(ctx context.Context, r *repo.Repo, mergeBase, baseDir string) (string, error) {
	content, err := r.Git(ctx, "show", mergeBase+":buf.yaml")
	if err != nil {
		return defaultBufConfig, nil
	}
	configPath := filepath.Join(baseDir, "buf.yaml")
	if err := os.WriteFile(configPath, content, 0o644); err != nil {
		return "", fmt.Errorf("writing base buf.yaml: %w", err)
	}
	return configPath, nil
}

func linkThirdPartyProtos(r *repo.Repo, baseDir string) error {
	thirdPartyDir := r.Path("plz-out", "gen", "third_party", "proto")
	if _, err := os.Stat(thirdPartyDir); err != nil {
		return nil
	}
	linkParent := filepath.Join(baseDir, "plz-out", "gen", "third_party")
	if err := os.MkdirAll(linkParent, 0o755); err != nil {
		return err
	}
	return os.Symlink(thirdPartyDir, filepath.Join(linkParent, "proto"))
}
