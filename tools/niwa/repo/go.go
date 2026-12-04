package repo

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// defaultGoToolTarget is the fallback Please Go toolchain target when plugin.go.gotool is unset.
const defaultGoToolTarget = "///core//tools/go:toolchain|go"

// ResolveGo returns the path to a go binary matching the GOVERSION stored in versionFile.
// It reuses `go` on PATH when its version matches (with GOTOOLCHAIN=local so Go never auto-downloads),
// and otherwise builds and downloads the repository's configured Please Go toolchain.
func ResolveGo(ctx context.Context, root, versionFile string) (string, error) {
	content, err := os.ReadFile(versionFile)
	if err != nil {
		return "", fmt.Errorf("reading go version file %s: %w", versionFile, err)
	}
	expectedVersion := strings.TrimSpace(string(content))
	if expectedVersion == "" {
		return "", fmt.Errorf("go version file %s is empty", versionFile)
	}
	if hostGo, ok := matchingHostGo(ctx, expectedVersion); ok {
		return hostGo, nil
	}
	return buildPlzGo(ctx, root)
}

// matchingHostGo returns the absolute path of `go` on PATH if its GOVERSION equals expectedVersion.
func matchingHostGo(ctx context.Context, expectedVersion string) (string, bool) {
	hostGo, err := exec.LookPath("go")
	if err != nil {
		return "", false
	}
	if absPath, err := filepath.Abs(hostGo); err == nil {
		hostGo = absPath
	}
	command := exec.CommandContext(ctx, hostGo, "env", "GOVERSION")
	command.Env = append(os.Environ(), "GOTOOLCHAIN=local")
	output, err := command.Output()
	if err != nil {
		return "", false
	}
	if strings.TrimSpace(string(output)) != expectedVersion {
		return "", false
	}
	return hostGo, true
}

// buildPlzGo builds and downloads the repository's configured Go toolchain target via plz, returning
// the absolute path to its go binary.
func buildPlzGo(ctx context.Context, root string) (string, error) {
	target, entryPoint := configuredGoTool(ctx, root)
	output, err := runCommand(ctx, root, "plz", "build", "--download", target)
	if err != nil {
		return "", fmt.Errorf("building go toolchain %s: %w", target, err)
	}
	var buildOutput string
	for _, line := range strings.Split(strings.TrimSpace(string(output)), "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			buildOutput = line
		}
	}
	if buildOutput == "" {
		return "", fmt.Errorf("plz build %s produced no output", target)
	}
	if !filepath.IsAbs(buildOutput) {
		buildOutput = filepath.Join(root, buildOutput)
	}
	info, err := os.Stat(buildOutput)
	if err != nil {
		return "", fmt.Errorf("stat go toolchain output %s: %w", buildOutput, err)
	}
	if !info.IsDir() {
		return buildOutput, nil
	}
	return filepath.Join(buildOutput, "bin", entryPoint), nil
}

// configuredGoTool reads plugin.go.gotool from plz config, splitting target and entry point.
func configuredGoTool(ctx context.Context, root string) (string, string) {
	raw := defaultGoToolTarget
	if output, err := runCommand(ctx, root, "plz", "query", "config", "plugin.go.gotool"); err == nil {
		for _, line := range strings.Split(strings.TrimSpace(string(output)), "\n") {
			if trimmed := strings.TrimSpace(line); trimmed != "" {
				raw = trimmed
			}
		}
	}
	target, entryPoint, hasEntryPoint := strings.Cut(raw, "|")
	if !hasEntryPoint || entryPoint == "" {
		entryPoint = "go"
	}
	return target, entryPoint
}

func runCommand(ctx context.Context, dir, name string, args ...string) ([]byte, error) {
	var stdout, stderr bytes.Buffer
	command := exec.CommandContext(ctx, name, args...)
	command.Dir = dir
	command.Stdout = &stdout
	command.Stderr = &stderr
	if err := command.Run(); err != nil {
		output := strings.TrimSpace(stderr.String() + "\n" + stdout.String())
		return nil, fmt.Errorf("%s %s: %w\n%s", filepath.Base(name), args[0], err, output)
	}
	return stdout.Bytes(), nil
}
