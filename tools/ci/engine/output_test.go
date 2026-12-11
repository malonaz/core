package engine

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPrinterColoredAndNonColoredFormatting(t *testing.T) {
	var coloredBuffer bytes.Buffer
	colored := &printer{writer: &coloredBuffer, color: true, githubActions: false}
	colored.info("ci", "3 changed target(s)")
	colored.warn("retrying once")
	colored.skipped("lint", "jackscott", "abcdef1234567890")
	colored.stepResult(true, "ci", 1500*time.Millisecond, "2 test targets and 4 tests run in 1.2s; 4 passed.", "ci output (1.5s)", "verbose log\n")
	colored.summary(true, 2*time.Second)

	coloredOutput := coloredBuffer.String()
	require.Contains(t, coloredOutput, "\x1b[36m▸\x1b[0m")
	require.Contains(t, coloredOutput, "\x1b[33m⚠\x1b[0m retrying once")
	require.Contains(t, coloredOutput, "\x1b[2m○\x1b[0m \x1b[2mlint\x1b[0m  \x1b[2mskipped (attested by jackscott on abcdef123456)\x1b[0m")
	require.Contains(t, coloredOutput, "\x1b[32m✓\x1b[0m \x1b[1mci\x1b[0m  \x1b[2m1.5s\x1b[0m")
	require.Contains(t, coloredOutput, "\x1b[32m✓\x1b[0m \x1b[1mall suites passed\x1b[0m  \x1b[2m2.0s\x1b[0m")
	// Local success suppresses verbose captured output.
	require.NotContains(t, coloredOutput, "verbose log")

	var plainBuffer bytes.Buffer
	plain := &printer{writer: &plainBuffer, color: false, githubActions: false}
	plain.info("ci", "3 changed target(s)")
	plain.warn("retrying once")
	plain.skipped("lint", "jackscott", "abcdef1234567890")
	plain.stepResult(true, "ci", 1500*time.Millisecond, "2 test targets and 4 tests run in 1.2s; 4 passed.", "ci output (1.5s)", "verbose log\n")
	plain.summary(true, 2*time.Second)

	plainOutput := plainBuffer.String()
	require.NotContains(t, plainOutput, "\x1b[")
	require.Contains(t, plainOutput, "▸ ci  3 changed target(s)\n")
	require.Contains(t, plainOutput, "⚠ retrying once\n")
	require.Contains(t, plainOutput, "○ lint  skipped (attested by jackscott on abcdef123456)\n")
	require.Contains(t, plainOutput, "✓ ci  1.5s  2 test targets and 4 tests run in 1.2s; 4 passed.\n")
	require.Contains(t, plainOutput, "✓ all suites passed  2.0s\n")
	require.NotContains(t, plainOutput, "verbose log")
}

func TestPrinterNoColorEnvDisablesColorInGitHubActions(t *testing.T) {
	t.Setenv("GITHUB_ACTIONS", "true")
	t.Setenv("NO_COLOR", "1")

	var buffer bytes.Buffer
	outputPrinter := newPrinter(&buffer)
	require.True(t, outputPrinter.githubActions)
	require.False(t, outputPrinter.color)
}

func TestPrinterGitHubActionsGroupsAndNonNestingGuard(t *testing.T) {
	var buffer bytes.Buffer
	outputPrinter := &printer{writer: &buffer, color: false, githubActions: true}

	outputPrinter.stepResult(true, "lint", 3*time.Second, "", "lint output (3.0s)", "✓ buf format\n")
	require.Equal(t,
		"✓ lint  3.0s\n::group::lint output (3.0s)\n✓ buf format\n::endgroup::\n",
		buffer.String(),
	)

	// Guard against nested ::group:: markers (e.g. from scripts/terraform_plan.sh).
	buffer.Reset()
	nestedOutput := "::group::terraform plan: prod\nPlan: 1 to add\n::endgroup::\n"
	outputPrinter.stepResult(true, "terraform plan", 4*time.Second, "", "terraform plan output (4.0s)", nestedOutput)
	require.Equal(t,
		"✓ terraform plan  4.0s\n::group::terraform plan: prod\nPlan: 1 to add\n::endgroup::\n",
		buffer.String(),
	)
	require.NotContains(t, buffer.String(), "::group::terraform plan output")

	// Empty captured output does not emit an empty group.
	buffer.Reset()
	outputPrinter.stepResult(true, "lint", 500*time.Millisecond, "", "lint output (0.5s)", "   \n")
	require.Equal(t, "✓ lint  0.5s\n", buffer.String())
}

func TestPrinterLocalFailurePrintsCapturedOutputDirectly(t *testing.T) {
	var buffer bytes.Buffer
	outputPrinter := &printer{writer: &buffer, color: false, githubActions: false}

	outputPrinter.stepResult(false, "ci", 2500*time.Millisecond, "plz test failed", "ci output (2.5s)", "FAIL //pkg/a:test\nexpected 1, got 2\n")
	require.Equal(t,
		"✗ ci  2.5s  plz test failed\nFAIL //pkg/a:test\nexpected 1, got 2\n",
		buffer.String(),
	)
	require.NotContains(t, buffer.String(), "::group::")
}

func TestExtractPlzSummary(t *testing.T) {
	plzOutput := "NOTICE: Build running for 10s...\n\x1b[32m5 test targets and 23 tests run in 4.2s; 23 passed.\x1b[0m\nTotal time: 5.1s real, 0.3s compute.\n"
	require.Equal(t, "5 test targets and 23 tests run in 4.2s; 23 passed.", extractPlzSummary(plzOutput))

	fallbackOutput := "Build finished\nTotal time: 3.4s real, 0.2s compute.\n"
	require.Equal(t, "Total time: 3.4s real, 0.2s compute.", extractPlzSummary(fallbackOutput))

	require.Equal(t, "", extractPlzSummary("some random output\n"))
}

func TestFormatDuration(t *testing.T) {
	require.Equal(t, "0.4s", formatDuration(400*time.Millisecond))
	require.Equal(t, "12.3s", formatDuration(12300*time.Millisecond))
	require.Equal(t, "1m05s", formatDuration(65*time.Second))
}
