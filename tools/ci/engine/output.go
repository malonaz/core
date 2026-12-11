package engine

import (
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"golang.org/x/term"
)

const (
	ansiBold   = "1"
	ansiDim    = "2"
	ansiRed    = "31"
	ansiGreen  = "32"
	ansiYellow = "33"
	ansiCyan   = "36"
)

var (
	ansiEscapePattern = regexp.MustCompile(`\x1b\[[0-9;]*[a-zA-Z]`)
	plzTestSummary    = regexp.MustCompile(`test targets? and .* tests? run`)
)

type printer struct {
	mutex         sync.Mutex
	writer        io.Writer
	color         bool
	githubActions bool
}

func newPrinter(writer io.Writer) *printer {
	githubActions := os.Getenv("GITHUB_ACTIONS") == "true"
	color := (githubActions || isTerminal(writer)) && os.Getenv("NO_COLOR") == ""
	return &printer{
		writer:        writer,
		color:         color,
		githubActions: githubActions,
	}
}

func isTerminal(writer io.Writer) bool {
	file, ok := writer.(*os.File)
	if !ok {
		return false
	}
	return term.IsTerminal(int(file.Fd()))
}

func (printer *printer) paint(text string, code string) string {
	if !printer.color || text == "" {
		return text
	}
	return "\x1b[" + code + "m" + text + "\x1b[0m"
}

func (printer *printer) writeLine(line string) {
	printer.mutex.Lock()
	defer printer.mutex.Unlock()
	fmt.Fprintln(printer.writer, line)
}

func (printer *printer) info(label string, detail string) {
	line := fmt.Sprintf("%s %s  %s",
		printer.paint("▸", ansiCyan),
		printer.paint(label, ansiBold),
		printer.paint(detail, ansiDim),
	)
	printer.writeLine(strings.TrimRight(line, " "))
}

func (printer *printer) warn(message string) {
	line := fmt.Sprintf("%s %s", printer.paint("⚠", ansiYellow), message)
	printer.writeLine(line)
}

func (printer *printer) skipped(suite string, creator string, sha string) {
	shortSHA := sha[:min(12, len(sha))]
	detail := fmt.Sprintf("skipped (attested by %s on %s)", creator, shortSHA)
	line := fmt.Sprintf("%s %s  %s",
		printer.paint("○", ansiDim),
		printer.paint(suite, ansiDim),
		printer.paint(detail, ansiDim),
	)
	printer.writeLine(line)
}

func (printer *printer) attested(suite string, sha string, description string) {
	shortSHA := sha[:min(12, len(sha))]
	detail := fmt.Sprintf("attested on %s (%s)", shortSHA, description)
	line := fmt.Sprintf("%s %s  %s",
		printer.paint("✓", ansiGreen),
		printer.paint(suite, ansiBold),
		printer.paint(detail, ansiDim),
	)
	printer.writeLine(line)
}

func (printer *printer) group(title string, capturedOutput string) {
	if !printer.githubActions || strings.TrimSpace(capturedOutput) == "" {
		return
	}
	printer.mutex.Lock()
	defer printer.mutex.Unlock()
	printer.writeCapturedLocked(title, capturedOutput)
}

func (printer *printer) stepResult(
	passed bool,
	label string,
	duration time.Duration,
	detail string,
	groupTitle string,
	capturedOutput string,
) {
	mark := printer.paint("✓", ansiGreen)
	formattedDetail := printer.paint(detail, ansiDim)
	if !passed {
		mark = printer.paint("✗", ansiRed)
		formattedDetail = printer.paint(detail, ansiRed)
	}
	elapsed := printer.paint(formatDuration(duration), ansiDim)
	line := fmt.Sprintf("%s %s  %s", mark, printer.paint(label, ansiBold), elapsed)
	if formattedDetail != "" {
		line += "  " + formattedDetail
	}

	printer.mutex.Lock()
	defer printer.mutex.Unlock()
	fmt.Fprintln(printer.writer, line)

	if strings.TrimSpace(capturedOutput) == "" {
		return
	}
	if printer.githubActions {
		printer.writeCapturedLocked(groupTitle, capturedOutput)
	} else if !passed {
		printer.writeRawLocked(capturedOutput)
	}
}

func (printer *printer) summary(passed bool, duration time.Duration) {
	mark := printer.paint("✓", ansiGreen)
	label := printer.paint("all suites passed", ansiBold)
	if !passed {
		mark = printer.paint("✗", ansiRed)
		label = printer.paint("suites failed", ansiBold)
	}
	elapsed := printer.paint(formatDuration(duration), ansiDim)
	printer.writeLine(fmt.Sprintf("%s %s  %s", mark, label, elapsed))
}

func (printer *printer) writeCapturedLocked(title string, capturedOutput string) {
	// GitHub Actions does not support nested ::group:: blocks; flush directly if present.
	if strings.Contains(capturedOutput, "::group::") {
		printer.writeRawLocked(capturedOutput)
		return
	}
	fmt.Fprintf(printer.writer, "::group::%s\n", title)
	printer.writeRawLocked(capturedOutput)
	fmt.Fprintln(printer.writer, "::endgroup::")
}

func (printer *printer) writeRawLocked(capturedOutput string) {
	fmt.Fprint(printer.writer, capturedOutput)
	if !strings.HasSuffix(capturedOutput, "\n") {
		fmt.Fprintln(printer.writer)
	}
}

func formatDuration(duration time.Duration) string {
	if duration < time.Minute {
		return fmt.Sprintf("%.1fs", duration.Seconds())
	}
	minutes := int(duration.Minutes())
	seconds := int(duration.Seconds()) % 60
	return fmt.Sprintf("%dm%02ds", minutes, seconds)
}

func extractPlzSummary(output string) string {
	lines := strings.Split(output, "\n")
	fallback := ""
	for index := len(lines) - 1; index >= 0; index-- {
		cleaned := strings.TrimSpace(ansiEscapePattern.ReplaceAllString(lines[index], ""))
		if cleaned == "" {
			continue
		}
		if plzTestSummary.MatchString(cleaned) {
			return cleaned
		}
		if fallback == "" && strings.HasPrefix(cleaned, "Total time:") {
			fallback = cleaned
		}
	}
	return fallback
}
