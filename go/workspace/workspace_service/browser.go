package workspace_service

import (
	"bytes"
	"context"
	"fmt"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/chromedp/cdproto/accessibility"
	"github.com/chromedp/cdproto/cdp"
	"github.com/chromedp/cdproto/page"
	"google.golang.org/grpc/codes"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	defaultViewportWidth        = 1280
	defaultViewportHeight       = 800
	maxViewportDimension        = 4096
	defaultNavigateTimeout      = 30 * time.Second
	maxNavigateTimeout          = 120 * time.Second
	defaultActionTimeout        = 15 * time.Second
	maxActionTimeout            = 60 * time.Second
	maxBrowserLogEntries        = 100
	maxTrackedNetworkRequests   = 2000
	maxEvaluateResultBytes      = 64 << 10
	maxScreenshotBytes          = 5 << 20
	screenshotJPEGQuality       = 80
	defaultScreenshotsDirectory = "/tmp/screenshots"
	defaultScreenshotTimeout    = 30 * time.Second
	defaultSnapshotTimeout      = 15 * time.Second
	waitForPollInterval         = 100 * time.Millisecond
	maxScreenshotSlugLength     = 40
)

type browserTabEvents struct {
	onConsoleEntry  func(*workspacepb.BrowserConsoleEntry)
	onFailedRequest func(*workspacepb.BrowserFailedRequest)
}

type browserTarget struct {
	backendNodeID cdp.BackendNodeID
	selector      string
}

type browserNavigateResult struct {
	finalURI   string
	statusCode int32
	title      string
}

type browserDriver interface {
	acquire(ctx context.Context) (token any, release func(), err error)
	openTab(ctx context.Context, token any, events browserTabEvents) (browserTab, error)
}

type browserTab interface {
	navigate(ctx context.Context, targetURI string, width int32, height int32) (browserNavigateResult, error)
	accessibilityTree(ctx context.Context) ([]*accessibility.Node, error)
	locationAndTitle(ctx context.Context) (string, string, error)
	click(ctx context.Context, target browserTarget) error
	typeText(ctx context.Context, target browserTarget, text string, clear bool, submit bool) error
	pressKey(ctx context.Context, key string, target *browserTarget) error
	waitFor(ctx context.Context, target *browserTarget, text string) error
	evaluateJavascript(ctx context.Context, expression string) (string, error)
	setCookie(ctx context.Context, cookie *workspacepb.BrowserSetCookieAction) error
	captureScreenshot(ctx context.Context, format page.CaptureScreenshotFormat, quality int64, fullPage bool) ([]byte, error)
	close()
}

// browserLogStore guards page logs with its own mutex so asynchronous CDP event
// callbacks never contend with or deadlock against browserSession.mutex.
type browserLogStore struct {
	mutex              sync.Mutex
	consoleEntries     []*workspacepb.BrowserConsoleEntry
	failedRequests     []*workspacepb.BrowserFailedRequest
	consoleErrorCount  int32
	failedRequestCount int32
}

func newBrowserLogStore() *browserLogStore {
	return &browserLogStore{}
}

func appendBounded[T any](items []T, item T, limit int) []T {
	items = append(items, item)
	if len(items) > limit {
		return slices.Clone(items[len(items)-limit:])
	}
	return items
}

func (l *browserLogStore) recordConsoleEntry(entry *workspacepb.BrowserConsoleEntry) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.consoleEntries = appendBounded(l.consoleEntries, entry, maxBrowserLogEntries)
	level := strings.ToLower(entry.GetLevel())
	if level == "error" || level == "assert" || level == "exception" {
		l.consoleErrorCount++
	}
}

func (l *browserLogStore) recordFailedRequest(failedRequest *workspacepb.BrowserFailedRequest) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.failedRequests = appendBounded(l.failedRequests, failedRequest, maxBrowserLogEntries)
	l.failedRequestCount++
}

func (l *browserLogStore) counts() (int32, int32) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.consoleErrorCount, l.failedRequestCount
}

func (l *browserLogStore) clear() {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.consoleEntries = nil
	l.failedRequests = nil
	l.consoleErrorCount = 0
	l.failedRequestCount = 0
}

func (l *browserLogStore) read() ([]*workspacepb.BrowserConsoleEntry, []*workspacepb.BrowserFailedRequest) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return slices.Clone(l.consoleEntries), slices.Clone(l.failedRequests)
}

// browserSession holds the single stateful headless browser tab for a workspace pod.
type browserSession struct {
	mutex                    sync.Mutex
	token                    any
	tab                      browserTab
	navigated                bool
	elementIDToBackendNodeID map[string]cdp.BackendNodeID
	logs                     *browserLogStore
}

func newBrowserSession() *browserSession {
	return &browserSession{
		elementIDToBackendNodeID: map[string]cdp.BackendNodeID{},
		logs:                     newBrowserLogStore(),
	}
}

func (b *browserSession) events() browserTabEvents {
	return browserTabEvents{
		onConsoleEntry:  b.logs.recordConsoleEntry,
		onFailedRequest: b.logs.recordFailedRequest,
	}
}

func (b *browserSession) resetLocked() {
	if b.tab != nil {
		b.tab.close()
		b.tab = nil
	}
	b.token = nil
	b.navigated = false
	b.elementIDToBackendNodeID = map[string]cdp.BackendNodeID{}
	b.logs.clear()
}

// resetOnIdle clears the session when its underlying browser context has been
// canceled by chromiumManager's idle reaper or shutdown, leaving any newer
// session untouched.
func (b *browserSession) resetOnIdle() {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	if b.tab == nil {
		return
	}
	if browserCtx, ok := b.token.(context.Context); ok && browserCtx.Err() == nil {
		return
	}
	b.resetLocked()
}

func (b *browserSession) ensureTabLocked(ctx context.Context, driver browserDriver, token any) (browserTab, error) {
	if b.tab != nil && b.token == token {
		return b.tab, nil
	}
	b.resetLocked()
	tab, err := driver.openTab(ctx, token, b.events())
	if err != nil {
		return nil, err
	}
	b.tab = tab
	b.token = token
	return tab, nil
}

func (b *browserSession) requireNavigatedTabLocked(token any) (browserTab, error) {
	if b.tab != nil && b.token != token {
		b.resetLocked()
	}
	if b.tab == nil || !b.navigated {
		return nil, status.Errorf(codes.FailedPrecondition, "no page loaded; call NavigateBrowser first").Err()
	}
	return b.tab, nil
}

func (b *browserSession) resolveTargetLocked(elementID string, selector string) (browserTarget, error) {
	if elementID != "" {
		backendNodeID, ok := b.elementIDToBackendNodeID[elementID]
		if !ok {
			return browserTarget{}, status.Errorf(codes.NotFound, "unknown element_id %q; call SnapshotBrowser to refresh element IDs", elementID).Err()
		}
		return browserTarget{backendNodeID: backendNodeID}, nil
	}
	if selector != "" {
		return browserTarget{selector: selector}, nil
	}
	return browserTarget{}, status.Errorf(codes.InvalidArgument, "either element_id or selector must be set").Err()
}

// NavigateBrowser implements the interface.
func (s *Service) NavigateBrowser(ctx context.Context, request *pb.NavigateBrowserRequest) (*pb.NavigateBrowserResponse, error) {
	targetURI, err := validateNavigationURI(request.GetUri())
	if err != nil {
		return nil, err
	}
	width, height, err := resolveViewport(request.GetViewport())
	if err != nil {
		return nil, err
	}

	ctx, cancel := boundedRequestContext(ctx, defaultNavigateTimeout, maxNavigateTimeout)
	defer cancel()

	token, release, err := s.browserDriver.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	s.browserSession.mutex.Lock()
	defer s.browserSession.mutex.Unlock()

	tab, err := s.browserSession.ensureTabLocked(ctx, s.browserDriver, token)
	if err != nil {
		return nil, err
	}

	s.browserSession.elementIDToBackendNodeID = map[string]cdp.BackendNodeID{}
	s.browserSession.logs.clear()

	navigateResult, err := tab.navigate(ctx, targetURI, width, height)
	if err != nil {
		return nil, err
	}

	s.browserSession.navigated = true
	consoleErrorCount, failedRequestCount := s.browserSession.logs.counts()
	return &pb.NavigateBrowserResponse{
		FinalUri:           navigateResult.finalURI,
		StatusCode:         navigateResult.statusCode,
		Title:              navigateResult.title,
		ConsoleErrorCount:  consoleErrorCount,
		FailedRequestCount: failedRequestCount,
	}, nil
}

// SnapshotBrowser implements the interface.
func (s *Service) SnapshotBrowser(ctx context.Context, request *pb.SnapshotBrowserRequest) (*pb.SnapshotBrowserResponse, error) {
	maxBytes := int(request.GetMaxBytes())
	if maxBytes < 0 || maxBytes > maxSnapshotMaxBytes {
		return nil, status.Errorf(codes.InvalidArgument, "max_bytes must be between 0 and %d", maxSnapshotMaxBytes).Err()
	}
	if maxBytes == 0 {
		maxBytes = defaultSnapshotMaxBytes
	}

	token, release, err := s.browserDriver.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	s.browserSession.mutex.Lock()
	defer s.browserSession.mutex.Unlock()

	tab, err := s.browserSession.requireNavigatedTabLocked(token)
	if err != nil {
		return nil, err
	}

	nodes, err := tab.accessibilityTree(ctx)
	if err != nil {
		return nil, err
	}
	currentURI, title, err := tab.locationAndTitle(ctx)
	if err != nil {
		return nil, err
	}

	snapshot := formatAccessibilitySnapshot(nodes, maxBytes)
	s.browserSession.elementIDToBackendNodeID = snapshot.elementIDToBackendNodeID

	return &pb.SnapshotBrowserResponse{
		Uri:       currentURI,
		Title:     title,
		Snapshot:  snapshot.text,
		NodeCount: snapshot.nodeCount,
		Truncated: snapshot.truncated,
	}, nil
}

// ExecuteBrowserAction implements the interface.
func (s *Service) ExecuteBrowserAction(ctx context.Context, request *pb.ExecuteBrowserActionRequest) (*pb.ExecuteBrowserActionResponse, error) {
	action := request.GetAction()
	if action == nil || action.GetAction() == nil {
		return nil, status.Errorf(codes.InvalidArgument, "action is required").Err()
	}

	ctx, cancel := boundedRequestContext(ctx, defaultActionTimeout, maxActionTimeout)
	defer cancel()

	token, release, err := s.browserDriver.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	s.browserSession.mutex.Lock()
	defer s.browserSession.mutex.Unlock()

	// set_cookie may run before the first NavigateBrowser to inject staging auth cookies.
	if setCookieAction := action.GetSetCookie(); setCookieAction != nil {
		return s.executeSetCookieLocked(ctx, token, setCookieAction)
	}

	tab, err := s.browserSession.requireNavigatedTabLocked(token)
	if err != nil {
		return nil, err
	}

	var result string
	switch typedAction := action.GetAction().(type) {
	case *workspacepb.BrowserAction_Click:
		target, err := s.browserSession.resolveTargetLocked(typedAction.Click.GetElementId(), typedAction.Click.GetSelector())
		if err != nil {
			return nil, err
		}
		if err := tab.click(ctx, target); err != nil {
			return nil, err
		}

	case *workspacepb.BrowserAction_Type:
		target, err := s.browserSession.resolveTargetLocked(typedAction.Type.GetElementId(), typedAction.Type.GetSelector())
		if err != nil {
			return nil, err
		}
		if err := tab.typeText(ctx, target, typedAction.Type.GetText(), typedAction.Type.GetClear(), typedAction.Type.GetSubmit()); err != nil {
			return nil, err
		}

	case *workspacepb.BrowserAction_Press:
		if typedAction.Press.GetKey() == "" {
			return nil, status.Errorf(codes.InvalidArgument, "press.key is required").Err()
		}
		var target *browserTarget
		if typedAction.Press.GetElementId() != "" || typedAction.Press.GetSelector() != "" {
			resolved, err := s.browserSession.resolveTargetLocked(typedAction.Press.GetElementId(), typedAction.Press.GetSelector())
			if err != nil {
				return nil, err
			}
			target = &resolved
		}
		if err := tab.pressKey(ctx, typedAction.Press.GetKey(), target); err != nil {
			return nil, err
		}

	case *workspacepb.BrowserAction_WaitFor:
		if err := s.executeWaitForLocked(ctx, tab, typedAction.WaitFor); err != nil {
			return nil, err
		}

	case *workspacepb.BrowserAction_EvaluateJavascript:
		if typedAction.EvaluateJavascript.GetExpression() == "" {
			return nil, status.Errorf(codes.InvalidArgument, "evaluate_javascript.expression is required").Err()
		}
		evaluateResult, err := tab.evaluateJavascript(ctx, typedAction.EvaluateJavascript.GetExpression())
		if err != nil {
			return nil, err
		}
		result = truncateEvaluateResult(evaluateResult)

	default:
		return nil, status.Errorf(codes.InvalidArgument, "unsupported browser action").Err()
	}

	currentURI, title, err := tab.locationAndTitle(ctx)
	if err != nil {
		return nil, err
	}
	consoleErrorCount, failedRequestCount := s.browserSession.logs.counts()
	return &pb.ExecuteBrowserActionResponse{
		Uri:                currentURI,
		Title:              title,
		Result:             result,
		ConsoleErrorCount:  consoleErrorCount,
		FailedRequestCount: failedRequestCount,
	}, nil
}

func (s *Service) executeSetCookieLocked(ctx context.Context, token any, setCookieAction *workspacepb.BrowserSetCookieAction) (*pb.ExecuteBrowserActionResponse, error) {
	if setCookieAction.GetName() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "set_cookie.name is required").Err()
	}
	tab, err := s.browserSession.ensureTabLocked(ctx, s.browserDriver, token)
	if err != nil {
		return nil, err
	}
	cookieToSet := setCookieAction
	if setCookieAction.GetUri() == "" && setCookieAction.GetDomain() == "" {
		if !s.browserSession.navigated {
			return nil, status.Errorf(codes.InvalidArgument, "set_cookie requires uri or domain before NavigateBrowser").Err()
		}
		currentURI, _, locationErr := tab.locationAndTitle(ctx)
		if locationErr != nil {
			return nil, locationErr
		}
		cookieToSet = &workspacepb.BrowserSetCookieAction{
			Name:     setCookieAction.GetName(),
			Value:    setCookieAction.GetValue(),
			Uri:      currentURI,
			Path:     setCookieAction.GetPath(),
			HttpOnly: setCookieAction.GetHttpOnly(),
			Secure:   setCookieAction.GetSecure(),
		}
	}
	if err := tab.setCookie(ctx, cookieToSet); err != nil {
		return nil, err
	}
	var currentURI, title string
	if s.browserSession.navigated {
		currentURI, title, _ = tab.locationAndTitle(ctx)
	}
	consoleErrorCount, failedRequestCount := s.browserSession.logs.counts()
	return &pb.ExecuteBrowserActionResponse{
		Uri:                currentURI,
		Title:              title,
		ConsoleErrorCount:  consoleErrorCount,
		FailedRequestCount: failedRequestCount,
	}, nil
}

func (s *Service) executeWaitForLocked(ctx context.Context, tab browserTab, waitFor *workspacepb.BrowserWaitForAction) error {
	if waitFor.GetElementId() == "" && waitFor.GetSelector() == "" && waitFor.GetText() == "" {
		return status.Errorf(codes.InvalidArgument, "wait_for requires at least one of element_id, selector, or text").Err()
	}
	var target *browserTarget
	if waitFor.GetElementId() != "" || waitFor.GetSelector() != "" {
		resolved, err := s.browserSession.resolveTargetLocked(waitFor.GetElementId(), waitFor.GetSelector())
		if err != nil {
			return err
		}
		target = &resolved
	}
	return tab.waitFor(ctx, target, waitFor.GetText())
}

// CaptureBrowserScreenshot implements the interface.
func (s *Service) CaptureBrowserScreenshot(ctx context.Context, request *pb.CaptureBrowserScreenshotRequest) (*pb.CaptureBrowserScreenshotResponse, error) {
	token, release, err := s.browserDriver.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	s.browserSession.mutex.Lock()
	defer s.browserSession.mutex.Unlock()

	tab, err := s.browserSession.requireNavigatedTabLocked(token)
	if err != nil {
		return nil, err
	}

	mimeType, extension := "image/png", "png"
	imageBytes, err := tab.captureScreenshot(ctx, page.CaptureScreenshotFormatPng, 0, request.GetFullPage())
	if err != nil {
		return nil, err
	}
	if len(imageBytes) > maxScreenshotBytes {
		mimeType, extension = "image/jpeg", "jpg"
		imageBytes, err = tab.captureScreenshot(ctx, page.CaptureScreenshotFormatJpeg, screenshotJPEGQuality, request.GetFullPage())
		if err != nil {
			return nil, err
		}
	}
	if len(imageBytes) == 0 {
		return nil, status.Errorf(codes.Internal, "browser returned empty screenshot").Err()
	}
	if len(imageBytes) > maxScreenshotBytes {
		return nil, status.Errorf(codes.ResourceExhausted, "screenshot is %d bytes even after JPEG compression, exceeding the %d byte limit", len(imageBytes), maxScreenshotBytes).Err()
	}

	imageConfig, _, err := image.DecodeConfig(bytes.NewReader(imageBytes))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "decoding screenshot dimensions: %v", err).Err()
	}

	currentURI, title, _ := tab.locationAndTitle(ctx)
	screenshotPath, err := s.writeScreenshotFile(currentURI, title, extension, imageBytes)
	if err != nil {
		return nil, err
	}

	return &pb.CaptureBrowserScreenshotResponse{
		Path:      screenshotPath,
		Data:      imageBytes,
		MimeType:  mimeType,
		Width:     int32(imageConfig.Width),
		Height:    int32(imageConfig.Height),
		SizeBytes: int32(len(imageBytes)),
	}, nil
}

// ReadBrowserLogs implements the interface.
func (s *Service) ReadBrowserLogs(ctx context.Context, request *pb.ReadBrowserLogsRequest) (*pb.ReadBrowserLogsResponse, error) {
	token, release, err := s.browserDriver.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	s.browserSession.mutex.Lock()
	defer s.browserSession.mutex.Unlock()

	if _, err := s.browserSession.requireNavigatedTabLocked(token); err != nil {
		return nil, err
	}

	consoleEntries, failedRequests := s.browserSession.logs.read()
	return &pb.ReadBrowserLogsResponse{
		ConsoleEntries: consoleEntries,
		FailedRequests: failedRequests,
	}, nil
}

func (s *Service) writeScreenshotFile(currentURI string, title string, extension string, imageBytes []byte) (string, error) {
	directory := s.screenshotsDir
	if directory == "" {
		directory = defaultScreenshotsDirectory
	}
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return "", status.Errorf(codes.Internal, "creating screenshots directory %s: %v", directory, err).Err()
	}
	timestamp := time.Now().UTC().Format("20060102-150405.000")
	filePath := filepath.Join(directory, fmt.Sprintf("%s-%s.%s", timestamp, buildScreenshotSlug(currentURI, title), extension))
	if err := os.WriteFile(filePath, imageBytes, 0o644); err != nil {
		return "", status.Errorf(codes.Internal, "writing screenshot %s: %v", filePath, err).Err()
	}
	return filePath, nil
}

func buildScreenshotSlug(currentURI string, title string) string {
	source := title
	if parsedURI, err := url.Parse(currentURI); err == nil && parsedURI.Host != "" {
		source = parsedURI.Hostname() + "-" + strings.Trim(parsedURI.Path, "/")
	}
	var builder strings.Builder
	lastDash := true
	for _, character := range strings.ToLower(source) {
		if builder.Len() >= maxScreenshotSlugLength {
			break
		}
		if (character >= 'a' && character <= 'z') || (character >= '0' && character <= '9') {
			builder.WriteRune(character)
			lastDash = false
		} else if !lastDash && (character == '-' || character == '_' || character == '/' || character == '.' || unicode.IsSpace(character)) {
			builder.WriteByte('-')
			lastDash = true
		}
	}
	if slug := strings.Trim(builder.String(), "-"); slug != "" {
		return slug
	}
	return "page"
}

func validateNavigationURI(rawURI string) (string, error) {
	trimmed := strings.TrimSpace(rawURI)
	if trimmed == "" {
		return "", status.Errorf(codes.InvalidArgument, "uri is required").Err()
	}
	parsedURI, err := url.Parse(trimmed)
	if err != nil {
		return "", status.Errorf(codes.InvalidArgument, "invalid uri %q: %v", rawURI, err).Err()
	}
	scheme := strings.ToLower(parsedURI.Scheme)
	if (scheme != "http" && scheme != "https") || parsedURI.Host == "" {
		return "", status.Errorf(codes.InvalidArgument, "uri %q must be a valid http or https URI", rawURI).Err()
	}
	return parsedURI.String(), nil
}

func resolveViewport(viewport *workspacepb.BrowserViewport) (int32, int32, error) {
	width, height := int32(defaultViewportWidth), int32(defaultViewportHeight)
	if viewport == nil {
		return width, height, nil
	}
	if viewport.GetWidth() < 0 || viewport.GetWidth() > maxViewportDimension {
		return 0, 0, status.Errorf(codes.InvalidArgument, "viewport.width must be between 0 and %d", maxViewportDimension).Err()
	}
	if viewport.GetHeight() < 0 || viewport.GetHeight() > maxViewportDimension {
		return 0, 0, status.Errorf(codes.InvalidArgument, "viewport.height must be between 0 and %d", maxViewportDimension).Err()
	}
	if viewport.GetWidth() > 0 {
		width = viewport.GetWidth()
	}
	if viewport.GetHeight() > 0 {
		height = viewport.GetHeight()
	}
	return width, height, nil
}

func truncateEvaluateResult(value string) string {
	if len(value) <= maxEvaluateResultBytes {
		return value
	}
	cut := maxEvaluateResultBytes
	for cut > 0 && !utf8.RuneStart(value[cut]) {
		cut--
	}
	return value[:cut] + "\n...[truncated]"
}
