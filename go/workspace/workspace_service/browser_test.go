package workspace_service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chromedp/cdproto/accessibility"
	"github.com/chromedp/cdproto/page"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
)

func encodeTestPNG(t *testing.T, width int, height int) []byte {
	t.Helper()
	testImage := image.NewRGBA(image.Rect(0, 0, width, height))
	for y := range height {
		for x := range width {
			testImage.Set(x, y, color.RGBA{R: 40, G: 120, B: 200, A: 255})
		}
	}
	var buffer bytes.Buffer
	require.NoError(t, png.Encode(&buffer, testImage))
	return buffer.Bytes()
}

func encodeTestJPEG(t *testing.T, width int, height int) []byte {
	t.Helper()
	testImage := image.NewRGBA(image.Rect(0, 0, width, height))
	var buffer bytes.Buffer
	require.NoError(t, jpeg.Encode(&buffer, testImage, &jpeg.Options{Quality: 80}))
	return buffer.Bytes()
}

type fakeBrowserDriver struct {
	mutex        sync.Mutex
	token        any
	acquireErr   error
	openTabErr   error
	tab          *fakeBrowserTab
	openTabCalls int
}

func newFakeBrowserDriver(tab *fakeBrowserTab) *fakeBrowserDriver {
	return &fakeBrowserDriver{
		token: "browser-1",
		tab:   tab,
	}
}

func (f *fakeBrowserDriver) acquire(ctx context.Context) (any, func(), error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.acquireErr != nil {
		return nil, nil, f.acquireErr
	}
	return f.token, func() {}, nil
}

func (f *fakeBrowserDriver) openTab(ctx context.Context, token any, events browserTabEvents) (browserTab, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.openTabCalls++
	if f.openTabErr != nil {
		return nil, f.openTabErr
	}
	f.tab.events = events
	return f.tab, nil
}

type fakeBrowserTab struct {
	events browserTabEvents

	currentURI string
	title      string
	statusCode int32
	axNodes    []*accessibility.Node

	navigateErr   error
	axTreeErr     error
	locationErr   error
	clickErr      error
	typeErr       error
	pressErr      error
	waitForErr    error
	evaluateErr   error
	setCookieErr  error
	screenshotErr error

	evaluateResult     string
	pngScreenshotData  []byte
	jpegScreenshotData []byte

	lastNavigateURI      string
	lastNavigateWidth    int32
	lastNavigateHeight   int32
	lastNavigateDeadline time.Time
	lastClickTarget      browserTarget
	lastTypeTarget       browserTarget
	lastTypeText         string
	lastTypeClear        bool
	lastTypeSubmit       bool
	lastPressKey         string
	lastPressTarget      *browserTarget
	lastWaitTarget       *browserTarget
	lastWaitText         string
	lastWaitDeadline     time.Time
	lastEvalExpression   string
	lastCookie           *workspacepb.BrowserSetCookieAction
	screenshotFormats    []page.CaptureScreenshotFormat
	lastScreenshotFull   bool
	closedCount          int
}

func (f *fakeBrowserTab) navigate(ctx context.Context, targetURI string, width int32, height int32) (browserNavigateResult, error) {
	f.lastNavigateURI = targetURI
	f.lastNavigateWidth = width
	f.lastNavigateHeight = height
	f.lastNavigateDeadline, _ = ctx.Deadline()
	if f.navigateErr != nil {
		return browserNavigateResult{}, f.navigateErr
	}
	if f.currentURI == "" {
		f.currentURI = targetURI
	}
	statusCode := f.statusCode
	if statusCode == 0 {
		statusCode = 200
	}
	return browserNavigateResult{
		finalURI:   f.currentURI,
		statusCode: statusCode,
		title:      f.title,
	}, nil
}

func (f *fakeBrowserTab) accessibilityTree(ctx context.Context) ([]*accessibility.Node, error) {
	if f.axTreeErr != nil {
		return nil, f.axTreeErr
	}
	return f.axNodes, nil
}

func (f *fakeBrowserTab) locationAndTitle(ctx context.Context) (string, string, error) {
	if f.locationErr != nil {
		return "", "", f.locationErr
	}
	return f.currentURI, f.title, nil
}

func (f *fakeBrowserTab) click(ctx context.Context, target browserTarget) error {
	f.lastClickTarget = target
	return f.clickErr
}

func (f *fakeBrowserTab) typeText(ctx context.Context, target browserTarget, text string, clear bool, submit bool) error {
	f.lastTypeTarget = target
	f.lastTypeText = text
	f.lastTypeClear = clear
	f.lastTypeSubmit = submit
	return f.typeErr
}

func (f *fakeBrowserTab) pressKey(ctx context.Context, key string, target *browserTarget) error {
	f.lastPressKey = key
	f.lastPressTarget = target
	return f.pressErr
}

func (f *fakeBrowserTab) waitFor(ctx context.Context, target *browserTarget, text string) error {
	f.lastWaitTarget = target
	f.lastWaitText = text
	f.lastWaitDeadline, _ = ctx.Deadline()
	return f.waitForErr
}

func (f *fakeBrowserTab) evaluateJavascript(ctx context.Context, expression string) (string, error) {
	f.lastEvalExpression = expression
	if f.evaluateErr != nil {
		return "", f.evaluateErr
	}
	return f.evaluateResult, nil
}

func (f *fakeBrowserTab) setCookie(ctx context.Context, cookie *workspacepb.BrowserSetCookieAction) error {
	f.lastCookie = cookie
	return f.setCookieErr
}

func (f *fakeBrowserTab) captureScreenshot(ctx context.Context, format page.CaptureScreenshotFormat, quality int64, fullPage bool) ([]byte, error) {
	f.screenshotFormats = append(f.screenshotFormats, format)
	f.lastScreenshotFull = fullPage
	if f.screenshotErr != nil {
		return nil, f.screenshotErr
	}
	if format == page.CaptureScreenshotFormatJpeg {
		return f.jpegScreenshotData, nil
	}
	return f.pngScreenshotData, nil
}

func (f *fakeBrowserTab) close() {
	f.closedCount++
}

func newFakeBrowserTestService(t *testing.T) (*Service, *fakeBrowserDriver, *fakeBrowserTab) {
	t.Helper()
	service, _ := newTestService(t)
	tab := &fakeBrowserTab{
		title:             "Test Page",
		pngScreenshotData: encodeTestPNG(t, 64, 32),
		axNodes: []*accessibility.Node{
			{
				NodeID:   "root",
				Role:     axVal("RootWebArea"),
				ChildIDs: []accessibility.NodeID{"btn", "input"},
			},
			{
				NodeID:           "btn",
				ParentID:         "root",
				Role:             axVal("button"),
				Name:             axVal("Submit"),
				BackendDOMNodeID: 42,
			},
			{
				NodeID:           "input",
				ParentID:         "root",
				Role:             axVal("textbox"),
				Name:             axVal("Query"),
				BackendDOMNodeID: 43,
			},
		},
	}
	driver := newFakeBrowserDriver(tab)
	service.browserDriver = driver
	service.screenshotsDir = filepath.Join(t.TempDir(), "screenshots")
	return service, driver, tab
}

func TestChromedpBrowserDriverAcquireErrors(t *testing.T) {
	ctx := context.Background()

	t.Run("missing binary maps to FailedPrecondition", func(t *testing.T) {
		manager := newChromiumManager()
		manager.startBrowser = func(string) (context.Context, func(), error) {
			return nil, nil, errChromiumNotFound
		}
		driver := newChromedpBrowserDriver(manager)
		_, _, err := driver.acquire(ctx)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
	})

	t.Run("shutdown maps to Unavailable", func(t *testing.T) {
		manager := newChromiumManager()
		manager.shutdown()
		driver := newChromedpBrowserDriver(manager)
		_, _, err := driver.acquire(ctx)
		grpcrequire.Error(t, codes.Unavailable, err)
	})

	t.Run("canceled context maps to Canceled", func(t *testing.T) {
		manager := newChromiumManager()
		driver := newChromedpBrowserDriver(manager)
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		_, _, err := driver.acquire(canceledCtx)
		grpcrequire.Error(t, codes.Canceled, err)
	})

	t.Run("launch failure maps to Internal", func(t *testing.T) {
		manager := newChromiumManager()
		manager.startBrowser = func(string) (context.Context, func(), error) {
			return nil, nil, errors.New("exec failed")
		}
		driver := newChromedpBrowserDriver(manager)
		_, _, err := driver.acquire(ctx)
		grpcrequire.Error(t, codes.Internal, err)
	})
}

func TestBrowserPreconditionsBeforeNavigate(t *testing.T) {
	ctx := context.Background()
	service, _, tab := newFakeBrowserTestService(t)

	snapshotRequest := &pb.SnapshotBrowserRequest{}
	_, err := service.SnapshotBrowser(ctx, snapshotRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	clickRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_Click{Click: &workspacepb.BrowserClickAction{Selector: "#go"}},
		},
	}
	_, err = service.ExecuteBrowserAction(ctx, clickRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	screenshotRequest := &pb.CaptureBrowserScreenshotRequest{}
	_, err = service.CaptureBrowserScreenshot(ctx, screenshotRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	readLogsRequest := &pb.ReadBrowserLogsRequest{}
	_, err = service.ReadBrowserLogs(ctx, readLogsRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	// set_cookie without uri or domain fails before navigating.
	cookieWithoutURI := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_SetCookie{SetCookie: &workspacepb.BrowserSetCookieAction{Name: "session", Value: "tok"}},
		},
	}
	_, err = service.ExecuteBrowserAction(ctx, cookieWithoutURI)
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// set_cookie with uri succeeds before navigating (for staging auth).
	cookieWithURI := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_SetCookie{
				SetCookie: &workspacepb.BrowserSetCookieAction{
					Name:     "session",
					Value:    "staging-token",
					Uri:      "https://staging.example.com",
					HttpOnly: true,
					Secure:   true,
				},
			},
		},
	}
	cookieResponse, err := service.ExecuteBrowserAction(ctx, cookieWithURI)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.ExecuteBrowserActionResponse{}, cookieResponse)
	grpcrequire.Equal(t, cookieWithURI.GetAction().GetSetCookie(), tab.lastCookie)
}

func TestNavigateBrowserAndValidation(t *testing.T) {
	ctx := context.Background()
	service, driver, tab := newFakeBrowserTestService(t)

	for _, invalidURI := range []string{"", "not-a-uri", "file:///etc/passwd", "javascript:alert(1)", "http://"} {
		navigateRequest := &pb.NavigateBrowserRequest{Uri: invalidURI}
		_, err := service.NavigateBrowser(ctx, navigateRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	}

	invalidViewportRequest := &pb.NavigateBrowserRequest{
		Uri:      "https://example.com",
		Viewport: &workspacepb.BrowserViewport{Width: 5000},
	}
	_, err := service.NavigateBrowser(ctx, invalidViewportRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// Happy path with default viewport and bounded default deadline (30s).
	tab.currentURI = "https://example.com/dashboard"
	tab.title = "Dashboard"
	tab.statusCode = 200
	beforeNavigate := time.Now()
	navigateRequest := &pb.NavigateBrowserRequest{Uri: "https://example.com"}
	navigateResponse, err := service.NavigateBrowser(ctx, navigateRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.NavigateBrowserResponse{
		FinalUri:   "https://example.com/dashboard",
		StatusCode: 200,
		Title:      "Dashboard",
	}, navigateResponse)
	require.Equal(t, int32(defaultViewportWidth), tab.lastNavigateWidth)
	require.Equal(t, int32(defaultViewportHeight), tab.lastNavigateHeight)
	remaining := tab.lastNavigateDeadline.Sub(beforeNavigate)
	require.Greater(t, remaining, 25*time.Second)
	require.LessOrEqual(t, remaining, 35*time.Second)

	// Caller deadline exceeding maxNavigateTimeout is clamped to 120s.
	longCtx, cancelLong := context.WithTimeout(ctx, 10*time.Minute)
	defer cancelLong()
	beforeClamped := time.Now()
	_, err = service.NavigateBrowser(longCtx, navigateRequest)
	require.NoError(t, err)
	clampedRemaining := tab.lastNavigateDeadline.Sub(beforeClamped)
	require.Greater(t, clampedRemaining, 115*time.Second)
	require.LessOrEqual(t, clampedRemaining, 125*time.Second)

	// Driver failure path.
	tab.navigateErr = status.Errorf(codes.Unavailable, "net::ERR_CONNECTION_REFUSED").Err()
	_, err = service.NavigateBrowser(ctx, navigateRequest)
	grpcrequire.Error(t, codes.Unavailable, err)
	tab.navigateErr = nil

	// Acquire error path.
	driver.acquireErr = status.Errorf(codes.FailedPrecondition, "chromium binary not found").Err()
	_, err = service.NavigateBrowser(ctx, navigateRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)
}

func TestSnapshotBrowserAndExecuteActions(t *testing.T) {
	ctx := context.Background()
	service, driver, tab := newFakeBrowserTestService(t)

	tab.currentURI = "https://app.local/form"
	tab.title = "Form"
	navigateRequest := &pb.NavigateBrowserRequest{Uri: "https://app.local/form"}
	_, err := service.NavigateBrowser(ctx, navigateRequest)
	require.NoError(t, err)

	snapshotRequest := &pb.SnapshotBrowserRequest{}
	snapshotResponse, err := service.SnapshotBrowser(ctx, snapshotRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.SnapshotBrowserResponse{
		Uri:       "https://app.local/form",
		Title:     "Form",
		Snapshot:  "button \"Submit\" [e1]\ntextbox \"Query\" [e2]",
		NodeCount: 2,
		Truncated: false,
	}, snapshotResponse)

	// Click by snapshot element_id resolves to backendNodeID 42.
	clickRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_Click{Click: &workspacepb.BrowserClickAction{ElementId: "e1"}},
		},
	}
	actionResponse, err := service.ExecuteBrowserAction(ctx, clickRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.ExecuteBrowserActionResponse{Uri: "https://app.local/form", Title: "Form"}, actionResponse)
	require.Equal(t, browserTarget{backendNodeID: 42}, tab.lastClickTarget)

	// Unknown element_id returns NotFound.
	unknownElementRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_Click{Click: &workspacepb.BrowserClickAction{ElementId: "e999"}},
		},
	}
	_, err = service.ExecuteBrowserAction(ctx, unknownElementRequest)
	grpcrequire.Error(t, codes.NotFound, err)

	// Type by element_id with clear + submit.
	typeRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_Type{
				Type: &workspacepb.BrowserTypeAction{ElementId: "e2", Text: "hello", Clear: true, Submit: true},
			},
		},
	}
	_, err = service.ExecuteBrowserAction(ctx, typeRequest)
	require.NoError(t, err)
	require.Equal(t, browserTarget{backendNodeID: 43}, tab.lastTypeTarget)
	require.Equal(t, "hello", tab.lastTypeText)
	require.True(t, tab.lastTypeClear)
	require.True(t, tab.lastTypeSubmit)

	// Press key with selector target.
	pressRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_Press{
				Press: &workspacepb.BrowserPressAction{Key: "Enter", Selector: "#search"},
			},
		},
	}
	_, err = service.ExecuteBrowserAction(ctx, pressRequest)
	require.NoError(t, err)
	require.Equal(t, "Enter", tab.lastPressKey)
	require.Equal(t, &browserTarget{selector: "#search"}, tab.lastPressTarget)

	// WaitFor text honors the RPC context deadline.
	waitCtx, waitCancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer waitCancel()
	beforeWait := time.Now()
	waitRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_WaitFor{
				WaitFor: &workspacepb.BrowserWaitForAction{Text: "Saved"},
			},
		},
	}
	_, err = service.ExecuteBrowserAction(waitCtx, waitRequest)
	require.NoError(t, err)
	require.Equal(t, "Saved", tab.lastWaitText)
	waitRemaining := tab.lastWaitDeadline.Sub(beforeWait)
	require.Greater(t, waitRemaining, 2*time.Second)
	require.LessOrEqual(t, waitRemaining, 3*time.Second)

	// Empty wait_for (no element_id, selector, or text) returns InvalidArgument.
	emptyWaitRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_WaitFor{
				WaitFor: &workspacepb.BrowserWaitForAction{},
			},
		},
	}
	_, err = service.ExecuteBrowserAction(ctx, emptyWaitRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// EvaluateJavascript including truncation over 64 KiB.
	tab.evaluateResult = strings.Repeat("x", maxEvaluateResultBytes+100)
	evaluateRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_EvaluateJavascript{
				EvaluateJavascript: &workspacepb.BrowserEvaluateJavascriptAction{Expression: "bigString()"},
			},
		},
	}
	evaluateResponse, err := service.ExecuteBrowserAction(ctx, evaluateRequest)
	require.NoError(t, err)
	require.Equal(t, strings.Repeat("x", maxEvaluateResultBytes)+"\n...[truncated]", evaluateResponse.GetResult())

	// SetCookie after navigation defaults URI to current page URI.
	setCookieRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_SetCookie{
				SetCookie: &workspacepb.BrowserSetCookieAction{Name: "auth", Value: "xyz"},
			},
		},
	}
	_, err = service.ExecuteBrowserAction(ctx, setCookieRequest)
	require.NoError(t, err)
	require.Equal(t, "https://app.local/form", tab.lastCookie.GetUri())

	// Driver error propagation on ExecuteBrowserAction.
	tab.clickErr = status.Errorf(codes.NotFound, "no element matches selector").Err()
	_, err = service.ExecuteBrowserAction(ctx, clickRequest)
	grpcrequire.Error(t, codes.NotFound, err)
	tab.clickErr = nil

	// Simulating an idle reap (new browser token) resets navigated state.
	driver.token = "browser-2"
	_, err = service.SnapshotBrowser(ctx, snapshotRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)
}

func TestCaptureBrowserScreenshotFallbackAndErrors(t *testing.T) {
	ctx := context.Background()
	service, _, tab := newFakeBrowserTestService(t)

	tab.currentURI = "https://staging.example.com/orders"
	tab.title = "Orders"
	navigateRequest := &pb.NavigateBrowserRequest{Uri: tab.currentURI}
	_, err := service.NavigateBrowser(ctx, navigateRequest)
	require.NoError(t, err)

	t.Run("normal PNG saved to screenshotsDir", func(t *testing.T) {
		pngBytes := encodeTestPNG(t, 120, 80)
		tab.pngScreenshotData = pngBytes
		tab.screenshotFormats = nil

		screenshotRequest := &pb.CaptureBrowserScreenshotRequest{}
		response, err := service.CaptureBrowserScreenshot(ctx, screenshotRequest)
		require.NoError(t, err)
		require.True(t, strings.HasPrefix(response.GetPath(), service.screenshotsDir))
		require.True(t, strings.HasSuffix(response.GetPath(), ".png"))
		savedBytes, err := os.ReadFile(response.GetPath())
		require.NoError(t, err)
		require.Equal(t, pngBytes, savedBytes)

		grpcrequire.Equal(t, &pb.CaptureBrowserScreenshotResponse{
			Path:      response.GetPath(),
			Data:      pngBytes,
			MimeType:  "image/png",
			Width:     120,
			Height:    80,
			SizeBytes: int32(len(pngBytes)),
		}, response)
		require.Equal(t, []page.CaptureScreenshotFormat{page.CaptureScreenshotFormatPng}, tab.screenshotFormats)
	})

	t.Run("oversized PNG falls back to JPEG quality 80", func(t *testing.T) {
		tab.pngScreenshotData = bytes.Repeat([]byte{0x42}, maxScreenshotBytes+1)
		jpegBytes := encodeTestJPEG(t, 100, 50)
		tab.jpegScreenshotData = jpegBytes
		tab.screenshotFormats = nil

		screenshotRequest := &pb.CaptureBrowserScreenshotRequest{FullPage: true}
		response, err := service.CaptureBrowserScreenshot(ctx, screenshotRequest)
		require.NoError(t, err)
		require.True(t, strings.HasSuffix(response.GetPath(), ".jpg"))
		require.True(t, tab.lastScreenshotFull)
		grpcrequire.Equal(t, &pb.CaptureBrowserScreenshotResponse{
			Path:      response.GetPath(),
			Data:      jpegBytes,
			MimeType:  "image/jpeg",
			Width:     100,
			Height:    50,
			SizeBytes: int32(len(jpegBytes)),
		}, response)
		require.Equal(t, []page.CaptureScreenshotFormat{
			page.CaptureScreenshotFormatPng,
			page.CaptureScreenshotFormatJpeg,
		}, tab.screenshotFormats)
	})

	t.Run("oversized JPEG returns ResourceExhausted", func(t *testing.T) {
		tab.pngScreenshotData = bytes.Repeat([]byte{0x42}, maxScreenshotBytes+1)
		tab.jpegScreenshotData = bytes.Repeat([]byte{0x43}, maxScreenshotBytes+1)
		screenshotRequest := &pb.CaptureBrowserScreenshotRequest{}
		_, err := service.CaptureBrowserScreenshot(ctx, screenshotRequest)
		grpcrequire.Error(t, codes.ResourceExhausted, err)
	})

	t.Run("driver error", func(t *testing.T) {
		tab.screenshotErr = status.Errorf(codes.Internal, "cdp failed").Err()
		failingScreenshotRequest := &pb.CaptureBrowserScreenshotRequest{}
		_, err := service.CaptureBrowserScreenshot(ctx, failingScreenshotRequest)
		grpcrequire.Error(t, codes.Internal, err)
		tab.screenshotErr = nil
	})
}

func TestReadBrowserLogsBoundedAndNavigateReset(t *testing.T) {
	ctx := context.Background()
	service, _, tab := newFakeBrowserTestService(t)

	navigateRequest := &pb.NavigateBrowserRequest{Uri: "https://app.local"}
	_, err := service.NavigateBrowser(ctx, navigateRequest)
	require.NoError(t, err)

	fixedTime := timestamppb.New(time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC))

	// Emit 105 console entries so the 100-entry buffer evicts the oldest 5.
	for index := range 105 {
		level := "log"
		if index == 103 {
			level = "error"
		}
		if index == 104 {
			level = "exception"
		}
		tab.events.onConsoleEntry(&workspacepb.BrowserConsoleEntry{
			Level:      level,
			Text:       fmt.Sprintf("msg-%d", index),
			CreateTime: fixedTime,
		})
	}
	tab.events.onFailedRequest(&workspacepb.BrowserFailedRequest{
		Uri:        "https://app.local/api/orders",
		Method:     "GET",
		StatusCode: 500,
		CreateTime: fixedTime,
	})
	tab.events.onFailedRequest(&workspacepb.BrowserFailedRequest{
		Uri:        "https://app.local/malonaz.order.v1.OrderService/GetOrder",
		Method:     "POST",
		StatusCode: 200,
		ErrorText:  "permission denied",
		GrpcStatus: "7",
		CreateTime: fixedTime,
	})

	// Error counts reflect 1 console error + 1 exception = 2, and 2 failed requests.
	actionRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_EvaluateJavascript{
				EvaluateJavascript: &workspacepb.BrowserEvaluateJavascriptAction{Expression: "1"},
			},
		},
	}
	actionResponse, err := service.ExecuteBrowserAction(ctx, actionRequest)
	require.NoError(t, err)
	require.Equal(t, int32(2), actionResponse.GetConsoleErrorCount())
	require.Equal(t, int32(2), actionResponse.GetFailedRequestCount())

	// ReadBrowserLogs is bounded to 100 entries and strictly read-only.
	readLogsRequest := &pb.ReadBrowserLogsRequest{}
	readLogsResponse, err := service.ReadBrowserLogs(ctx, readLogsRequest)
	require.NoError(t, err)
	require.Len(t, readLogsResponse.GetConsoleEntries(), 100)
	require.Equal(t, "msg-5", readLogsResponse.GetConsoleEntries()[0].GetText())
	require.Equal(t, "msg-104", readLogsResponse.GetConsoleEntries()[99].GetText())
	grpcrequire.Equal(t, &pb.ReadBrowserLogsResponse{
		ConsoleEntries: readLogsResponse.GetConsoleEntries(),
		FailedRequests: []*workspacepb.BrowserFailedRequest{
			{
				Uri:        "https://app.local/api/orders",
				Method:     "GET",
				StatusCode: 500,
				CreateTime: fixedTime,
			},
			{
				Uri:        "https://app.local/malonaz.order.v1.OrderService/GetOrder",
				Method:     "POST",
				StatusCode: 200,
				ErrorText:  "permission denied",
				GrpcStatus: "7",
				CreateTime: fixedTime,
			},
		},
	}, readLogsResponse)

	// Calling ReadBrowserLogs again returns identical results (NO_SIDE_EFFECTS).
	secondResponse, err := service.ReadBrowserLogs(ctx, readLogsRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, readLogsResponse, secondResponse)

	// Navigating to a new page resets buffered logs and error counts.
	_, err = service.NavigateBrowser(ctx, navigateRequest)
	require.NoError(t, err)

	afterNavigateResponse, err := service.ReadBrowserLogs(ctx, readLogsRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.ReadBrowserLogsResponse{}, afterNavigateResponse)

	actionAfterNavigate, err := service.ExecuteBrowserAction(ctx, actionRequest)
	require.NoError(t, err)
	require.Equal(t, int32(0), actionAfterNavigate.GetConsoleErrorCount())
	require.Equal(t, int32(0), actionAfterNavigate.GetFailedRequestCount())
}

func TestBrowserLiveChromium(t *testing.T) {
	if _, err := findChromiumBinary(); err != nil {
		t.Skipf("skipping live Chromium test: %v", err)
	}

	var receivedCookieHeader atomic.Value
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(writer http.ResponseWriter, request *http.Request) {
		receivedCookieHeader.Store(request.Header.Get("Cookie"))
		writer.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = writer.Write([]byte(`<!doctype html>
<html>
<head><title>Browser Tools E2E</title></head>
<body>
  <h1>Staging Dashboard</h1>
  <form id="demo-form" onsubmit="event.preventDefault(); document.getElementById('status').textContent = 'Submitted:' + document.getElementById('name-input').value;">
    <label for="name-input">Name</label>
    <input id="name-input" type="text" value="old-value" />
    <button id="submit-btn" type="submit">Apply</button>
  </form>
  <button id="trigger-errors-btn" type="button" onclick="triggerErrors()">Trigger Errors</button>
  <div id="status">Idle</div>
  <script>
    async function triggerErrors() {
      console.error('boom-console-error');
      setTimeout(() => { throw new Error('uncaught-page-boom'); }, 0);
      await fetch('/api/fail500');
      await fetch('/api/grpcweb', { method: 'POST' });
      document.getElementById('status').textContent = 'ErrorsTriggered';
    }
  </script>
</body>
</html>`))
	})
	mux.HandleFunc("/api/fail500", func(writer http.ResponseWriter, request *http.Request) {
		http.Error(writer, "database offline", http.StatusInternalServerError)
	})
	mux.HandleFunc("/api/grpcweb", func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/grpc-web+proto")
		writer.Header().Set("grpc-status", "7")
		writer.Header().Set("grpc-message", "permission%20denied")
		writer.WriteHeader(http.StatusOK)
	})

	server := httptest.NewServer(mux)
	defer server.Close()

	service, _ := newTestService(t)
	service.screenshotsDir = filepath.Join(t.TempDir(), "screenshots")
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	shutdown, err := service.Start(ctx, nil)
	require.NoError(t, err)
	defer shutdown()

	// 1. Inject auth cookie before navigating.
	setCookieRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_SetCookie{
				SetCookie: &workspacepb.BrowserSetCookieAction{
					Name:  "staging_auth",
					Value: "secret-cookie",
					Uri:   server.URL + "/",
				},
			},
		},
	}
	_, err = service.ExecuteBrowserAction(ctx, setCookieRequest)
	require.NoError(t, err)

	// 2. Navigate to the test server.
	navigateRequest := &pb.NavigateBrowserRequest{
		Uri:      server.URL + "/",
		Viewport: &workspacepb.BrowserViewport{Width: 1024, Height: 640},
	}
	navigateResponse, err := service.NavigateBrowser(ctx, navigateRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.NavigateBrowserResponse{
		FinalUri:   server.URL + "/",
		StatusCode: 200,
		Title:      "Browser Tools E2E",
	}, navigateResponse)
	require.Contains(t, receivedCookieHeader.Load(), "staging_auth=secret-cookie")

	// 3. Snapshot and locate element IDs.
	snapshotRequest := &pb.SnapshotBrowserRequest{}
	snapshotResponse, err := service.SnapshotBrowser(ctx, snapshotRequest)
	require.NoError(t, err)
	require.Contains(t, snapshotResponse.GetSnapshot(), `heading "Staging Dashboard"`)
	require.Contains(t, snapshotResponse.GetSnapshot(), `button "Apply"`)
	require.Greater(t, snapshotResponse.GetNodeCount(), int32(3))

	var inputElementID, applyElementID, triggerErrorsElementID string
	for _, line := range strings.Split(snapshotResponse.GetSnapshot(), "\n") {
		elementID := extractSnapshotElementID(line)
		switch {
		case strings.Contains(line, `textbox "Name"`):
			inputElementID = elementID
		case strings.Contains(line, `button "Apply"`):
			applyElementID = elementID
		case strings.Contains(line, `button "Trigger Errors"`):
			triggerErrorsElementID = elementID
		}
	}
	require.NotEmpty(t, inputElementID, "snapshot:\n%s", snapshotResponse.GetSnapshot())
	require.NotEmpty(t, applyElementID, "snapshot:\n%s", snapshotResponse.GetSnapshot())
	require.NotEmpty(t, triggerErrorsElementID, "snapshot:\n%s", snapshotResponse.GetSnapshot())

	// 4. Type (with clear), Click by element_id, WaitFor text, EvaluateJavascript (storage + anti-bot checks).
	typeRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_Type{
				Type: &workspacepb.BrowserTypeAction{ElementId: inputElementID, Text: "alice", Clear: true},
			},
		},
	}
	_, err = service.ExecuteBrowserAction(ctx, typeRequest)
	require.NoError(t, err)

	applyClickRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_Click{
				Click: &workspacepb.BrowserClickAction{ElementId: applyElementID},
			},
		},
	}
	_, err = service.ExecuteBrowserAction(ctx, applyClickRequest)
	require.NoError(t, err)

	waitSubmittedRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_WaitFor{
				WaitFor: &workspacepb.BrowserWaitForAction{Selector: "#status", Text: "Submitted:alice"},
			},
		},
	}
	_, err = service.ExecuteBrowserAction(ctx, waitSubmittedRequest)
	require.NoError(t, err)

	evaluateStorageRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_EvaluateJavascript{
				EvaluateJavascript: &workspacepb.BrowserEvaluateJavascriptAction{Expression: `localStorage.setItem('jwt', 'eyJ.staging'); localStorage.getItem('jwt')`},
			},
		},
	}
	evaluateResponse, err := service.ExecuteBrowserAction(ctx, evaluateStorageRequest)
	require.NoError(t, err)
	require.Equal(t, "eyJ.staging", evaluateResponse.GetResult())

	webdriverEvaluateRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_EvaluateJavascript{
				EvaluateJavascript: &workspacepb.BrowserEvaluateJavascriptAction{Expression: `navigator.webdriver === false && !navigator.userAgent.includes("HeadlessChrome")`},
			},
		},
	}
	webdriverResponse, err := service.ExecuteBrowserAction(ctx, webdriverEvaluateRequest)
	require.NoError(t, err)
	require.Equal(t, "true", webdriverResponse.GetResult())

	userAgentEvaluateRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_EvaluateJavascript{
				EvaluateJavascript: &workspacepb.BrowserEvaluateJavascriptAction{Expression: `navigator.userAgent`},
			},
		},
	}
	userAgentResponse, err := service.ExecuteBrowserAction(ctx, userAgentEvaluateRequest)
	require.NoError(t, err)
	require.Equal(t, defaultBrowserUserAgent, userAgentResponse.GetResult())

	// 5. Capture real PNG screenshot and verify bytes & saved file.
	screenshotRequest := &pb.CaptureBrowserScreenshotRequest{}
	screenshotResponse, err := service.CaptureBrowserScreenshot(ctx, screenshotRequest)
	require.NoError(t, err)
	require.Equal(t, "image/png", screenshotResponse.GetMimeType())
	require.Equal(t, int32(1024), screenshotResponse.GetWidth())
	require.Equal(t, int32(640), screenshotResponse.GetHeight())
	require.Greater(t, screenshotResponse.GetSizeBytes(), int32(100))
	require.Equal(t, int(screenshotResponse.GetSizeBytes()), len(screenshotResponse.GetData()))
	savedBytes, err := os.ReadFile(screenshotResponse.GetPath())
	require.NoError(t, err)
	require.Equal(t, screenshotResponse.GetData(), savedBytes)

	// 6. Trigger console error, uncaught exception, HTTP 500, and gRPC-web failure.
	triggerErrorsRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_Click{
				Click: &workspacepb.BrowserClickAction{ElementId: triggerErrorsElementID},
			},
		},
	}
	_, err = service.ExecuteBrowserAction(ctx, triggerErrorsRequest)
	require.NoError(t, err)

	waitErrorsRequest := &pb.ExecuteBrowserActionRequest{
		Action: &workspacepb.BrowserAction{
			Action: &workspacepb.BrowserAction_WaitFor{
				WaitFor: &workspacepb.BrowserWaitForAction{Selector: "#status", Text: "ErrorsTriggered"},
			},
		},
	}
	_, err = service.ExecuteBrowserAction(ctx, waitErrorsRequest)
	require.NoError(t, err)

	readLogsRequest := &pb.ReadBrowserLogsRequest{}
	logsResponse, err := service.ReadBrowserLogs(ctx, readLogsRequest)
	require.NoError(t, err)

	var foundConsoleError, foundException bool
	for _, entry := range logsResponse.GetConsoleEntries() {
		if entry.GetLevel() == "error" && strings.Contains(entry.GetText(), "boom-console-error") {
			foundConsoleError = true
		}
		if entry.GetLevel() == "exception" && strings.Contains(entry.GetText(), "uncaught-page-boom") {
			foundException = true
		}
	}
	require.True(t, foundConsoleError, "expected console error in %v", logsResponse.GetConsoleEntries())
	require.True(t, foundException, "expected uncaught exception in %v", logsResponse.GetConsoleEntries())

	var foundHTTP500, foundGRPCWebFailure bool
	for _, failed := range logsResponse.GetFailedRequests() {
		if strings.HasSuffix(failed.GetUri(), "/api/fail500") && failed.GetStatusCode() == 500 {
			foundHTTP500 = true
		}
		if strings.HasSuffix(failed.GetUri(), "/api/grpcweb") && failed.GetGrpcStatus() == "7" && failed.GetErrorText() == "permission denied" {
			foundGRPCWebFailure = true
		}
	}
	require.True(t, foundHTTP500, "expected HTTP 500 in %v", logsResponse.GetFailedRequests())
	require.True(t, foundGRPCWebFailure, "expected gRPC-web status 7 in %v", logsResponse.GetFailedRequests())
}

func extractSnapshotElementID(line string) string {
	start := strings.Index(line, "[e")
	if start < 0 {
		return ""
	}
	end := strings.IndexByte(line[start:], ']')
	if end < 0 {
		return ""
	}
	return line[start+1 : start+end]
}
