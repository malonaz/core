package workspace_service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/chromedp/cdproto/accessibility"
	"github.com/chromedp/cdproto/cdp"
	"github.com/chromedp/cdproto/cdp/jsonv2"
	"github.com/chromedp/cdproto/dom"
	"github.com/chromedp/cdproto/emulation"
	"github.com/chromedp/cdproto/input"
	"github.com/chromedp/cdproto/network"
	"github.com/chromedp/cdproto/page"
	cdpruntime "github.com/chromedp/cdproto/runtime"
	"github.com/chromedp/chromedp"
	"github.com/chromedp/chromedp/kb"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/grpc/status"
)

var keyNameToRune = buildKeyNameToRune()

func buildKeyNameToRune() map[string]rune {
	nameToRune := map[string]rune{
		"esc":   '\u001b',
		"space": ' ',
	}
	for keyRune, keyInfo := range kb.Keys {
		lowerName := strings.ToLower(keyInfo.Key)
		if _, exists := nameToRune[lowerName]; !exists {
			nameToRune[lowerName] = keyRune
		}
	}
	return nameToRune
}

type chromedpBrowserDriver struct {
	chromium *chromiumManager
}

func newChromedpBrowserDriver(chromium *chromiumManager) *chromedpBrowserDriver {
	return &chromedpBrowserDriver{chromium: chromium}
}

func (d *chromedpBrowserDriver) acquire(ctx context.Context) (any, func(), error) {
	browserCtx, release, err := d.chromium.acquire(ctx)
	if err != nil {
		switch {
		case errors.Is(err, errChromiumNotFound):
			return nil, nil, status.Errorf(codes.FailedPrecondition, "chromium binary not found: %v", err).Err()
		case errors.Is(err, errChromiumShuttingDown):
			return nil, nil, status.Errorf(codes.Unavailable, "workspace is shutting down").Err()
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			return nil, nil, status.FromError(err, "acquiring chromium").Err()
		default:
			return nil, nil, status.Errorf(codes.Internal, "acquiring chromium: %v", err).Err()
		}
	}
	return browserCtx, release, nil
}

func (d *chromedpBrowserDriver) openTab(ctx context.Context, token any, events browserTabEvents) (browserTab, error) {
	browserCtx, ok := token.(context.Context)
	if !ok {
		return nil, status.Errorf(codes.Internal, "invalid chromium browser token").Err()
	}
	tab := &chromedpBrowserTab{
		events:                     events,
		requestIDToInfo:            map[network.RequestID]*trackedNetworkRequest{},
		recordedFailedRequestIDSet: map[network.RequestID]struct{}{},
	}
	tab.tabCtx, tab.tabCancel = chromedp.NewContext(browserCtx, chromedp.WithListener(tab.handleEvent))

	// Initialize target on tabCtx (never a short-lived child ctx) so the tab outlives this RPC.
	initDone := make(chan error, 1)
	go func() { initDone <- tab.initializeDomains() }()
	select {
	case err := <-initDone:
		if err != nil {
			tab.close()
			return nil, status.Errorf(codes.Internal, "starting chromium tab: %v", err).Err()
		}
	case <-ctx.Done():
		tab.close()
		return nil, status.FromError(ctx.Err(), "starting chromium tab").Err()
	}
	return tab, nil
}

type trackedNetworkRequest struct {
	uri        string
	method     string
	statusCode int32
}

type pendingNavigation struct {
	loaderID        cdp.LoaderID
	statusCode      int32
	loadedLoaderSet map[cdp.LoaderID]struct{}
	done            chan struct{}
	doneOnce        sync.Once
}

func (p *pendingNavigation) markDone() {
	p.doneOnce.Do(func() { close(p.done) })
}

type chromedpBrowserTab struct {
	tabCtx      context.Context
	tabCancel   context.CancelFunc
	mainFrameID cdp.FrameID
	events      browserTabEvents

	eventMutex                 sync.Mutex
	requestIDToInfo            map[network.RequestID]*trackedNetworkRequest
	recordedFailedRequestIDSet map[network.RequestID]struct{}
	navigation                 *pendingNavigation
}

func (t *chromedpBrowserTab) initializeDomains() error {
	if _, err := chromedp.Call(t.tabCtx, page.Enable, page.EnableParams{}); err != nil {
		return err
	}
	if _, err := chromedp.Call(t.tabCtx, page.SetLifecycleEventsEnabled, page.SetLifecycleEventsEnabledParams{Enabled: true}); err != nil {
		return err
	}
	if _, err := chromedp.Call(t.tabCtx, network.Enable, network.EnableParams{}); err != nil {
		return err
	}
	if _, err := chromedp.Call(t.tabCtx, cdpruntime.Enable, cdp.Empty{}); err != nil {
		return err
	}
	if _, err := chromedp.Call(t.tabCtx, dom.Enable, dom.EnableParams{}); err != nil {
		return err
	}
	if _, err := chromedp.Call(t.tabCtx, accessibility.Enable, cdp.Empty{}); err != nil {
		return err
	}
	frameTree, err := chromedp.Call(t.tabCtx, page.GetFrameTree, cdp.Empty{})
	if err != nil {
		return err
	}
	if frameTree.FrameTree != nil && frameTree.FrameTree.Frame != nil {
		t.eventMutex.Lock()
		t.mainFrameID = frameTree.FrameTree.Frame.ID
		t.eventMutex.Unlock()
	}
	return nil
}

func (t *chromedpBrowserTab) callContext(rpcCtx context.Context, fallbackTimeout time.Duration) (context.Context, context.CancelFunc) {
	var (
		callCtx context.Context
		cancel  context.CancelFunc
	)
	if deadline, hasDeadline := rpcCtx.Deadline(); hasDeadline {
		callCtx, cancel = context.WithDeadline(t.tabCtx, deadline)
	} else {
		callCtx, cancel = context.WithTimeout(t.tabCtx, fallbackTimeout)
	}
	stop := context.AfterFunc(rpcCtx, cancel)
	return callCtx, func() {
		stop()
		cancel()
	}
}

func (t *chromedpBrowserTab) close() {
	if t.tabCancel != nil {
		t.tabCancel()
	}
}

func (t *chromedpBrowserTab) handleEvent(rawEvent any) {
	switch event := rawEvent.(type) {
	case *cdpruntime.EventConsoleAPICalled:
		if t.events.onConsoleEntry == nil {
			return
		}
		var scriptURI string
		var lineNumber int32
		if event.StackTrace != nil && len(event.StackTrace.CallFrames) > 0 {
			topFrame := event.StackTrace.CallFrames[0]
			scriptURI = topFrame.URL
			lineNumber = int32(topFrame.LineNumber + 1)
		}
		t.events.onConsoleEntry(&workspacepb.BrowserConsoleEntry{
			Level:      string(event.Type),
			Text:       formatConsoleArguments(event.Args),
			Uri:        scriptURI,
			LineNumber: lineNumber,
			CreateTime: cdpTimestampToProto(event.Timestamp),
		})

	case *cdpruntime.EventExceptionThrown:
		if t.events.onConsoleEntry == nil || event.ExceptionDetails == nil {
			return
		}
		details := event.ExceptionDetails
		text := formatExceptionMessage(details)
		if stack := formatStackTrace(details.StackTrace); stack != "" {
			text = text + "\n" + stack
		}
		t.events.onConsoleEntry(&workspacepb.BrowserConsoleEntry{
			Level:      "exception",
			Text:       text,
			Uri:        details.URL,
			LineNumber: int32(details.LineNumber + 1),
			CreateTime: cdpTimestampToProto(event.Timestamp),
		})

	case *network.EventRequestWillBeSent:
		t.eventMutex.Lock()
		if len(t.requestIDToInfo) >= maxTrackedNetworkRequests {
			t.requestIDToInfo = map[network.RequestID]*trackedNetworkRequest{}
			t.recordedFailedRequestIDSet = map[network.RequestID]struct{}{}
		}
		tracked := &trackedNetworkRequest{}
		if event.Request != nil {
			tracked.uri = event.Request.URL
			tracked.method = event.Request.Method
		}
		t.requestIDToInfo[event.RequestID] = tracked
		t.eventMutex.Unlock()

	case *network.EventResponseReceived:
		if event.Response == nil {
			return
		}
		t.eventMutex.Lock()
		if t.navigation != nil && event.Type == network.ResourceTypeDocument && (t.mainFrameID == "" || event.FrameID == t.mainFrameID) {
			t.navigation.statusCode = int32(event.Response.Status)
		}
		tracked := t.trackedRequestLocked(event.RequestID)
		tracked.uri = event.Response.URL
		tracked.statusCode = int32(event.Response.Status)
		grpcStatus := headerValue(event.Response.Headers, "grpc-status")
		var failed *workspacepb.BrowserFailedRequest
		if event.Response.Status >= 400 || (grpcStatus != "" && grpcStatus != "0") {
			errorText := ""
			if grpcStatus != "" && grpcStatus != "0" {
				errorText = decodeGRPCMessage(headerValue(event.Response.Headers, "grpc-message"))
			}
			failed = t.recordFailureOnceLocked(event.RequestID, tracked.statusCode, errorText, grpcStatus)
		}
		t.eventMutex.Unlock()
		if failed != nil && t.events.onFailedRequest != nil {
			t.events.onFailedRequest(failed)
		}

	case *network.EventResponseReceivedExtraInfo:
		grpcStatus := headerValue(event.Headers, "grpc-status")
		if grpcStatus == "" || grpcStatus == "0" {
			return
		}
		t.eventMutex.Lock()
		failed := t.recordFailureOnceLocked(
			event.RequestID,
			int32(event.StatusCode),
			decodeGRPCMessage(headerValue(event.Headers, "grpc-message")),
			grpcStatus,
		)
		t.eventMutex.Unlock()
		if failed != nil && t.events.onFailedRequest != nil {
			t.events.onFailedRequest(failed)
		}

	case *network.EventLoadingFailed:
		if event.Canceled && event.BlockedReason == "" && event.CorsErrorStatus == nil {
			return
		}
		t.eventMutex.Lock()
		failed := t.recordFailureOnceLocked(event.RequestID, 0, event.ErrorText, "")
		t.eventMutex.Unlock()
		if failed != nil && t.events.onFailedRequest != nil {
			t.events.onFailedRequest(failed)
		}

	case *page.EventLifecycleEvent:
		if event.Name != "load" {
			return
		}
		t.eventMutex.Lock()
		if navigation := t.navigation; navigation != nil && (t.mainFrameID == "" || event.FrameID == t.mainFrameID) {
			if navigation.loaderID != "" {
				if event.LoaderID == navigation.loaderID {
					navigation.markDone()
				}
			} else {
				navigation.loadedLoaderSet[event.LoaderID] = struct{}{}
			}
		}
		t.eventMutex.Unlock()
	}
}

func (t *chromedpBrowserTab) trackedRequestLocked(requestID network.RequestID) *trackedNetworkRequest {
	tracked := t.requestIDToInfo[requestID]
	if tracked == nil {
		tracked = &trackedNetworkRequest{}
		t.requestIDToInfo[requestID] = tracked
	}
	return tracked
}

func (t *chromedpBrowserTab) recordFailureOnceLocked(requestID network.RequestID, fallbackStatusCode int32, errorText string, grpcStatus string) *workspacepb.BrowserFailedRequest {
	if _, alreadyRecorded := t.recordedFailedRequestIDSet[requestID]; alreadyRecorded {
		return nil
	}
	t.recordedFailedRequestIDSet[requestID] = struct{}{}
	tracked := t.trackedRequestLocked(requestID)
	statusCode := tracked.statusCode
	if statusCode == 0 {
		statusCode = fallbackStatusCode
	}
	return &workspacepb.BrowserFailedRequest{
		Uri:        tracked.uri,
		Method:     tracked.method,
		StatusCode: statusCode,
		ErrorText:  errorText,
		GrpcStatus: grpcStatus,
		CreateTime: timestamppb.Now(),
	}
}

func (t *chromedpBrowserTab) navigate(ctx context.Context, targetURI string, width int32, height int32) (browserNavigateResult, error) {
	callCtx, cancel := t.callContext(ctx, defaultNavigateTimeout)
	defer cancel()

	emulationParams := emulation.SetDeviceMetricsOverrideParams{
		Width:             int64(width),
		Height:            int64(height),
		DeviceScaleFactor: 1,
	}
	if _, err := chromedp.Call(callCtx, emulation.SetDeviceMetricsOverride, emulationParams); err != nil {
		return browserNavigateResult{}, mapCDPError(ctx, callCtx, err, "setting viewport")
	}

	navigation := &pendingNavigation{
		loadedLoaderSet: map[cdp.LoaderID]struct{}{},
		done:            make(chan struct{}),
	}
	t.eventMutex.Lock()
	t.requestIDToInfo = map[network.RequestID]*trackedNetworkRequest{}
	t.recordedFailedRequestIDSet = map[network.RequestID]struct{}{}
	t.navigation = navigation
	t.eventMutex.Unlock()
	defer func() {
		t.eventMutex.Lock()
		if t.navigation == navigation {
			t.navigation = nil
		}
		t.eventMutex.Unlock()
	}()

	navigateResult, err := chromedp.Call(callCtx, page.Navigate, page.NavigateParams{URL: targetURI})
	if err != nil {
		return browserNavigateResult{}, mapCDPError(ctx, callCtx, err, "navigating to "+targetURI)
	}
	if navigateResult.ErrorText != "" {
		return browserNavigateResult{}, status.Errorf(codes.Unavailable, "navigating to %s: %s", targetURI, navigateResult.ErrorText).Err()
	}

	if navigateResult.LoaderID != "" {
		t.eventMutex.Lock()
		if t.mainFrameID == "" && navigateResult.FrameID != "" {
			t.mainFrameID = navigateResult.FrameID
		}
		navigation.loaderID = navigateResult.LoaderID
		if _, loaded := navigation.loadedLoaderSet[navigateResult.LoaderID]; loaded {
			navigation.markDone()
		}
		t.eventMutex.Unlock()

		select {
		case <-navigation.done:
		case <-callCtx.Done():
			return browserNavigateResult{}, mapCDPError(ctx, callCtx, callCtx.Err(), "waiting for load")
		}
	}

	t.eventMutex.Lock()
	statusCode := navigation.statusCode
	t.eventMutex.Unlock()

	finalURI, title, err := t.locationAndTitleWithCallCtx(ctx, callCtx)
	if err != nil {
		return browserNavigateResult{}, err
	}
	return browserNavigateResult{finalURI: finalURI, statusCode: statusCode, title: title}, nil
}

func (t *chromedpBrowserTab) accessibilityTree(ctx context.Context) ([]*accessibility.Node, error) {
	callCtx, cancel := t.callContext(ctx, defaultSnapshotTimeout)
	defer cancel()

	treeResult, err := chromedp.Call(callCtx, accessibility.GetFullAXTree, accessibility.GetFullAXTreeParams{})
	if err != nil {
		return nil, mapCDPError(ctx, callCtx, err, "fetching accessibility tree")
	}
	return treeResult.Nodes, nil
}

func (t *chromedpBrowserTab) locationAndTitle(ctx context.Context) (string, string, error) {
	callCtx, cancel := t.callContext(ctx, defaultSnapshotTimeout)
	defer cancel()
	return t.locationAndTitleWithCallCtx(ctx, callCtx)
}

func (t *chromedpBrowserTab) locationAndTitleWithCallCtx(rpcCtx context.Context, callCtx context.Context) (string, string, error) {
	evaluateResult, err := chromedp.Call(callCtx, cdpruntime.Evaluate, cdpruntime.EvaluateParams{
		Expression:    `({ uri: window.location.href, title: document.title })`,
		ReturnByValue: boolPtr(true),
	})
	if err != nil {
		return "", "", mapCDPError(rpcCtx, callCtx, err, "reading page location and title")
	}
	if evaluateResult.ExceptionDetails != nil {
		return "", "", status.Errorf(codes.Internal, "reading page location and title: %s", formatExceptionMessage(evaluateResult.ExceptionDetails)).Err()
	}
	var metadata struct {
		URI   string `json:"uri"`
		Title string `json:"title"`
	}
	if evaluateResult.Result != nil && len(evaluateResult.Result.Value) > 0 {
		if err := json.Unmarshal(evaluateResult.Result.Value, &metadata); err != nil {
			return "", "", status.Errorf(codes.Internal, "decoding page metadata: %v", err).Err()
		}
	}
	return metadata.URI, metadata.Title, nil
}

func (t *chromedpBrowserTab) resolveObjectID(rpcCtx context.Context, callCtx context.Context, target browserTarget) (cdpruntime.RemoteObjectID, error) {
	if target.backendNodeID != 0 {
		resolveResult, err := chromedp.Call(callCtx, dom.ResolveNode, dom.ResolveNodeParams{BackendNodeID: target.backendNodeID})
		if err != nil {
			if callCtx.Err() == nil {
				return "", status.Errorf(codes.NotFound, "element_id no longer exists in DOM; call SnapshotBrowser to refresh element IDs: %v", err).Err()
			}
			return "", mapCDPError(rpcCtx, callCtx, err, "resolving element_id")
		}
		if resolveResult.Object == nil || resolveResult.Object.ObjectID == "" {
			return "", status.Errorf(codes.NotFound, "element_id could not be resolved to a DOM node").Err()
		}
		return resolveResult.Object.ObjectID, nil
	}

	encodedSelector, _ := json.Marshal(target.selector)
	evaluateResult, err := chromedp.Call(callCtx, cdpruntime.Evaluate, cdpruntime.EvaluateParams{
		Expression: fmt.Sprintf("document.querySelector(%s)", string(encodedSelector)),
	})
	if err != nil {
		return "", mapCDPError(rpcCtx, callCtx, err, "querying selector "+target.selector)
	}
	if evaluateResult.ExceptionDetails != nil {
		return "", status.Errorf(codes.InvalidArgument, "invalid CSS selector %q: %s", target.selector, formatExceptionMessage(evaluateResult.ExceptionDetails)).Err()
	}
	if evaluateResult.Result == nil || evaluateResult.Result.ObjectID == "" || evaluateResult.Result.Subtype == cdpruntime.RemoteObjectSubtypeNull {
		return "", status.Errorf(codes.NotFound, "no element matches selector %q", target.selector).Err()
	}
	return evaluateResult.Result.ObjectID, nil
}

func (t *chromedpBrowserTab) callOnObject(rpcCtx context.Context, callCtx context.Context, objectID cdpruntime.RemoteObjectID, declaration string, operation string, arguments ...any) (*cdpruntime.RemoteObject, error) {
	callArguments := make([]*cdpruntime.CallArgument, 0, len(arguments))
	for _, argument := range arguments {
		callArguments = append(callArguments, &cdpruntime.CallArgument{Value: mustJSONValue(argument)})
	}
	callResult, err := chromedp.Call(callCtx, cdpruntime.CallFunctionOn, cdpruntime.CallFunctionOnParams{
		ObjectID:            objectID,
		FunctionDeclaration: declaration,
		Arguments:           callArguments,
		ReturnByValue:       boolPtr(true),
		UserGesture:         boolPtr(true),
	})
	if err != nil {
		return nil, mapCDPError(rpcCtx, callCtx, err, operation)
	}
	if callResult.ExceptionDetails != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "%s: %s", operation, formatExceptionMessage(callResult.ExceptionDetails)).Err()
	}
	return callResult.Result, nil
}

func (t *chromedpBrowserTab) click(ctx context.Context, target browserTarget) error {
	callCtx, cancel := t.callContext(ctx, defaultActionTimeout)
	defer cancel()

	objectID, err := t.resolveObjectID(ctx, callCtx, target)
	if err != nil {
		return err
	}
	_, _ = chromedp.Call(callCtx, dom.ScrollIntoViewIfNeeded, dom.ScrollIntoViewIfNeededParams{ObjectID: objectID})

	boxObject, err := t.callOnObject(ctx, callCtx, objectID, `function() {
		this.scrollIntoView({ block: 'center', inline: 'center' });
		const rect = this.getBoundingClientRect();
		return { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2, width: rect.width, height: rect.height };
	}`, "locating element to click")
	if err != nil {
		return err
	}

	var box struct {
		X, Y, Width, Height float64
	}
	if boxObject != nil && len(boxObject.Value) > 0 {
		_ = json.Unmarshal(boxObject.Value, &box)
	}
	if box.Width > 0 && box.Height > 0 {
		for _, mouseParams := range []input.DispatchMouseEventParams{
			{Type: input.DispatchMouseEventTypeMouseMoved, X: box.X, Y: box.Y},
			{Type: input.DispatchMouseEventTypeMousePressed, X: box.X, Y: box.Y, Button: input.MouseButtonLeft, Buttons: 1, ClickCount: 1},
			{Type: input.DispatchMouseEventTypeMouseReleased, X: box.X, Y: box.Y, Button: input.MouseButtonLeft, Buttons: 0, ClickCount: 1},
		} {
			if _, err := chromedp.Call(callCtx, input.DispatchMouseEvent, mouseParams); err != nil {
				return mapCDPError(ctx, callCtx, err, "dispatching mouse click")
			}
		}
		return nil
	}

	_, err = t.callOnObject(ctx, callCtx, objectID, `function() { this.click(); }`, "clicking element")
	return err
}

func (t *chromedpBrowserTab) typeText(ctx context.Context, target browserTarget, text string, clear bool, submit bool) error {
	callCtx, cancel := t.callContext(ctx, defaultActionTimeout)
	defer cancel()

	objectID, err := t.resolveObjectID(ctx, callCtx, target)
	if err != nil {
		return err
	}
	_, _ = chromedp.Call(callCtx, dom.ScrollIntoViewIfNeeded, dom.ScrollIntoViewIfNeededParams{ObjectID: objectID})

	_, err = t.callOnObject(ctx, callCtx, objectID, `function(shouldClear) {
		this.scrollIntoView({ block: 'center', inline: 'center' });
		this.focus();
		if (shouldClear) {
			if (typeof this.select === 'function') {
				this.select();
			} else if (this.isContentEditable) {
				const range = document.createRange();
				range.selectNodeContents(this);
				const selection = window.getSelection();
				selection.removeAllRanges();
				selection.addRange(range);
			}
		}
	}`, "focusing input element", clear)
	if err != nil {
		return err
	}
	if clear {
		if err := t.dispatchKey(ctx, callCtx, "Backspace"); err != nil {
			return err
		}
	}
	if text != "" {
		if _, err := chromedp.Call(callCtx, input.InsertText, input.InsertTextParams{Text: text}); err != nil {
			return mapCDPError(ctx, callCtx, err, "inserting text")
		}
	}
	if submit {
		return t.dispatchKey(ctx, callCtx, "Enter")
	}
	return nil
}

func (t *chromedpBrowserTab) pressKey(ctx context.Context, key string, target *browserTarget) error {
	callCtx, cancel := t.callContext(ctx, defaultActionTimeout)
	defer cancel()

	if target != nil {
		objectID, err := t.resolveObjectID(ctx, callCtx, *target)
		if err != nil {
			return err
		}
		if _, err := t.callOnObject(ctx, callCtx, objectID, `function() { this.focus(); }`, "focusing element"); err != nil {
			return err
		}
	}
	return t.dispatchKey(ctx, callCtx, key)
}

func (t *chromedpBrowserTab) waitFor(ctx context.Context, target *browserTarget, text string) error {
	callCtx, cancel := t.callContext(ctx, defaultActionTimeout)
	defer cancel()

	ticker := time.NewTicker(waitForPollInterval)
	defer ticker.Stop()
	for {
		matched, err := t.checkWaitCondition(ctx, callCtx, target, text)
		if err != nil {
			return err
		}
		if matched {
			return nil
		}
		select {
		case <-callCtx.Done():
			return mapCDPError(ctx, callCtx, callCtx.Err(), "waiting for condition")
		case <-ticker.C:
		}
	}
}

func (t *chromedpBrowserTab) checkWaitCondition(rpcCtx context.Context, callCtx context.Context, target *browserTarget, text string) (bool, error) {
	if target != nil && target.backendNodeID != 0 {
		resolveResult, err := chromedp.Call(callCtx, dom.ResolveNode, dom.ResolveNodeParams{BackendNodeID: target.backendNodeID})
		if err != nil || resolveResult.Object == nil || resolveResult.Object.ObjectID == "" {
			return false, nil
		}
		callResult, err := t.callOnObject(rpcCtx, callCtx, resolveResult.Object.ObjectID, `function(expectedText) {
			if (!this.isConnected) return false;
			if (!expectedText) return true;
			return (this.innerText || this.textContent || '').includes(expectedText);
		}`, "checking wait_for element_id", text)
		if err != nil {
			if callCtx.Err() != nil {
				return false, err
			}
			return false, nil
		}
		return remoteObjectBool(callResult), nil
	}

	encodedText, _ := json.Marshal(text)
	expression := fmt.Sprintf(`Boolean(document.body && (document.body.innerText || document.body.textContent || '').includes(%s))`, string(encodedText))
	if target != nil && target.selector != "" {
		encodedSelector, _ := json.Marshal(target.selector)
		expression = fmt.Sprintf(`(() => {
			const element = document.querySelector(%s);
			if (!element) return false;
			const expectedText = %s;
			return !expectedText || (element.innerText || element.textContent || '').includes(expectedText);
		})()`, string(encodedSelector), string(encodedText))
	}

	evaluateResult, err := chromedp.Call(callCtx, cdpruntime.Evaluate, cdpruntime.EvaluateParams{
		Expression:    expression,
		ReturnByValue: boolPtr(true),
	})
	if err != nil {
		if callCtx.Err() != nil {
			return false, mapCDPError(rpcCtx, callCtx, err, "checking wait_for condition")
		}
		return false, nil
	}
	if evaluateResult.ExceptionDetails != nil {
		return false, status.Errorf(codes.InvalidArgument, "wait_for evaluation failed: %s", formatExceptionMessage(evaluateResult.ExceptionDetails)).Err()
	}
	return remoteObjectBool(evaluateResult.Result), nil
}

func (t *chromedpBrowserTab) evaluateJavascript(ctx context.Context, expression string) (string, error) {
	callCtx, cancel := t.callContext(ctx, defaultActionTimeout)
	defer cancel()

	evaluateResult, err := chromedp.Call(callCtx, cdpruntime.Evaluate, cdpruntime.EvaluateParams{
		Expression:    expression,
		ReturnByValue: boolPtr(true),
		AwaitPromise:  boolPtr(true),
		UserGesture:   boolPtr(true),
	})
	if err != nil {
		return "", mapCDPError(ctx, callCtx, err, "evaluating JavaScript")
	}
	if evaluateResult.ExceptionDetails != nil {
		return "", status.Errorf(codes.FailedPrecondition, "JavaScript exception: %s", formatExceptionMessage(evaluateResult.ExceptionDetails)).Err()
	}
	return formatRemoteObject(evaluateResult.Result), nil
}

func (t *chromedpBrowserTab) setCookie(ctx context.Context, cookie *workspacepb.BrowserSetCookieAction) error {
	callCtx, cancel := t.callContext(ctx, defaultActionTimeout)
	defer cancel()

	cookieParams := network.SetCookieParams{
		Name:   cookie.GetName(),
		Value:  cookie.GetValue(),
		URL:    cookie.GetUri(),
		Domain: cookie.GetDomain(),
		Path:   cookie.GetPath(),
	}
	if cookie.GetHttpOnly() {
		cookieParams.HTTPOnly = boolPtr(true)
	}
	if cookie.GetSecure() {
		cookieParams.Secure = boolPtr(true)
	}
	if _, err := chromedp.Call(callCtx, network.SetCookie, cookieParams); err != nil {
		return mapCDPError(ctx, callCtx, err, "setting cookie "+cookie.GetName())
	}
	return nil
}

func (t *chromedpBrowserTab) captureScreenshot(ctx context.Context, format page.CaptureScreenshotFormat, quality int64, fullPage bool) ([]byte, error) {
	callCtx, cancel := t.callContext(ctx, defaultScreenshotTimeout)
	defer cancel()

	screenshotParams := page.CaptureScreenshotParams{
		Format:      format,
		FromSurface: boolPtr(true),
	}
	if format == page.CaptureScreenshotFormatJpeg && quality > 0 {
		screenshotParams.Quality = &quality
	}
	if fullPage {
		metrics, err := chromedp.Call(callCtx, page.GetLayoutMetrics, cdp.Empty{})
		if err != nil {
			return nil, mapCDPError(ctx, callCtx, err, "reading page layout metrics")
		}
		if metrics.CSSContentSize != nil && metrics.CSSContentSize.Width > 0 && metrics.CSSContentSize.Height > 0 {
			screenshotParams.Clip = &page.Viewport{
				Width:  metrics.CSSContentSize.Width,
				Height: metrics.CSSContentSize.Height,
				Scale:  1,
			}
			screenshotParams.CaptureBeyondViewport = boolPtr(true)
		}
	}

	screenshotResult, err := chromedp.Call(callCtx, page.CaptureScreenshot, screenshotParams)
	if err != nil {
		return nil, mapCDPError(ctx, callCtx, err, "capturing screenshot")
	}
	return screenshotResult.Data, nil
}

func (t *chromedpBrowserTab) dispatchKey(rpcCtx context.Context, callCtx context.Context, rawKey string) error {
	var modifiers int64
	parts := strings.Split(rawKey, "+")
	mainKey := parts[len(parts)-1]
	for _, modifierPart := range parts[:len(parts)-1] {
		switch strings.ToLower(strings.TrimSpace(modifierPart)) {
		case "alt":
			modifiers |= 1
		case "control", "ctrl":
			modifiers |= 2
		case "meta", "cmd", "command":
			modifiers |= 4
		case "shift":
			modifiers |= 8
		}
	}

	keyRune, found := keyNameToRune[strings.ToLower(mainKey)]
	if !found {
		if runes := []rune(mainKey); len(runes) == 1 {
			keyRune, found = runes[0], true
		}
	}
	if found {
		for _, eventParams := range kb.Encode(keyRune) {
			paramsCopy := *eventParams
			paramsCopy.Modifiers |= modifiers
			if modifiers != 0 {
				paramsCopy.Text = ""
				paramsCopy.UnmodifiedText = ""
			}
			if _, err := chromedp.Call(callCtx, input.DispatchKeyEvent, paramsCopy); err != nil {
				return mapCDPError(rpcCtx, callCtx, err, "dispatching key "+rawKey)
			}
		}
		return nil
	}

	for _, eventType := range []input.DispatchKeyEventType{input.DispatchKeyEventTypeKeyDown, input.DispatchKeyEventTypeKeyUp} {
		keyEvent := input.DispatchKeyEventParams{Type: eventType, Modifiers: modifiers, Key: mainKey}
		if _, err := chromedp.Call(callCtx, input.DispatchKeyEvent, keyEvent); err != nil {
			return mapCDPError(rpcCtx, callCtx, err, "dispatching key "+rawKey)
		}
	}
	return nil
}

func mapCDPError(rpcCtx context.Context, callCtx context.Context, err error, operation string) error {
	if rpcCtx.Err() != nil {
		return status.FromError(rpcCtx.Err(), "%s", operation).Err()
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(callCtx.Err(), context.DeadlineExceeded) {
		return status.Errorf(codes.DeadlineExceeded, "%s timed out", operation).Err()
	}
	return status.Errorf(codes.Internal, "%s: %v", operation, err).Err()
}

func boolPtr(value bool) *bool { return &value }

func mustJSONValue(value any) jsonv2.Value {
	encoded, _ := json.Marshal(value)
	return jsonv2.Value(encoded)
}

func remoteObjectBool(object *cdpruntime.RemoteObject) bool {
	if object == nil || len(object.Value) == 0 {
		return false
	}
	var result bool
	return json.Unmarshal(object.Value, &result) == nil && result
}

func formatConsoleArguments(arguments []*cdpruntime.RemoteObject) string {
	parts := make([]string, 0, len(arguments))
	for _, argument := range arguments {
		parts = append(parts, formatRemoteObject(argument))
	}
	return strings.Join(parts, " ")
}

func formatRemoteObject(object *cdpruntime.RemoteObject) string {
	if object == nil || object.Type == cdpruntime.RemoteObjectTypeUndefined {
		return ""
	}
	if len(object.Value) > 0 {
		var stringValue string
		if err := json.Unmarshal(object.Value, &stringValue); err == nil {
			return stringValue
		}
		return string(object.Value)
	}
	if object.UnserializableValue != "" {
		return string(object.UnserializableValue)
	}
	if object.Description != "" {
		return object.Description
	}
	return string(object.Type)
}

func formatExceptionMessage(details *cdpruntime.ExceptionDetails) string {
	if details == nil {
		return ""
	}
	if details.Exception != nil && details.Exception.Description != "" {
		return details.Exception.Description
	}
	return details.Text
}

func formatStackTrace(stackTrace *cdpruntime.StackTrace) string {
	if stackTrace == nil || len(stackTrace.CallFrames) == 0 {
		return ""
	}
	lines := make([]string, 0, len(stackTrace.CallFrames))
	for _, frame := range stackTrace.CallFrames {
		functionName := frame.FunctionName
		if functionName == "" {
			functionName = "<anonymous>"
		}
		lines = append(lines, fmt.Sprintf("at %s (%s:%d:%d)", functionName, frame.URL, frame.LineNumber+1, frame.ColumnNumber+1))
	}
	return strings.Join(lines, "\n")
}

func cdpTimestampToProto(timestamp cdpruntime.Timestamp) *timestamppb.Timestamp {
	if millis := timestamp.Float64(); millis > 0 {
		return timestamppb.New(time.UnixMilli(int64(millis)).UTC())
	}
	return timestamppb.Now()
}

func headerValue(headers network.Headers, targetName string) string {
	for headerName, rawValue := range headers {
		if strings.EqualFold(headerName, targetName) {
			switch typed := rawValue.(type) {
			case string:
				return strings.TrimSpace(typed)
			case float64:
				return strconv.FormatInt(int64(typed), 10)
			default:
				return strings.TrimSpace(fmt.Sprint(typed))
			}
		}
	}
	return ""
}

func decodeGRPCMessage(rawMessage string) string {
	if decoded, err := url.PathUnescape(rawMessage); err == nil {
		return decoded
	}
	return rawMessage
}
