package workspace_service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/chromedp/cdproto/browser"
	"github.com/chromedp/chromedp"

	"github.com/malonaz/core/go/http/ssrf"
)

const (
	defaultChromiumIdleTimeout = 5 * time.Minute
	chromiumCancelGracePeriod  = 5 * time.Second
	chromiumRenderSettleDelay  = 250 * time.Millisecond
	defaultBrowserUserAgent    = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
)

var (
	errChromiumNotFound        = errors.New("chromium binary not found in PATH or /usr/bin/chromium")
	errTooManyBrowserTabs      = errors.New("concurrent browser tab limit reached")
	errBrowserResponseTooLarge = errors.New("rendered html exceeds maximum response size")
)

// pageRenderer renders a URL to HTML using a browser engine.
// Overridden in tests so FetchPage unit tests run hermetically without Chromium.
type pageRenderer interface {
	renderHTML(ctx context.Context, rawURL string) (renderedHTML string, finalURL string, statusCode int, err error)
}

// chromiumManager owns a single lazily started headless Chromium browser shared
// across FetchPage fallbacks and stateful browser RPCs, reaping it after idleTimeout.
type chromiumManager struct {
	mutex             sync.Mutex
	idleTimeout       time.Duration
	settleDelay       time.Duration
	blockPrivateIPs   bool
	maxConcurrentTabs int
	maxResponseBytes  int64

	browserCtx    context.Context
	browserCancel func()
	userDataDir   string
	proxy         *ssrf.Proxy
	activeCount   int
	idleTimer     *time.Timer
	generation    uint64
	onIdle        func()
	shuttingDown  bool

	// startBrowser launches the shared allocator and root browser context.
	// Defaults to startChromiumBrowser; overridden in tests for hermetic lifecycle testing.
	startBrowser func(userDataDir string, proxyURL string) (context.Context, func(), error)
}

func newChromiumManager() *chromiumManager {
	return &chromiumManager{
		idleTimeout:  defaultChromiumIdleTimeout,
		settleDelay:  chromiumRenderSettleDelay,
		startBrowser: startChromiumBrowser,
	}
}

func findChromiumBinary() (string, error) {
	if path, err := exec.LookPath("chromium"); err == nil {
		return path, nil
	}
	if info, err := os.Stat("/usr/bin/chromium"); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
		return "/usr/bin/chromium", nil
	}
	for _, candidate := range []string{"chromium-browser", "google-chrome"} {
		if path, err := exec.LookPath(candidate); err == nil {
			return path, nil
		}
	}
	return "", errChromiumNotFound
}

func startChromiumBrowser(userDataDir string, proxyURL string) (context.Context, func(), error) {
	binaryPath, err := findChromiumBinary()
	if err != nil {
		return nil, nil, err
	}
	allocatorOptions := make([]chromedp.ExecAllocatorOption, 0, len(chromedp.DefaultExecAllocatorOptions)+16)
	allocatorOptions = append(allocatorOptions, chromedp.DefaultExecAllocatorOptions[:]...)
	allocatorOptions = append(allocatorOptions,
		chromedp.ExecPath(binaryPath),
		chromedp.UserDataDir(userDataDir),
		chromedp.Flag("headless", "new"),
		chromedp.NoSandbox,
		chromedp.Flag("disable-dev-shm-usage", true),
		chromedp.DisableGPU,
		chromedp.Flag("disable-crash-reporter", true),
		chromedp.Flag("enable-automation", false),
		chromedp.Flag("disable-blink-features", "AutomationControlled"),
		chromedp.UserAgent(defaultBrowserUserAgent),
		chromedp.Flag("lang", "en-US,en"),
		chromedp.WindowSize(1280, 800),
	)
	if proxyURL != "" {
		allocatorOptions = append(allocatorOptions,
			chromedp.Flag("proxy-server", proxyURL),
			chromedp.Flag("proxy-bypass-list", "<-loopback>"),
			chromedp.Flag("disable-quic", true),
			chromedp.Flag("force-webrtc-ip-handling-policy", "disable_non_proxied_udp"),
		)
	}
	allocatorCtx, allocatorCancel := chromedp.NewExecAllocator(context.Background(), allocatorOptions...)
	browserCtx, browserCancel := chromedp.NewContext(allocatorCtx)
	// Start the browser once on browserCtx so concurrent child tabs share one process
	// and individual tab timeouts never tear down the shared browser.
	if err := chromedp.Do(browserCtx); err != nil {
		browserCancel()
		allocatorCancel()
		return nil, nil, fmt.Errorf("starting chromium browser: %w", err)
	}
	if _, err := chromedp.CallBrowser(browserCtx, browser.SetDownloadBehavior, browser.SetDownloadBehaviorParams{
		Behavior: browser.SetDownloadBehaviorBehaviorDeny,
	}); err != nil {
		browserCancel()
		allocatorCancel()
		return nil, nil, fmt.Errorf("disabling chromium downloads: %w", err)
	}
	cancel := func() {
		cancelCtx, cancelTimeout := context.WithTimeout(browserCtx, chromiumCancelGracePeriod)
		_ = chromedp.Cancel(cancelCtx)
		cancelTimeout()
		browserCancel()
		allocatorCancel()
	}
	return browserCtx, cancel, nil
}

func (m *chromiumManager) setOnIdle(callback func()) {
	m.mutex.Lock()
	m.onIdle = callback
	m.mutex.Unlock()
}

// acquire returns the shared browser context, starting Chromium lazily on first use.
// Callers must invoke release when done so idle reaping can reclaim the process.
func (m *chromiumManager) acquire(ctx context.Context) (context.Context, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	m.mutex.Lock()
	if m.shuttingDown {
		m.mutex.Unlock()
		return nil, nil, errors.New("chromium manager is shutting down")
	}
	if m.maxConcurrentTabs > 0 && m.activeCount >= m.maxConcurrentTabs {
		maxTabs := m.maxConcurrentTabs
		m.mutex.Unlock()
		return nil, nil, fmt.Errorf("%w (%d)", errTooManyBrowserTabs, maxTabs)
	}
	if m.idleTimer != nil {
		m.idleTimer.Stop()
		m.idleTimer = nil
	}

	var staleCancel func()
	var staleUserDataDir string
	var staleProxy *ssrf.Proxy
	if m.browserCtx == nil || m.browserCtx.Err() != nil {
		staleCancel = m.browserCancel
		staleUserDataDir = m.userDataDir
		staleProxy = m.proxy
		m.browserCtx = nil
		m.browserCancel = nil
		m.userDataDir = ""
		m.proxy = nil

		userDataDir, err := os.MkdirTemp("", "workspace-chromium-*")
		if err != nil {
			m.mutex.Unlock()
			cleanupChromiumResources(staleCancel, staleUserDataDir, staleProxy)
			return nil, nil, fmt.Errorf("creating chromium user-data-dir: %w", err)
		}
		var proxy *ssrf.Proxy
		var proxyURL string
		if m.blockPrivateIPs {
			proxy, err = ssrf.NewProxy(ssrf.ProxyOptions{
				BlockPrivateIPs:  true,
				MaxResponseBytes: m.maxResponseBytes,
			})
			if err != nil {
				m.mutex.Unlock()
				_ = os.RemoveAll(userDataDir)
				cleanupChromiumResources(staleCancel, staleUserDataDir, staleProxy)
				return nil, nil, fmt.Errorf("starting chromium proxy: %w", err)
			}
			proxyURL = proxy.URL()
		}
		browserCtx, browserCancel, err := m.startBrowser(userDataDir, proxyURL)
		if err != nil {
			m.mutex.Unlock()
			cleanupChromiumResources(nil, userDataDir, proxy)
			cleanupChromiumResources(staleCancel, staleUserDataDir, staleProxy)
			return nil, nil, err
		}
		m.browserCtx = browserCtx
		m.browserCancel = browserCancel
		m.userDataDir = userDataDir
		m.proxy = proxy
		m.generation++
	}

	m.activeCount++
	acquiredGeneration := m.generation
	browserCtx := m.browserCtx
	m.mutex.Unlock()

	cleanupChromiumResources(staleCancel, staleUserDataDir, staleProxy)

	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			m.release(acquiredGeneration)
		})
	}
	return browserCtx, release, nil
}

func (m *chromiumManager) release(acquiredGeneration uint64) {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	if m.activeCount > 0 {
		m.activeCount--
	}
	if m.activeCount == 0 && !m.shuttingDown && m.browserCtx != nil && m.generation == acquiredGeneration {
		generation := m.generation
		m.idleTimer = time.AfterFunc(m.idleTimeout, func() {
			m.reapIdle(generation)
		})
	}
}

func (m *chromiumManager) reapIdle(expectedGeneration uint64) {
	m.mutex.Lock()
	if m.activeCount > 0 || m.browserCtx == nil || m.generation != expectedGeneration {
		m.mutex.Unlock()
		return
	}
	browserCancel := m.browserCancel
	userDataDir := m.userDataDir
	proxy := m.proxy
	onIdle := m.onIdle
	m.browserCtx = nil
	m.browserCancel = nil
	m.userDataDir = ""
	m.proxy = nil
	m.idleTimer = nil
	m.mutex.Unlock()

	cleanupChromiumResources(browserCancel, userDataDir, proxy)
	if onIdle != nil {
		onIdle()
	}
}

func (m *chromiumManager) shutdown() {
	m.mutex.Lock()
	m.shuttingDown = true
	if m.idleTimer != nil {
		m.idleTimer.Stop()
		m.idleTimer = nil
	}
	browserCancel := m.browserCancel
	userDataDir := m.userDataDir
	proxy := m.proxy
	m.browserCtx = nil
	m.browserCancel = nil
	m.userDataDir = ""
	m.proxy = nil
	m.mutex.Unlock()

	cleanupChromiumResources(browserCancel, userDataDir, proxy)
}

func cleanupChromiumResources(cancel func(), userDataDir string, proxy *ssrf.Proxy) {
	if cancel != nil {
		cancel()
	}
	if proxy != nil {
		_ = proxy.Close()
	}
	if userDataDir != "" {
		_ = os.RemoveAll(userDataDir)
	}
}

func (m *chromiumManager) renderHTML(ctx context.Context, rawURL string) (string, string, int, error) {
	if m.blockPrivateIPs {
		parsedURL, err := url.Parse(rawURL)
		if err != nil {
			return "", "", 0, fmt.Errorf("parsing url %q: %w", rawURL, err)
		}
		if err := ssrf.ValidateHost(ctx, nil, parsedURL.Hostname()); err != nil {
			return "", "", 0, err
		}
	}

	browserCtx, release, err := m.acquire(ctx)
	if err != nil {
		return "", "", 0, err
	}
	defer release()

	tabCtx, tabCancel := chromedp.NewContext(browserCtx)
	defer tabCancel()

	var actionCtx context.Context
	var actionCancel context.CancelFunc
	if deadline, hasDeadline := ctx.Deadline(); hasDeadline {
		actionCtx, actionCancel = context.WithDeadline(tabCtx, deadline)
	} else {
		actionCtx, actionCancel = context.WithCancel(tabCtx)
	}
	defer actionCancel()
	stopPropagation := context.AfterFunc(ctx, actionCancel)
	defer stopPropagation()

	networkResponse, err := chromedp.Run(actionCtx, chromedp.NavigateResponse(rawURL))
	if err != nil {
		return "", "", 0, fmt.Errorf("navigating to %s: %w", rawURL, err)
	}

	if m.settleDelay > 0 {
		settleTimer := time.NewTimer(m.settleDelay)
		select {
		case <-actionCtx.Done():
			settleTimer.Stop()
			return "", "", 0, actionCtx.Err()
		case <-settleTimer.C:
		}
	}

	renderedHTML, err := chromedp.Run(actionCtx, chromedp.Evaluate[string](`document.documentElement.outerHTML`))
	if err != nil {
		return "", "", 0, fmt.Errorf("reading rendered html: %w", err)
	}
	if m.maxResponseBytes > 0 && int64(len(renderedHTML)) > m.maxResponseBytes {
		return "", "", 0, fmt.Errorf("%w: %d bytes exceeds limit of %d bytes", errBrowserResponseTooLarge, len(renderedHTML), m.maxResponseBytes)
	}
	finalURL, err := chromedp.Run(actionCtx, chromedp.Evaluate[string](`window.location.href`))
	if err != nil {
		return "", "", 0, fmt.Errorf("reading final url: %w", err)
	}

	statusCode := http.StatusOK
	if networkResponse != nil && networkResponse.Status > 0 {
		statusCode = int(networkResponse.Status)
	}
	if finalURL == "" && networkResponse != nil {
		finalURL = networkResponse.URL
	}
	if finalURL == "" {
		finalURL = rawURL
	}
	return renderedHTML, finalURL, statusCode, nil
}
