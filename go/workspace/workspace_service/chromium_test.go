package workspace_service

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/go/http/ssrf"
)

func TestChromiumManagerIdleReapLifecycle(t *testing.T) {
	var startCount atomic.Int32
	var cancelCount atomic.Int32
	var mutex sync.Mutex
	var createdDirectories []string

	manager := newChromiumManager()
	manager.idleTimeout = 40 * time.Millisecond
	manager.startBrowser = func(userDataDir string, _ string) (context.Context, func(), error) {
		startCount.Add(1)
		mutex.Lock()
		createdDirectories = append(createdDirectories, userDataDir)
		mutex.Unlock()
		browserCtx, browserCancel := context.WithCancel(context.Background())
		return browserCtx, func() {
			cancelCount.Add(1)
			browserCancel()
		}, nil
	}
	defer manager.shutdown()

	idleSignaled := make(chan struct{}, 2)
	manager.setOnIdle(func() {
		idleSignaled <- struct{}{}
	})

	// Lazy start: nothing started before first acquire.
	require.Equal(t, int32(0), startCount.Load())

	// Concurrent acquisitions share one browser instance.
	firstCtx, firstRelease, err := manager.acquire(context.Background())
	require.NoError(t, err)
	secondCtx, secondRelease, err := manager.acquire(context.Background())
	require.NoError(t, err)
	require.Equal(t, firstCtx, secondCtx)
	require.Equal(t, int32(1), startCount.Load())

	mutex.Lock()
	firstDirectory := createdDirectories[0]
	mutex.Unlock()
	_, statErr := os.Stat(firstDirectory)
	require.NoError(t, statErr)

	// Releasing only one handle must not trigger idle reaping.
	firstRelease()
	// Calling release twice is a no-op and must not drop activeCount to zero.
	firstRelease()
	select {
	case <-idleSignaled:
		t.Fatal("chromium reaped while second handle was still active")
	case <-time.After(80 * time.Millisecond):
	}
	require.Equal(t, int32(0), cancelCount.Load())

	// Releasing the last handle starts the idle timer and reaps after idleTimeout.
	secondRelease()
	select {
	case <-idleSignaled:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for idle reap")
	}
	require.Equal(t, int32(1), cancelCount.Load())
	require.Error(t, firstCtx.Err())
	_, statErr = os.Stat(firstDirectory)
	require.True(t, os.IsNotExist(statErr), "expected user-data-dir to be removed on idle reap")

	// Next acquire lazily starts a fresh browser with a new user-data-dir.
	thirdCtx, thirdRelease, err := manager.acquire(context.Background())
	require.NoError(t, err)
	require.NoError(t, thirdCtx.Err())
	require.Equal(t, int32(2), startCount.Load())
	thirdRelease()

	// Explicit shutdown cancels immediately and cleans up the new user-data-dir.
	manager.shutdown()
	require.Equal(t, int32(2), cancelCount.Load())
	require.Error(t, thirdCtx.Err())

	mutex.Lock()
	secondDirectory := createdDirectories[1]
	mutex.Unlock()
	_, statErr = os.Stat(secondDirectory)
	require.True(t, os.IsNotExist(statErr), "expected user-data-dir to be removed on shutdown")

	// Acquire after shutdown fails.
	_, _, err = manager.acquire(context.Background())
	require.Error(t, err)
}

func TestChromiumManagerAcquireFailures(t *testing.T) {
	t.Run("cancelled context does not start browser", func(t *testing.T) {
		started := false
		manager := newChromiumManager()
		manager.startBrowser = func(userDataDir string, _ string) (context.Context, func(), error) {
			started = true
			return context.Background(), func() {}, nil
		}
		defer manager.shutdown()

		cancelledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, err := manager.acquire(cancelledCtx)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, started)
	})

	t.Run("start error cleans up user-data-dir", func(t *testing.T) {
		var failedDirectory string
		expectedErr := errors.New("browser launch failed")
		manager := newChromiumManager()
		manager.startBrowser = func(userDataDir string, _ string) (context.Context, func(), error) {
			failedDirectory = userDataDir
			return nil, nil, expectedErr
		}
		defer manager.shutdown()

		_, _, err := manager.acquire(context.Background())
		require.ErrorIs(t, err, expectedErr)
		require.NotEmpty(t, failedDirectory)
		_, statErr := os.Stat(failedDirectory)
		require.True(t, os.IsNotExist(statErr), "expected temp user-data-dir to be cleaned up on start failure")
	})
}

func TestChromiumManagerMaxConcurrentTabs(t *testing.T) {
	manager := newChromiumManager()
	manager.maxConcurrentTabs = 2
	manager.startBrowser = func(_ string, _ string) (context.Context, func(), error) {
		browserCtx, browserCancel := context.WithCancel(context.Background())
		return browserCtx, browserCancel, nil
	}
	defer manager.shutdown()

	_, firstRelease, err := manager.acquire(context.Background())
	require.NoError(t, err)
	_, secondRelease, err := manager.acquire(context.Background())
	require.NoError(t, err)

	_, _, err = manager.acquire(context.Background())
	require.ErrorIs(t, err, errTooManyBrowserTabs)

	firstRelease()

	_, thirdRelease, err := manager.acquire(context.Background())
	require.NoError(t, err)
	secondRelease()
	thirdRelease()
}

func TestChromiumManagerProxyAndSSRFHardening(t *testing.T) {
	t.Run("starts and cleans up ssrf proxy alongside browser", func(t *testing.T) {
		upstream := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, _ *http.Request) {
			_, _ = responseWriter.Write([]byte("internal"))
		}))
		defer upstream.Close()

		var capturedProxyURL string
		manager := newChromiumManager()
		manager.blockPrivateIPs = true
		manager.maxResponseBytes = 4 << 20
		manager.startBrowser = func(_ string, proxyURL string) (context.Context, func(), error) {
			capturedProxyURL = proxyURL
			browserCtx, browserCancel := context.WithCancel(context.Background())
			return browserCtx, browserCancel, nil
		}

		_, release, err := manager.acquire(context.Background())
		require.NoError(t, err)
		require.NotEmpty(t, capturedProxyURL)

		proxyURL, err := url.Parse(capturedProxyURL)
		require.NoError(t, err)
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.Proxy = http.ProxyURL(proxyURL)
		client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
		response, err := client.Get(upstream.URL)
		require.NoError(t, err)
		response.Body.Close()
		require.Equal(t, http.StatusForbidden, response.StatusCode)

		release()
		manager.shutdown()

		// Proxy listener is closed after shutdown.
		connection, dialErr := net.DialTimeout("tcp", proxyURL.Host, time.Second)
		if connection != nil {
			_ = connection.Close()
		}
		require.Error(t, dialErr)
	})

	t.Run("does not start proxy when blockPrivateIPs is disabled", func(t *testing.T) {
		var capturedProxyURL string
		manager := newChromiumManager()
		manager.blockPrivateIPs = false
		manager.maxResponseBytes = 4 << 20
		manager.startBrowser = func(_ string, proxyURL string) (context.Context, func(), error) {
			capturedProxyURL = proxyURL
			browserCtx, browserCancel := context.WithCancel(context.Background())
			return browserCtx, browserCancel, nil
		}
		defer manager.shutdown()

		_, release, err := manager.acquire(context.Background())
		require.NoError(t, err)
		require.Empty(t, capturedProxyURL)
		release()
	})

	t.Run("renderHTML pre-validates host before starting chromium", func(t *testing.T) {
		started := false
		manager := newChromiumManager()
		manager.blockPrivateIPs = true
		manager.startBrowser = func(_ string, _ string) (context.Context, func(), error) {
			started = true
			return context.Background(), func() {}, nil
		}
		defer manager.shutdown()

		_, _, _, err := manager.renderHTML(context.Background(), "http://169.254.169.254/latest/meta-data/")
		require.ErrorIs(t, err, ssrf.ErrBlockedAddress)
		require.False(t, started)
	})
}
