package workspace_service

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestChromiumManagerIdleReapLifecycle(t *testing.T) {
	var startCount atomic.Int32
	var cancelCount atomic.Int32
	var mutex sync.Mutex
	var createdDirectories []string

	manager := newChromiumManager()
	manager.idleTimeout = 40 * time.Millisecond
	manager.startBrowser = func(userDataDir string) (context.Context, func(), error) {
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
		manager.startBrowser = func(userDataDir string) (context.Context, func(), error) {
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
		manager.startBrowser = func(userDataDir string) (context.Context, func(), error) {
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
