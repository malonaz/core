package workspace_gateway_service

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/malonaz/core/go/health"
	corehttp "github.com/malonaz/core/go/http"
	"github.com/malonaz/core/go/workspace/pod"
)

func newPreviewTestService(t *testing.T, now func() time.Time) (*Service, *fake.Clientset) {
	t.Helper()
	clientset := fake.NewClientset()
	service, err := New(&Opts{Namespace: testNamespace}, nil, nil, nil, nil)
	require.NoError(t, err)
	service.pods = pod.NewPods(clientset, testNamespace)
	service.now = now
	return service, clientset
}

func newPreviewMux(service *Service) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/", service.handlePreviewProxy)
	return mux
}

func readyPreviewPod(workspaceName string, podIP string) *corev1.Pod {
	workspacePod := readyPod(workspaceName)
	workspacePod.UID = types.UID("uid-" + pod.Name(workspaceName))
	workspacePod.Labels = map[string]string{pod.LabelName: "workspace"}
	workspacePod.Annotations = map[string]string{pod.AnnotationWorkspace: workspaceName}
	workspacePod.Status.PodIP = podIP
	return workspacePod
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	return port
}

func TestPreviewRegisterRoutes(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	upstream := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, _ *http.Request) {
		responseWriter.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(responseWriter, "served via corehttp")
	}))
	defer upstream.Close()
	upstreamHost, upstreamPortText, err := net.SplitHostPort(upstream.Listener.Addr().String())
	require.NoError(t, err)

	service, clientset := newPreviewTestService(t, func() time.Time { return now })
	_, err = clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPreviewPod(testWorkspace, upstreamHost), metav1.CreateOptions{})
	require.NoError(t, err)

	serverPort := freeTCPPort(t)
	server := corehttp.NewServer(&corehttp.Opts{
		Port:   serverPort,
		Health: &health.GRPCOpts{},
	}, nil, "workspace-gateway-preview", func(httpServer *corehttp.Server) {
		service.RegisterRoutes(httpServer)
	})
	require.NoError(t, server.Listen(ctx))
	go func() { _ = server.Serve(ctx) }()
	defer func() { _ = server.Stop() }()

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/ping", serverPort), nil)
	require.NoError(t, err)
	request.Host = fmt.Sprintf("%s-agent-1.ws.internal", upstreamPortText)

	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Equal(t, "served via corehttp", string(body))
}

func TestPreviewHostParsingAndBlockedPorts(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	service, _ := newPreviewTestService(t, func() time.Time { return now })
	mux := newPreviewMux(service)

	// Invalid hosts and malformed workspace IDs return 400.
	for _, invalidHost := range []string{
		"",
		"nodomain",
		"5175.ws.internal",
		"abc-ws1.ws.internal",
		"0-ws1.ws.internal",
		"70000-ws1.ws.internal",
		"5175-.ws.internal",
		"-ws1.ws.internal",
		"5175--leading.ws.internal",
		"5175-trailing-.ws.internal",
		"5175-bad_underscore.ws.internal",
	} {
		request := httptest.NewRequest(http.MethodGet, "https://placeholder/", nil)
		request.Host = invalidHost
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, request)
		require.Equal(t, http.StatusBadRequest, recorder.Code, "host=%q", invalidHost)
	}

	// Blocked workspace-server ports return 403.
	for _, blockedPort := range []int32{4040, 9090, 13434} {
		blockedHost := fmt.Sprintf("%d-agent-1.ws.internal", blockedPort)
		request := httptest.NewRequest(http.MethodGet, "https://"+blockedHost+"/", nil)
		request.Host = blockedHost
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, request)
		require.Equal(t, http.StatusForbidden, recorder.Code)
	}

	// Unconfigured pod store returns 503.
	service.pods = nil
	request := httptest.NewRequest(http.MethodGet, "https://5175-agent-1.ws.internal/", nil)
	request.Host = "5175-agent-1.ws.internal"
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusServiceUnavailable, recorder.Code)
}

func TestPreviewDirectHTTPProxyTouchThrottlingAndFailures(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	type forwardedRequest struct {
		Host           string
		Origin         string
		Forwarded      string
		XForwardedHost []string
	}
	var seenRequest forwardedRequest
	upstream := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, request *http.Request) {
		seenRequest = forwardedRequest{
			Host:           request.Host,
			Origin:         request.Header.Get("Origin"),
			Forwarded:      request.Header.Get("Forwarded"),
			XForwardedHost: request.Header.Values("X-Forwarded-Host"),
		}
		responseWriter.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(responseWriter, "hello from pod")
	}))
	defer upstream.Close()

	upstreamHost, upstreamPortText, err := net.SplitHostPort(upstream.Listener.Addr().String())
	require.NoError(t, err)
	upstreamPort, err := strconv.Atoi(upstreamPortText)
	require.NoError(t, err)

	previewHostByWorkspaceID := fmt.Sprintf("%d-agent-1.ws.internal", upstreamPort)
	previewHostByPodName := fmt.Sprintf("%d-%s.ws.internal", upstreamPort, pod.Name(testWorkspace))

	service, clientset := newPreviewTestService(t, func() time.Time { return now })
	mux := newPreviewMux(service)

	_, err = clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPreviewPod(testWorkspace, upstreamHost), metav1.CreateOptions{})
	require.NoError(t, err)

	var patchCalls atomic.Int32
	clientset.PrependReactor("patch", "pods", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		patchCalls.Add(1)
		return false, nil, nil
	})

	t.Run("proxies HTTP by workspace ID and pod name, rewrites Host, forwards the public host, and throttles Touch", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "https://"+previewHostByWorkspaceID+"/hello", nil)
		request.Host = previewHostByWorkspaceID
		request.Header.Set("Origin", "https://"+previewHostByWorkspaceID)
		request.Header.Set("Forwarded", "host=evil.example.com")
		request.Header.Set("X-Forwarded-Host", "evil.example.com")
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, request)

		require.Equal(t, http.StatusOK, recorder.Code)
		require.Equal(t, "hello from pod", recorder.Body.String())
		// The client's own forwarding headers are dropped: only the host it called is forwarded.
		expectedRequest := forwardedRequest{
			Host:           fmt.Sprintf("localhost:%d", upstreamPort),
			Origin:         "https://" + previewHostByWorkspaceID,
			XForwardedHost: []string{previewHostByWorkspaceID},
		}
		require.Equal(t, expectedRequest, seenRequest)
		require.Equal(t, int32(1), patchCalls.Load())
		storedPod, err := clientset.CoreV1().Pods(testNamespace).Get(ctx, pod.Name(testWorkspace), metav1.GetOptions{})
		require.NoError(t, err)
		lastProxied, ok := pod.LastProxiedTime(storedPod)
		require.True(t, ok)
		require.Equal(t, now, lastProxied)
		_, hasLastActive := pod.LastActiveTime(storedPod)
		require.False(t, hasLastActive)

		// Second request within ActivityInterval does not re-touch.
		now = now.Add(30 * time.Second)
		podNameRequest := httptest.NewRequest(http.MethodGet, "https://"+previewHostByPodName+"/hello", nil)
		podNameRequest.Host = previewHostByPodName
		recorder2 := httptest.NewRecorder()
		mux.ServeHTTP(recorder2, podNameRequest)
		require.Equal(t, http.StatusOK, recorder2.Code)
		require.Equal(t, int32(1), patchCalls.Load())

		// Third request after ActivityInterval touches again.
		now = now.Add(pod.ActivityInterval)
		recorder3 := httptest.NewRecorder()
		mux.ServeHTTP(recorder3, request)
		require.Equal(t, http.StatusOK, recorder3.Code)
		require.Equal(t, int32(2), patchCalls.Load())
	})

	t.Run("touch failure does not block proxying and rolls back so next request retries", func(t *testing.T) {
		now = now.Add(pod.ActivityInterval)
		var failPatch atomic.Bool
		failPatch.Store(true)
		clientset.PrependReactor("patch", "pods", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
			if failPatch.Load() {
				return true, nil, errors.New("apiserver temporary error")
			}
			return false, nil, nil
		})

		request := httptest.NewRequest(http.MethodGet, "https://"+previewHostByWorkspaceID+"/hello", nil)
		request.Host = previewHostByWorkspaceID
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, request)
		require.Equal(t, http.StatusOK, recorder.Code)
		require.Equal(t, "hello from pod", recorder.Body.String())

		// Next request retries the failed touch and succeeds.
		beforeRetry := patchCalls.Load()
		failPatch.Store(false)
		recorder2 := httptest.NewRecorder()
		mux.ServeHTTP(recorder2, request)
		require.Equal(t, http.StatusOK, recorder2.Code)
		require.Equal(t, beforeRetry+1, patchCalls.Load())
	})

	t.Run("stopped, unready, terminating, non-workspace, ambiguous, and k8s errors", func(t *testing.T) {
		// Non-workspace pod on ws-* Get path is rejected with 503.
		foreignPod := readyPod(testWorkspace)
		foreignPod.Name = "ws-foreign-pod"
		foreignPod.Annotations = nil
		_, err := clientset.CoreV1().Pods(testNamespace).Create(ctx, foreignPod, metav1.CreateOptions{})
		require.NoError(t, err)
		foreignHost := fmt.Sprintf("%d-ws-foreign-pod.ws.internal", upstreamPort)
		foreignRequest := httptest.NewRequest(http.MethodGet, "https://"+foreignHost+"/", nil)
		foreignRequest.Host = foreignHost
		foreignRecorder := httptest.NewRecorder()
		mux.ServeHTTP(foreignRecorder, foreignRequest)
		require.Equal(t, http.StatusServiceUnavailable, foreignRecorder.Code)

		// Non-NotFound Get error on ws-* returns 503.
		var failGet atomic.Bool
		failGet.Store(true)
		clientset.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
			if failGet.Load() {
				return true, nil, errors.New("apiserver get error")
			}
			return false, nil, nil
		})
		service.previewCache.invalidate()
		getErrRequest := httptest.NewRequest(http.MethodGet, "https://"+previewHostByPodName+"/", nil)
		getErrRequest.Host = previewHostByPodName
		getErrRecorder := httptest.NewRecorder()
		mux.ServeHTTP(getErrRecorder, getErrRequest)
		require.Equal(t, http.StatusServiceUnavailable, getErrRecorder.Code)
		failGet.Store(false)

		// Ambiguous workspaceID across two workspaces returns 409 Conflict.
		otherWorkspace := "organizations/o/users/u2/workspaces/agent-1"
		_, err = clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPreviewPod(otherWorkspace, upstreamHost), metav1.CreateOptions{})
		require.NoError(t, err)
		service.previewCache.invalidate()
		ambiguousRequest := httptest.NewRequest(http.MethodGet, "https://"+previewHostByWorkspaceID+"/", nil)
		ambiguousRequest.Host = previewHostByWorkspaceID
		ambiguousRecorder := httptest.NewRecorder()
		mux.ServeHTTP(ambiguousRecorder, ambiguousRequest)
		require.Equal(t, http.StatusConflict, ambiguousRecorder.Code)
		require.NoError(t, clientset.CoreV1().Pods(testNamespace).Delete(ctx, pod.Name(otherWorkspace), metav1.DeleteOptions{}))

		// Stopped pod returns 503.
		require.NoError(t, clientset.CoreV1().Pods(testNamespace).Delete(ctx, pod.Name(testWorkspace), metav1.DeleteOptions{}))
		service.previewCache.invalidate()
		request := httptest.NewRequest(http.MethodGet, "https://"+previewHostByWorkspaceID+"/", nil)
		request.Host = previewHostByWorkspaceID
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, request)
		require.Equal(t, http.StatusServiceUnavailable, recorder.Code)

		// Terminating pod (DeletionTimestamp != nil) returns 503.
		terminatingPod := readyPreviewPod(testWorkspace, upstreamHost)
		deletionTime := metav1.NewTime(now)
		terminatingPod.DeletionTimestamp = &deletionTime
		_, err = clientset.CoreV1().Pods(testNamespace).Create(ctx, terminatingPod, metav1.CreateOptions{})
		require.NoError(t, err)
		service.previewCache.invalidate()
		terminatingRecorder := httptest.NewRecorder()
		mux.ServeHTTP(terminatingRecorder, request)
		require.Equal(t, http.StatusServiceUnavailable, terminatingRecorder.Code)
		require.NoError(t, clientset.CoreV1().Pods(testNamespace).Delete(ctx, pod.Name(testWorkspace), metav1.DeleteOptions{}))

		// Unready pod returns 503.
		unreadyPod := readyPreviewPod(testWorkspace, upstreamHost)
		unreadyPod.Status.Conditions = nil
		_, err = clientset.CoreV1().Pods(testNamespace).Create(ctx, unreadyPod, metav1.CreateOptions{})
		require.NoError(t, err)
		service.previewCache.invalidate()
		unreadyRecorder := httptest.NewRecorder()
		mux.ServeHTTP(unreadyRecorder, request)
		require.Equal(t, http.StatusServiceUnavailable, unreadyRecorder.Code)

		// Kubernetes List error returns 503.
		var failList atomic.Bool
		failList.Store(true)
		clientset.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
			if failList.Load() {
				return true, nil, errors.New("apiserver unreachable")
			}
			return false, nil, nil
		})
		service.previewCache.invalidate()
		listErrRecorder := httptest.NewRecorder()
		mux.ServeHTTP(listErrRecorder, request)
		require.Equal(t, http.StatusServiceUnavailable, listErrRecorder.Code)
		failList.Store(false)

		// Ready pod, closed upstream port -> 502 with 0.0.0.0:<port> hint, cache invalidation, and no preview touch.
		_, err = clientset.CoreV1().Pods(testNamespace).UpdateStatus(ctx, readyPreviewPod(testWorkspace, upstreamHost), metav1.UpdateOptions{})
		require.NoError(t, err)
		service.previewCache.invalidate()
		now = now.Add(2 * pod.ActivityInterval)
		patchesBefore502 := patchCalls.Load()
		upstream.Close()
		badGatewayRecorder := httptest.NewRecorder()
		mux.ServeHTTP(badGatewayRecorder, request)
		require.Equal(t, http.StatusBadGateway, badGatewayRecorder.Code)
		require.Contains(t, badGatewayRecorder.Body.String(), fmt.Sprintf("0.0.0.0:%d", upstreamPort))
		require.Equal(t, patchesBefore502, patchCalls.Load())
	})
}

func TestPreviewPodCacheCoalescing(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	upstream := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, _ *http.Request) {
		responseWriter.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(responseWriter, "ok")
	}))
	defer upstream.Close()

	upstreamHost, upstreamPortText, err := net.SplitHostPort(upstream.Listener.Addr().String())
	require.NoError(t, err)

	service, clientset := newPreviewTestService(t, func() time.Time { return now })
	_, err = clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPreviewPod(testWorkspace, upstreamHost), metav1.CreateOptions{})
	require.NoError(t, err)

	var listCalls, patchCalls atomic.Int32
	clientset.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		listCalls.Add(1)
		time.Sleep(20 * time.Millisecond)
		return false, nil, nil
	})
	clientset.PrependReactor("patch", "pods", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		patchCalls.Add(1)
		time.Sleep(20 * time.Millisecond)
		return false, nil, nil
	})

	mux := newPreviewMux(service)
	previewHost := fmt.Sprintf("%s-agent-1.ws.internal", upstreamPortText)

	const concurrency = 20
	var waitGroup sync.WaitGroup
	codes := make([]int, concurrency)
	for index := range concurrency {
		waitGroup.Add(1)
		go func(slot int) {
			defer waitGroup.Done()
			request := httptest.NewRequest(http.MethodGet, "https://"+previewHost+"/mod.js", nil)
			request.Host = previewHost
			recorder := httptest.NewRecorder()
			mux.ServeHTTP(recorder, request)
			codes[slot] = recorder.Code
		}(index)
	}
	waitGroup.Wait()

	for _, statusCode := range codes {
		require.Equal(t, http.StatusOK, statusCode)
	}
	require.Equal(t, int32(1), listCalls.Load())
	require.Equal(t, int32(1), patchCalls.Load())
}

func TestPreviewDirectWebSocketProxyAndUpgradeOriginCheck(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	var upstreamHost, upstreamOrigin atomic.Value
	upstreamWebSocket := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, request *http.Request) {
		upstreamHost.Store(request.Host)
		upstreamOrigin.Store(request.Header.Get("Origin"))
		connection, err := websocket.Accept(responseWriter, request, &websocket.AcceptOptions{
			InsecureSkipVerify: true,
			Subprotocols:       []string{"vite-hmr"},
		})
		if err != nil {
			return
		}
		defer connection.CloseNow()
		for {
			messageType, data, err := connection.Read(request.Context())
			if err != nil {
				return
			}
			if err := connection.Write(request.Context(), messageType, append([]byte("echo:"), data...)); err != nil {
				return
			}
		}
	}))
	defer upstreamWebSocket.Close()

	podIP, portText, err := net.SplitHostPort(upstreamWebSocket.Listener.Addr().String())
	require.NoError(t, err)
	port, err := strconv.Atoi(portText)
	require.NoError(t, err)

	previewHost := fmt.Sprintf("%d-agent-1.ws.internal", port)
	service, clientset := newPreviewTestService(t, func() time.Time { return now })
	_, err = clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPreviewPod(testWorkspace, podIP), metav1.CreateOptions{})
	require.NoError(t, err)

	mux := newPreviewMux(service)
	proxyServer := httptest.NewServer(mux)
	defer proxyServer.Close()

	dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	webSocketURL := "ws" + strings.TrimPrefix(proxyServer.URL, "http") + "/@vite/client"
	headers := http.Header{}
	headers.Set("Origin", "https://"+previewHost)

	clientConnection, _, err := websocket.Dial(dialCtx, webSocketURL, &websocket.DialOptions{
		HTTPHeader:   headers,
		Host:         previewHost,
		Subprotocols: []string{"vite-hmr"},
	})
	require.NoError(t, err)
	defer clientConnection.CloseNow()
	require.Equal(t, "vite-hmr", clientConnection.Subprotocol())

	require.NoError(t, clientConnection.Write(dialCtx, websocket.MessageText, []byte("hmr-update")))
	messageType, payload, err := clientConnection.Read(dialCtx)
	require.NoError(t, err)
	require.Equal(t, websocket.MessageText, messageType)
	require.Equal(t, []byte("echo:hmr-update"), payload)
	require.Equal(t, fmt.Sprintf("localhost:%d", port), upstreamHost.Load())
	require.Equal(t, fmt.Sprintf("http://localhost:%d", port), upstreamOrigin.Load())

	// Non-WebSocket Connection: Upgrade is rejected with 400.
	nonWebSocketRequest := httptest.NewRequest(http.MethodGet, "https://"+previewHost+"/", nil)
	nonWebSocketRequest.Host = previewHost
	nonWebSocketRequest.Header.Set("Connection", "Upgrade")
	nonWebSocketRequest.Header.Set("Upgrade", "h2c")
	nonWebSocketRequest.Header.Set("Origin", "https://"+previewHost)
	nonWebSocketRecorder := httptest.NewRecorder()
	mux.ServeHTTP(nonWebSocketRecorder, nonWebSocketRequest)
	require.Equal(t, http.StatusBadRequest, nonWebSocketRecorder.Code)

	for _, testCase := range []struct {
		name           string
		origin         string
		forwardedProto string
	}{
		{name: "missing origin", origin: ""},
		{name: "cross-origin", origin: "https://evil.example.com"},
		{name: "origin with path", origin: "https://" + previewHost + "/path"},
		{name: "origin with empty query", origin: "https://" + previewHost + "?"},
		{name: "origin with query", origin: "https://" + previewHost + "?a=1"},
		{name: "origin with empty fragment", origin: "https://" + previewHost + "#"},
		{name: "origin with fragment", origin: "https://" + previewHost + "#frag"},
		{name: "origin with userinfo", origin: "https://user@" + previewHost},
		{name: "http origin when forwarded proto is https", origin: "http://" + previewHost, forwardedProto: "https"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			badHeaders := http.Header{}
			if testCase.origin != "" {
				badHeaders.Set("Origin", testCase.origin)
			}
			if testCase.forwardedProto != "" {
				badHeaders.Set("X-Forwarded-Proto", testCase.forwardedProto)
			}
			_, response, dialErr := websocket.Dial(dialCtx, webSocketURL, &websocket.DialOptions{
				HTTPHeader: badHeaders,
				Host:       previewHost,
			})
			require.Error(t, dialErr)
			require.NotNil(t, response)
			require.Equal(t, http.StatusForbidden, response.StatusCode)
		})
	}
}

func TestPreviewGzipCompression(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	largeJS := strings.Repeat("export const previewModule = 'hello world from vite dev server';\n", 40)
	tinyJS := "export const x = 1;"
	pngBytes := bytes.Repeat([]byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a}, 64)

	upstream := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/app.js":
			responseWriter.Header().Set("Content-Type", "text/javascript; charset=utf-8")
			responseWriter.Header().Set("ETag", `"strong-etag"`)
			responseWriter.Header().Set("Content-Length", strconv.Itoa(len(largeJS)))
			responseWriter.WriteHeader(http.StatusOK)
			if request.Method != http.MethodHead {
				_, _ = io.WriteString(responseWriter, largeJS)
			}
		case "/tiny.js":
			responseWriter.Header().Set("Content-Type", "text/javascript")
			responseWriter.Header().Set("Content-Length", strconv.Itoa(len(tinyJS)))
			responseWriter.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(responseWriter, tinyJS)
		case "/image.png":
			responseWriter.Header().Set("Content-Type", "image/png")
			responseWriter.WriteHeader(http.StatusOK)
			_, _ = responseWriter.Write(pngBytes)
		case "/events":
			responseWriter.Header().Set("Content-Type", "text/event-stream")
			responseWriter.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(responseWriter, strings.Repeat("data: tick\n\n", 40))
		case "/already-encoded":
			responseWriter.Header().Set("Content-Type", "text/javascript")
			responseWriter.Header().Set("Content-Encoding", "br")
			responseWriter.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(responseWriter, largeJS)
		case "/not-modified":
			responseWriter.Header().Set("Content-Type", "text/javascript")
			responseWriter.WriteHeader(http.StatusNotModified)
		}
	}))
	defer upstream.Close()

	upstreamHost, upstreamPortText, err := net.SplitHostPort(upstream.Listener.Addr().String())
	require.NoError(t, err)
	previewHost := fmt.Sprintf("%s-agent-1.ws.internal", upstreamPortText)

	service, clientset := newPreviewTestService(t, func() time.Time { return now })
	_, err = clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPreviewPod(testWorkspace, upstreamHost), metav1.CreateOptions{})
	require.NoError(t, err)
	mux := newPreviewMux(service)

	t.Run("compresses compressible JS, weakens strong ETag, and sets Vary", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "https://"+previewHost+"/app.js", nil)
		request.Host = previewHost
		request.Header.Set("Accept-Encoding", "gzip, deflate, br")
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, request)

		require.Equal(t, http.StatusOK, recorder.Code)
		require.Equal(t, "gzip", recorder.Header().Get("Content-Encoding"))
		require.Equal(t, `W/"strong-etag"`, recorder.Header().Get("ETag"))
		require.Contains(t, recorder.Header().Values("Vary"), "Accept-Encoding")
		require.Less(t, recorder.Body.Len(), len(largeJS)/4)

		gzipReader, err := gzip.NewReader(recorder.Body)
		require.NoError(t, err)
		defer gzipReader.Close()
		decoded, err := io.ReadAll(gzipReader)
		require.NoError(t, err)
		require.Equal(t, largeJS, string(decoded))
	})

	for _, testCase := range []struct {
		name           string
		method         string
		path           string
		acceptEncoding string
		rangeHeader    string
		wantStatus     int
		wantEncoding   string
	}{
		{name: "no accept-encoding", method: http.MethodGet, path: "/app.js", acceptEncoding: "", wantStatus: http.StatusOK},
		{name: "gzip q=0 rejected", method: http.MethodGet, path: "/app.js", acceptEncoding: "gzip;q=0, br", wantStatus: http.StatusOK},
		{name: "head request", method: http.MethodHead, path: "/app.js", acceptEncoding: "gzip", wantStatus: http.StatusOK},
		{name: "range request", method: http.MethodGet, path: "/app.js", acceptEncoding: "gzip", rangeHeader: "bytes=0-100", wantStatus: http.StatusOK},
		{name: "below min length", method: http.MethodGet, path: "/tiny.js", acceptEncoding: "gzip", wantStatus: http.StatusOK},
		{name: "binary png", method: http.MethodGet, path: "/image.png", acceptEncoding: "gzip", wantStatus: http.StatusOK},
		{name: "sse event stream", method: http.MethodGet, path: "/events", acceptEncoding: "gzip", wantStatus: http.StatusOK},
		{name: "already encoded", method: http.MethodGet, path: "/already-encoded", acceptEncoding: "gzip", wantStatus: http.StatusOK, wantEncoding: "br"},
		{name: "304 not modified", method: http.MethodGet, path: "/not-modified", acceptEncoding: "gzip", wantStatus: http.StatusNotModified},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			request := httptest.NewRequest(testCase.method, "https://"+previewHost+testCase.path, nil)
			request.Host = previewHost
			if testCase.acceptEncoding != "" {
				request.Header.Set("Accept-Encoding", testCase.acceptEncoding)
			}
			if testCase.rangeHeader != "" {
				request.Header.Set("Range", testCase.rangeHeader)
			}
			recorder := httptest.NewRecorder()
			mux.ServeHTTP(recorder, request)

			require.Equal(t, testCase.wantStatus, recorder.Code)
			require.Equal(t, testCase.wantEncoding, recorder.Header().Get("Content-Encoding"))
		})
	}
}

func TestPreviewRegisterRoutesHTTP2AndGzip(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	payload := strings.Repeat("console.log('multiplexed h2c preview module');\n", 30)
	upstream := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, _ *http.Request) {
		responseWriter.Header().Set("Content-Type", "application/javascript")
		responseWriter.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(responseWriter, payload)
	}))
	defer upstream.Close()
	upstreamHost, upstreamPortText, err := net.SplitHostPort(upstream.Listener.Addr().String())
	require.NoError(t, err)

	service, clientset := newPreviewTestService(t, func() time.Time { return now })
	_, err = clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPreviewPod(testWorkspace, upstreamHost), metav1.CreateOptions{})
	require.NoError(t, err)

	serverPort := freeTCPPort(t)
	server := corehttp.NewServer(&corehttp.Opts{
		Port:   serverPort,
		Health: &health.GRPCOpts{},
	}, nil, "workspace-gateway-preview-h2c", func(httpServer *corehttp.Server) {
		service.RegisterRoutes(httpServer)
	})
	require.NoError(t, server.Listen(ctx))
	go func() { _ = server.Serve(ctx) }()
	defer func() { _ = server.Stop() }()

	h2cProtocols := new(http.Protocols)
	h2cProtocols.SetUnencryptedHTTP2(true)
	h2cClient := &http.Client{Transport: &http.Transport{
		Protocols:          h2cProtocols,
		DisableCompression: true,
	}}

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/main.js", serverPort), nil)
	require.NoError(t, err)
	request.Host = fmt.Sprintf("%s-agent-1.ws.internal", upstreamPortText)
	request.Header.Set("Accept-Encoding", "gzip")

	response, err := h2cClient.Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Equal(t, "HTTP/2.0", response.Proto)
	require.Equal(t, "gzip", response.Header.Get("Content-Encoding"))

	gzipReader, err := gzip.NewReader(response.Body)
	require.NoError(t, err)
	defer gzipReader.Close()
	decoded, err := io.ReadAll(gzipReader)
	require.NoError(t, err)
	require.Equal(t, payload, string(decoded))
}
