package workspace_gateway_service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	corehttp "github.com/malonaz/core/go/http"
	"github.com/malonaz/core/go/workspace/pod"
	"github.com/malonaz/core/go/workspace/preview"
)

func newPreviewTestService(t *testing.T, opts *Opts, now func() time.Time) (*Service, *fake.Clientset) {
	t.Helper()
	clientset := fake.NewClientset()
	service, err := New(opts, nil, nil, nil, nil)
	require.NoError(t, err)
	service.pods = pod.NewPods(clientset, testNamespace)
	service.now = now
	return service, clientset
}

func newPreviewMux(service *Service) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc(previewAuthPath, service.handlePreviewAuth)
	mux.HandleFunc("/", service.handlePreviewProxy)
	return mux
}

func readyPodWithIP(workspaceName string, podIP string) *corev1.Pod {
	workspacePod := readyPod(workspaceName)
	workspacePod.Status.PodIP = podIP
	return workspacePod
}

func TestPreviewRegisterRoutes(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	service, _ := newPreviewTestService(t, &Opts{
		Namespace:         testNamespace,
		PreviewSigningKey: "unit-test-signing-key",
	}, func() time.Time { return now })

	server := corehttp.NewServer(&corehttp.Opts{}, nil, "workspace-gateway-preview", func(httpServer *corehttp.Server) {
		service.RegisterRoutes(httpServer)
	})
	require.NotNil(t, server)
}

func TestPreviewAuthAndBlockedPorts(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	service, _ := newPreviewTestService(t, &Opts{
		Namespace:         testNamespace,
		PreviewSigningKey: "unit-test-signing-key",
	}, func() time.Time { return now })
	mux := newPreviewMux(service)

	const (
		workspace   = "organizations/hearth/users/jdoe/workspaces/ws1"
		previewHost = "5175-ws1.ws.gethearth.com"
	)
	goodCode, err := service.previewSigner.SignTicket(&preview.Claims{
		Workspace:  workspace,
		Port:       5175,
		Principal:  "organizations/hearth/users/jdoe",
		Host:       previewHost,
		Path:       "/dashboard?tab=live",
		ExpireTime: now.Add(preview.DefaultTicketTTL),
	})
	require.NoError(t, err)

	request := httptest.NewRequest(http.MethodGet, "https://"+previewHost+"/__preview_auth?code="+goodCode, nil)
	request.Host = previewHost
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)

	require.Equal(t, http.StatusFound, recorder.Code)
	require.Equal(t, "/dashboard?tab=live", recorder.Header().Get("Location"))
	rawSetCookie := recorder.Header().Get("Set-Cookie")
	require.NotContains(t, strings.ToLower(rawSetCookie), "domain=")
	require.Contains(t, rawSetCookie, "HttpOnly")
	require.Contains(t, rawSetCookie, "Secure")
	require.Contains(t, rawSetCookie, "SameSite=Lax")

	cookies := recorder.Result().Cookies()
	require.Len(t, cookies, 1)
	require.Equal(t, preview.CookieName, cookies[0].Name)
	require.Equal(t, int(preview.DefaultSessionTTL.Seconds()), cookies[0].MaxAge)

	// Non-GET/HEAD method returns 405.
	postRequest := httptest.NewRequest(http.MethodPost, "https://"+previewHost+"/__preview_auth?code="+goodCode, nil)
	postRequest.Host = previewHost
	postRecorder := httptest.NewRecorder()
	mux.ServeHTTP(postRecorder, postRequest)
	require.Equal(t, http.StatusMethodNotAllowed, postRecorder.Code)

	// Session cookie cannot be replayed as a ticket.
	replayRequest := httptest.NewRequest(http.MethodGet, "https://"+previewHost+"/__preview_auth?code="+cookies[0].Value, nil)
	replayRequest.Host = previewHost
	replayRecorder := httptest.NewRecorder()
	mux.ServeHTTP(replayRecorder, replayRequest)
	require.Equal(t, http.StatusUnauthorized, replayRecorder.Code)

	// Wrong host returns 401.
	wrongHostRequest := httptest.NewRequest(http.MethodGet, "https://5175-other.ws.gethearth.com/__preview_auth?code="+goodCode, nil)
	wrongHostRequest.Host = "5175-other.ws.gethearth.com"
	wrongHostRecorder := httptest.NewRecorder()
	mux.ServeHTTP(wrongHostRecorder, wrongHostRequest)
	require.Equal(t, http.StatusUnauthorized, wrongHostRecorder.Code)

	// Blocked workspace-server ports return 403 on both /__preview_auth and /.
	for _, blockedPort := range []int32{4040, 9090, 13434} {
		blockedHost := fmt.Sprintf("%d-ws1.ws.gethearth.com", blockedPort)
		blockedTicket, err := service.previewSigner.SignTicket(&preview.Claims{
			Workspace:  workspace,
			Port:       blockedPort,
			Principal:  "organizations/hearth/users/jdoe",
			Host:       blockedHost,
			Path:       "/",
			ExpireTime: now.Add(preview.DefaultTicketTTL),
		})
		require.NoError(t, err)
		authRequest := httptest.NewRequest(http.MethodGet, "https://"+blockedHost+"/__preview_auth?code="+blockedTicket, nil)
		authRequest.Host = blockedHost
		authRecorder := httptest.NewRecorder()
		mux.ServeHTTP(authRecorder, authRequest)
		require.Equal(t, http.StatusForbidden, authRecorder.Code)

		blockedCookie, err := service.previewSigner.SignCookie(&preview.Claims{
			Workspace:  workspace,
			Port:       blockedPort,
			Principal:  "organizations/hearth/users/jdoe",
			Host:       blockedHost,
			ExpireTime: now.Add(time.Hour),
		})
		require.NoError(t, err)
		proxyRequest := httptest.NewRequest(http.MethodGet, "https://"+blockedHost+"/", nil)
		proxyRequest.Host = blockedHost
		proxyRequest.AddCookie(&http.Cookie{Name: preview.CookieName, Value: blockedCookie})
		proxyRecorder := httptest.NewRecorder()
		mux.ServeHTTP(proxyRecorder, proxyRequest)
		require.Equal(t, http.StatusForbidden, proxyRecorder.Code)
	}

	// Expired ticket returns 401.
	now = now.Add(61 * time.Second)
	expiredRecorder := httptest.NewRecorder()
	mux.ServeHTTP(expiredRecorder, request)
	require.Equal(t, http.StatusUnauthorized, expiredRecorder.Code)
}

func TestPreviewUnconfiguredAndInsecureCookie(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	t.Run("unconfigured signer returns 503 on both routes", func(t *testing.T) {
		service, _ := newPreviewTestService(t, &Opts{Namespace: testNamespace}, func() time.Time { return now })
		mux := newPreviewMux(service)

		authRequest := httptest.NewRequest(http.MethodGet, "https://5175-ws1.ws.gethearth.com/__preview_auth?code=abc", nil)
		authRecorder := httptest.NewRecorder()
		mux.ServeHTTP(authRecorder, authRequest)
		require.Equal(t, http.StatusServiceUnavailable, authRecorder.Code)

		proxyRequest := httptest.NewRequest(http.MethodGet, "https://5175-ws1.ws.gethearth.com/", nil)
		proxyRecorder := httptest.NewRecorder()
		mux.ServeHTTP(proxyRecorder, proxyRequest)
		require.Equal(t, http.StatusServiceUnavailable, proxyRecorder.Code)
	})

	t.Run("insecure cookie omits Secure attribute", func(t *testing.T) {
		service, _ := newPreviewTestService(t, &Opts{
			Namespace:             testNamespace,
			PreviewSigningKey:     "unit-test-signing-key",
			PreviewInsecureCookie: true,
		}, func() time.Time { return now })
		mux := newPreviewMux(service)

		previewHost := "5175-ws1.localhost:8080"
		code, err := service.previewSigner.SignTicket(&preview.Claims{
			Workspace:  testWorkspace,
			Port:       5175,
			Host:       previewHost,
			ExpireTime: now.Add(preview.DefaultTicketTTL),
		})
		require.NoError(t, err)

		request := httptest.NewRequest(http.MethodGet, "http://"+previewHost+"/__preview_auth?code="+code, nil)
		request.Host = previewHost
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, request)

		require.Equal(t, http.StatusFound, recorder.Code)
		require.Equal(t, "/", recorder.Header().Get("Location"))
		rawSetCookie := recorder.Header().Get("Set-Cookie")
		require.NotContains(t, rawSetCookie, "Secure")
		require.Contains(t, rawSetCookie, "HttpOnly")
	})
}

func TestPreviewDirectHTTPProxyTouchThrottlingAndFailures(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	var seenHost, seenCookie string
	upstream := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, request *http.Request) {
		seenHost = request.Host
		seenCookie = request.Header.Get("Cookie")
		responseWriter.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(responseWriter, "hello from pod")
	}))
	defer upstream.Close()

	upstreamHost, upstreamPortText, err := net.SplitHostPort(upstream.Listener.Addr().String())
	require.NoError(t, err)
	upstreamPort, err := strconv.Atoi(upstreamPortText)
	require.NoError(t, err)

	previewHost := fmt.Sprintf("%d-ws1.ws.gethearth.com", upstreamPort)
	service, clientset := newPreviewTestService(t, &Opts{
		Namespace:         testNamespace,
		PreviewSigningKey: "unit-test-signing-key",
	}, func() time.Time { return now })
	mux := newPreviewMux(service)

	_, err = clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPodWithIP(testWorkspace, upstreamHost), metav1.CreateOptions{})
	require.NoError(t, err)

	var patchCalls atomic.Int32
	clientset.PrependReactor("patch", "pods", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		patchCalls.Add(1)
		return false, nil, nil
	})

	signedCookie, err := service.previewSigner.SignCookie(&preview.Claims{
		Workspace:  testWorkspace,
		Port:       int32(upstreamPort),
		Principal:  "organizations/o/users/u",
		Host:       previewHost,
		ExpireTime: now.Add(2 * time.Hour),
	})
	require.NoError(t, err)

	t.Run("missing or invalid cookie returns 401", func(t *testing.T) {
		unauthenticatedRequest := httptest.NewRequest(http.MethodGet, "https://"+previewHost+"/hello", nil)
		unauthenticatedRequest.Host = previewHost
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, unauthenticatedRequest)
		require.Equal(t, http.StatusUnauthorized, recorder.Code)

		wrongHostRequest := httptest.NewRequest(http.MethodGet, "https://other.ws.gethearth.com/hello", nil)
		wrongHostRequest.Host = "other.ws.gethearth.com"
		wrongHostRequest.AddCookie(&http.Cookie{Name: preview.CookieName, Value: signedCookie})
		wrongHostRecorder := httptest.NewRecorder()
		mux.ServeHTTP(wrongHostRecorder, wrongHostRequest)
		require.Equal(t, http.StatusUnauthorized, wrongHostRecorder.Code)
	})

	t.Run("proxies HTTP directly to pod IP, rewrites Host, strips preview cookie, and throttles Touch", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "https://"+previewHost+"/hello", nil)
		request.Host = previewHost
		request.Header.Set("Cookie", preview.CookieName+"="+signedCookie+"; app_session=keepme")
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, request)

		require.Equal(t, http.StatusOK, recorder.Code)
		require.Equal(t, "hello from pod", recorder.Body.String())
		require.Equal(t, fmt.Sprintf("localhost:%d", upstreamPort), seenHost)
		require.Equal(t, "app_session=keepme", seenCookie)
		require.Equal(t, int32(1), patchCalls.Load())

		// Second request within ActivityInterval does not re-touch.
		now = now.Add(30 * time.Second)
		recorder2 := httptest.NewRecorder()
		mux.ServeHTTP(recorder2, request)
		require.Equal(t, http.StatusOK, recorder2.Code)
		require.Equal(t, int32(1), patchCalls.Load())

		// Third request after ActivityInterval touches again.
		now = now.Add(pod.ActivityInterval)
		recorder3 := httptest.NewRecorder()
		mux.ServeHTTP(recorder3, request)
		require.Equal(t, http.StatusOK, recorder3.Code)
		require.Equal(t, int32(2), patchCalls.Load())
	})

	t.Run("touch failure does not block proxying", func(t *testing.T) {
		now = now.Add(pod.ActivityInterval)
		var failPatch atomic.Bool
		failPatch.Store(true)
		clientset.PrependReactor("patch", "pods", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
			if failPatch.Load() {
				return true, nil, errors.New("apiserver temporary error")
			}
			return false, nil, nil
		})
		defer failPatch.Store(false)

		request := httptest.NewRequest(http.MethodGet, "https://"+previewHost+"/hello", nil)
		request.Host = previewHost
		request.AddCookie(&http.Cookie{Name: preview.CookieName, Value: signedCookie})
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, request)
		require.Equal(t, http.StatusOK, recorder.Code)
		require.Equal(t, "hello from pod", recorder.Body.String())
	})

	t.Run("stopped pod, unready pod, k8s get error return 503 and closed port returns 502", func(t *testing.T) {
		require.NoError(t, clientset.CoreV1().Pods(testNamespace).Delete(ctx, pod.Name(testWorkspace), metav1.DeleteOptions{}))
		request := httptest.NewRequest(http.MethodGet, "https://"+previewHost+"/", nil)
		request.Host = previewHost
		request.AddCookie(&http.Cookie{Name: preview.CookieName, Value: signedCookie})
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, request)
		require.Equal(t, http.StatusServiceUnavailable, recorder.Code)

		// Unready pod returns 503.
		unreadyPod := readyPodWithIP(testWorkspace, upstreamHost)
		unreadyPod.Status.Conditions = nil
		_, err := clientset.CoreV1().Pods(testNamespace).Create(ctx, unreadyPod, metav1.CreateOptions{})
		require.NoError(t, err)
		unreadyRecorder := httptest.NewRecorder()
		mux.ServeHTTP(unreadyRecorder, request)
		require.Equal(t, http.StatusServiceUnavailable, unreadyRecorder.Code)

		// Kubernetes Get error returns 503.
		var failGet atomic.Bool
		failGet.Store(true)
		clientset.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
			if failGet.Load() {
				return true, nil, errors.New("apiserver unreachable")
			}
			return false, nil, nil
		})
		getErrRecorder := httptest.NewRecorder()
		mux.ServeHTTP(getErrRecorder, request)
		require.Equal(t, http.StatusServiceUnavailable, getErrRecorder.Code)
		failGet.Store(false)

		// Ready pod, closed upstream port -> 502.
		_, err = clientset.CoreV1().Pods(testNamespace).UpdateStatus(ctx, readyPodWithIP(testWorkspace, upstreamHost), metav1.UpdateOptions{})
		require.NoError(t, err)
		upstream.Close()
		badGatewayRecorder := httptest.NewRecorder()
		mux.ServeHTTP(badGatewayRecorder, request)
		require.Equal(t, http.StatusBadGateway, badGatewayRecorder.Code)
	})
}

func TestPreviewDirectWebSocketProxyAndOriginCheck(t *testing.T) {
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

	previewHost := fmt.Sprintf("%d-ws1.ws.gethearth.com", port)
	service, clientset := newPreviewTestService(t, &Opts{
		Namespace:         testNamespace,
		PreviewSigningKey: "unit-test-signing-key",
	}, func() time.Time { return now })
	_, err = clientset.CoreV1().Pods(testNamespace).Create(ctx, readyPodWithIP(testWorkspace, podIP), metav1.CreateOptions{})
	require.NoError(t, err)

	proxyServer := httptest.NewServer(newPreviewMux(service))
	defer proxyServer.Close()

	signedCookie, err := service.previewSigner.SignCookie(&preview.Claims{
		Workspace:  testWorkspace,
		Port:       int32(port),
		Principal:  "organizations/o/users/u",
		Host:       previewHost,
		ExpireTime: now.Add(time.Hour),
	})
	require.NoError(t, err)

	dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	webSocketURL := "ws" + strings.TrimPrefix(proxyServer.URL, "http") + "/@vite/client"
	headers := http.Header{}
	headers.Set("Cookie", preview.CookieName+"="+signedCookie)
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

	for _, testCase := range []struct {
		name   string
		origin string
	}{
		{name: "missing origin", origin: ""},
		{name: "cross-origin", origin: "https://evil.example.com"},
		{name: "wrong scheme", origin: "http://" + previewHost},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			badHeaders := http.Header{}
			badHeaders.Set("Cookie", preview.CookieName+"="+signedCookie)
			if testCase.origin != "" {
				badHeaders.Set("Origin", testCase.origin)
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
