package workspace_gateway_service

import (
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sync/singleflight"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	corehttp "github.com/malonaz/core/go/http"
	"github.com/malonaz/core/go/workspace/pod"
)

const (
	previewPodCacheTTL    = 5 * time.Second
	previewPodListTimeout = 10 * time.Second
	maxDNSLabelLength     = 63
)

var errAmbiguousWorkspace = errors.New("ambiguous workspace id")

// blockedPreviewPortSet holds workspace-server's own internal ports (health, gRPC, metrics).
var blockedPreviewPortSet = map[int32]bool{
	4040:  true,
	9090:  true,
	13434: true,
}

type previewPodEntry struct {
	pod     *corev1.Pod
	fetched time.Time
}

type previewTouchState struct {
	inFlight bool
	last     time.Time
}

type previewPodCache struct {
	ttl            time.Duration
	mu             sync.Mutex
	listFetched    time.Time
	listPods       []corev1.Pod
	nameToPodEntry map[string]previewPodEntry
	group          singleflight.Group

	touchMu    sync.Mutex
	keyToTouch map[string]previewTouchState
}

func newPreviewPodCache(ttl time.Duration) *previewPodCache {
	return &previewPodCache{
		ttl:            ttl,
		nameToPodEntry: map[string]previewPodEntry{},
		keyToTouch:     map[string]previewTouchState{},
	}
}

func (c *previewPodCache) invalidate() {
	c.mu.Lock()
	c.listFetched = time.Time{}
	c.listPods = nil
	c.nameToPodEntry = map[string]previewPodEntry{}
	c.mu.Unlock()
}

func (c *previewPodCache) pruneTouches(pods []corev1.Pod) {
	liveKeySet := make(map[string]bool, len(pods))
	for index := range pods {
		liveKeySet[podTouchKey(&pods[index])] = true
	}
	c.touchMu.Lock()
	for key, state := range c.keyToTouch {
		if !state.inFlight && !liveKeySet[key] {
			delete(c.keyToTouch, key)
		}
	}
	c.touchMu.Unlock()
}

func podTouchKey(workspacePod *corev1.Pod) string {
	if workspacePod.UID != "" {
		return string(workspacePod.UID)
	}
	return workspacePod.Name
}

// RegisterRoutes mounts the VPN-only workspace live-preview reverse proxy.
func (s *Service) RegisterRoutes(server *corehttp.Server) {
	_ = server.RegisterRoute("/", s.handlePreviewProxy)
}

func (s *Service) handlePreviewProxy(responseWriter http.ResponseWriter, request *http.Request) {
	if s.pods == nil {
		writePreviewErrorPage(responseWriter, http.StatusServiceUnavailable, "Preview Unavailable", "Workspace preview proxy is not configured.")
		return
	}

	port, workspaceID, err := parsePreviewHost(request.Host)
	if err != nil {
		writePreviewErrorPage(responseWriter, http.StatusBadRequest, "Invalid Preview Host", "Expected host format <port>-<workspace-id>.<domain>.")
		return
	}
	if blockedPreviewPortSet[port] {
		writePreviewErrorPage(responseWriter, http.StatusForbidden, "Forbidden", "This port is reserved for workspace system services.")
		return
	}

	isWebSocket := false
	if hasConnectionUpgrade(request) {
		if !strings.EqualFold(request.Header.Get("Upgrade"), "websocket") {
			writePreviewErrorPage(responseWriter, http.StatusBadRequest, "Unsupported Upgrade", "Only WebSocket protocol upgrades are supported.")
			return
		}
		if !isAllowedUpgradeOrigin(request) {
			writePreviewErrorPage(responseWriter, http.StatusForbidden, "Forbidden", "WebSocket origin does not match the preview host.")
			return
		}
		isWebSocket = true
	}

	workspacePod, err := s.resolvePreviewPod(request.Context(), workspaceID)
	if err != nil {
		if errors.Is(err, errAmbiguousWorkspace) {
			writePreviewErrorPage(responseWriter, http.StatusConflict, "Ambiguous Workspace", "Multiple running workspaces match this ID. Use the pod name (ws-<hash>) as the host label.")
			return
		}
		s.log.WarnContext(request.Context(), "looking up workspace pod", "workspace_id", workspaceID, "error", err)
		writePreviewErrorPage(responseWriter, http.StatusServiceUnavailable, "Preview Unavailable", "Could not resolve the workspace pod.")
		return
	}
	if workspacePod == nil || workspacePod.DeletionTimestamp != nil || !pod.IsReady(workspacePod) || workspacePod.Status.PodIP == "" {
		writePreviewErrorPage(responseWriter, http.StatusServiceUnavailable, "Workspace Stopped", "The workspace is not running or not ready. Start it and reload.")
		return
	}

	podHostPort := net.JoinHostPort(workspacePod.Status.PodIP, strconv.Itoa(int(port)))
	localhostPort := fmt.Sprintf("localhost:%d", port)

	reverseProxy := &httputil.ReverseProxy{
		Transport: s.previewTransport,
		Rewrite: func(proxyRequest *httputil.ProxyRequest) {
			proxyRequest.Out.URL.Scheme = "http"
			proxyRequest.Out.URL.Host = podHostPort
			proxyRequest.Out.Host = localhostPort
			// Dev servers that check Origin on plain requests (Expo) compare it with the public host.
			proxyRequest.Out.Header.Set("X-Forwarded-Host", proxyRequest.In.Host)
			if isWebSocket {
				proxyRequest.Out.Header.Set("Origin", "http://"+localhostPort)
			}
		},
		// Stamp proxied activity only when the upstream server responds so closed-port 502 retries never keep a pod alive.
		ModifyResponse: func(response *http.Response) error {
			s.touchProxiedPod(response.Request.Context(), workspacePod)
			return nil
		},
		ErrorHandler: func(errorWriter http.ResponseWriter, errorRequest *http.Request, proxyErr error) {
			if errorRequest.Context().Err() != nil {
				return
			}
			s.previewCache.invalidate()
			s.log.WarnContext(errorRequest.Context(), "proxying preview request", "workspace_id", workspaceID, "port", port, "error", proxyErr)
			if errors.Is(proxyErr, syscall.ECONNREFUSED) {
				writePreviewErrorPage(errorWriter, http.StatusBadGateway, "Port Not Listening", fmt.Sprintf("Nothing is listening on 0.0.0.0:%d inside the workspace.", port))
				return
			}
			writePreviewErrorPage(errorWriter, http.StatusBadGateway, "Bad Gateway", fmt.Sprintf("Could not reach port %d inside the workspace.", port))
		},
	}
	targetWriter := responseWriter
	if !isWebSocket && shouldTryPreviewGzip(request) {
		gzipResponseWriter := &previewGzipResponseWriter{ResponseWriter: responseWriter}
		defer gzipResponseWriter.Close()
		targetWriter = gzipResponseWriter
	}
	reverseProxy.ServeHTTP(targetWriter, request)
}

func (s *Service) resolvePreviewPod(ctx context.Context, workspaceID string) (*corev1.Pod, error) {
	if strings.HasPrefix(workspaceID, "ws-") {
		workspacePod, err := s.getCachedPod(ctx, workspaceID)
		if err == nil {
			if workspacePod != nil && workspacePod.Annotations[pod.AnnotationWorkspace] != "" {
				return workspacePod, nil
			}
			return nil, nil
		}
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
	}
	pods, err := s.listCachedPods(ctx)
	if err != nil {
		return nil, err
	}
	var matched *corev1.Pod
	for index := range pods {
		workspaceName := pods[index].Annotations[pod.AnnotationWorkspace]
		workspaceRn, err := pb.ParseWorkspaceRn(workspaceName)
		if err != nil || !strings.EqualFold(workspaceRn.Workspace, workspaceID) {
			continue
		}
		if matched != nil {
			return nil, errAmbiguousWorkspace
		}
		matched = &pods[index]
	}
	return matched, nil
}

func (s *Service) getCachedPod(ctx context.Context, name string) (*corev1.Pod, error) {
	now := s.now()
	s.previewCache.mu.Lock()
	if entry, ok := s.previewCache.nameToPodEntry[name]; ok && now.Sub(entry.fetched) < s.previewCache.ttl {
		s.previewCache.mu.Unlock()
		return entry.pod, nil
	}
	s.previewCache.mu.Unlock()

	value, err, _ := s.previewCache.group.Do("get:"+name, func() (any, error) {
		now := s.now()
		s.previewCache.mu.Lock()
		if entry, ok := s.previewCache.nameToPodEntry[name]; ok && now.Sub(entry.fetched) < s.previewCache.ttl {
			s.previewCache.mu.Unlock()
			return entry.pod, nil
		}
		s.previewCache.mu.Unlock()

		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), previewPodListTimeout)
		defer cancel()
		workspacePod, err := s.pods.Get(fetchCtx, name)
		if err != nil {
			return nil, err
		}
		s.previewCache.mu.Lock()
		s.previewCache.nameToPodEntry[name] = previewPodEntry{pod: workspacePod, fetched: s.now()}
		s.previewCache.mu.Unlock()
		return workspacePod, nil
	})
	if err != nil {
		return nil, err
	}
	return value.(*corev1.Pod), nil
}

func (s *Service) listCachedPods(ctx context.Context) ([]corev1.Pod, error) {
	now := s.now()
	s.previewCache.mu.Lock()
	if !s.previewCache.listFetched.IsZero() && now.Sub(s.previewCache.listFetched) < s.previewCache.ttl {
		pods := s.previewCache.listPods
		s.previewCache.mu.Unlock()
		return pods, nil
	}
	s.previewCache.mu.Unlock()

	value, err, _ := s.previewCache.group.Do("list", func() (any, error) {
		now := s.now()
		s.previewCache.mu.Lock()
		if !s.previewCache.listFetched.IsZero() && now.Sub(s.previewCache.listFetched) < s.previewCache.ttl {
			pods := s.previewCache.listPods
			s.previewCache.mu.Unlock()
			return pods, nil
		}
		s.previewCache.mu.Unlock()

		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), previewPodListTimeout)
		defer cancel()
		pods, err := s.pods.List(fetchCtx)
		if err != nil {
			return nil, err
		}
		fetchedAt := s.now()
		s.previewCache.mu.Lock()
		s.previewCache.listPods = pods
		s.previewCache.listFetched = fetchedAt
		s.previewCache.mu.Unlock()
		s.previewCache.pruneTouches(pods)
		return pods, nil
	})
	if err != nil {
		return nil, err
	}
	return value.([]corev1.Pod), nil
}

func (s *Service) touchProxiedPod(ctx context.Context, workspacePod *corev1.Pod) {
	now := s.now()
	key := podTouchKey(workspacePod)

	s.previewCache.touchMu.Lock()
	state := s.previewCache.keyToTouch[key]
	if state.inFlight || (!state.last.IsZero() && now.Sub(state.last) < pod.ActivityInterval) {
		s.previewCache.touchMu.Unlock()
		return
	}
	if lastProxied, ok := pod.LastProxiedTime(workspacePod); ok && now.Sub(lastProxied) < pod.ActivityInterval {
		s.previewCache.keyToTouch[key] = previewTouchState{last: lastProxied}
		s.previewCache.touchMu.Unlock()
		return
	}
	previousLast := state.last
	s.previewCache.keyToTouch[key] = previewTouchState{inFlight: true, last: previousLast}
	s.previewCache.touchMu.Unlock()

	_, err := s.pods.TouchProxied(ctx, workspacePod, now)

	s.previewCache.touchMu.Lock()
	if err != nil {
		if previousLast.IsZero() {
			delete(s.previewCache.keyToTouch, key)
		} else {
			s.previewCache.keyToTouch[key] = previewTouchState{last: previousLast}
		}
		s.previewCache.touchMu.Unlock()
		s.log.WarnContext(ctx, "touching workspace pod activity", "pod", workspacePod.Name, "error", err)
		return
	}
	s.previewCache.keyToTouch[key] = previewTouchState{last: now}
	s.previewCache.touchMu.Unlock()
}

func parsePreviewHost(host string) (int32, string, error) {
	hostWithoutPort := stripHostPort(strings.TrimSpace(host))
	hostWithoutPort = strings.TrimSuffix(hostWithoutPort, ".")
	label, domain, ok := strings.Cut(hostWithoutPort, ".")
	if !ok || label == "" || domain == "" {
		return 0, "", fmt.Errorf("invalid preview host %q", host)
	}
	portText, workspaceID, ok := strings.Cut(label, "-")
	if !ok || portText == "" || !isValidDNSLabel(workspaceID) {
		return 0, "", fmt.Errorf("invalid preview host label %q", label)
	}
	parsedPort, err := strconv.ParseInt(portText, 10, 32)
	if err != nil || parsedPort <= 0 || parsedPort > 65535 {
		return 0, "", fmt.Errorf("invalid preview port %q", portText)
	}
	return int32(parsedPort), workspaceID, nil
}

func isValidDNSLabel(label string) bool {
	if len(label) == 0 || len(label) > maxDNSLabelLength || label[0] == '-' || label[len(label)-1] == '-' {
		return false
	}
	for i := 0; i < len(label); i++ {
		character := label[i]
		if !((character >= 'a' && character <= 'z') || (character >= '0' && character <= '9') || character == '-') {
			return false
		}
	}
	return true
}

func stripHostPort(host string) string {
	if parsedHost, _, err := net.SplitHostPort(host); err == nil {
		return strings.ToLower(parsedHost)
	}
	return strings.ToLower(host)
}

func hasConnectionUpgrade(request *http.Request) bool {
	for _, value := range request.Header.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "upgrade") {
				return true
			}
		}
	}
	return false
}

func isAllowedUpgradeOrigin(request *http.Request) bool {
	origin := request.Header.Get("Origin")
	if origin == "" || strings.ContainsAny(origin, "?#") {
		return false
	}
	parsedOrigin, err := url.Parse(origin)
	if err != nil || parsedOrigin.Host == "" || parsedOrigin.User != nil || parsedOrigin.Path != "" || parsedOrigin.RawQuery != "" || parsedOrigin.Fragment != "" {
		return false
	}
	scheme := strings.ToLower(parsedOrigin.Scheme)
	if scheme != "https" && scheme != "http" {
		return false
	}
	requireHTTPS := request.TLS != nil || strings.EqualFold(request.Header.Get("X-Forwarded-Proto"), "https")
	if requireHTTPS && scheme != "https" {
		return false
	}
	return normalizeHostPort(parsedOrigin.Host, scheme) == normalizeHostPort(request.Host, scheme)
}

func normalizeHostPort(host string, scheme string) string {
	lower := strings.ToLower(host)
	parsedHost, port, err := net.SplitHostPort(lower)
	if err != nil {
		return lower
	}
	if (scheme == "https" && port == "443") || (scheme == "http" && port == "80") {
		return parsedHost
	}
	return net.JoinHostPort(parsedHost, port)
}

func writePreviewErrorPage(responseWriter http.ResponseWriter, statusCode int, title string, message string) {
	responseWriter.Header().Set("Content-Type", "text/html; charset=utf-8")
	responseWriter.Header().Set("Cache-Control", "no-store")
	responseWriter.WriteHeader(statusCode)
	_, _ = io.WriteString(responseWriter, fmt.Sprintf(
		"<!doctype html><html><head><meta charset=\"utf-8\"><title>%d %s</title></head><body><h1>%d %s</h1><p>%s</p></body></html>\n",
		statusCode, html.EscapeString(title), statusCode, html.EscapeString(title), html.EscapeString(message),
	))
}
