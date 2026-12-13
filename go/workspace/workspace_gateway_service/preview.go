package workspace_gateway_service

import (
	"context"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	corehttp "github.com/malonaz/core/go/http"
	"github.com/malonaz/core/go/workspace/pod"
)

// blockedPreviewPortSet holds workspace-server's own internal ports (health, gRPC, metrics).
var blockedPreviewPortSet = map[int32]bool{
	4040:  true,
	9090:  true,
	13434: true,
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
		s.log.WarnContext(request.Context(), "looking up workspace pod", "workspace_id", workspaceID, "error", err)
		writePreviewErrorPage(responseWriter, http.StatusServiceUnavailable, "Preview Unavailable", "Could not resolve the workspace pod.")
		return
	}
	if workspacePod == nil || workspacePod.DeletionTimestamp != nil || !pod.IsReady(workspacePod) || workspacePod.Status.PodIP == "" {
		writePreviewErrorPage(responseWriter, http.StatusServiceUnavailable, "Workspace Stopped", "The workspace is not running or not ready. Start it and reload.")
		return
	}

	if _, err := s.pods.Touch(request.Context(), workspacePod, s.now()); err != nil {
		s.log.WarnContext(request.Context(), "touching workspace pod activity", "pod", workspacePod.Name, "error", err)
	}

	podHostPort := net.JoinHostPort(workspacePod.Status.PodIP, strconv.Itoa(int(port)))
	localhostPort := fmt.Sprintf("localhost:%d", port)

	reverseProxy := &httputil.ReverseProxy{
		Transport: s.previewTransport,
		Rewrite: func(proxyRequest *httputil.ProxyRequest) {
			proxyRequest.Out.URL.Scheme = "http"
			proxyRequest.Out.URL.Host = podHostPort
			proxyRequest.Out.Host = localhostPort
			if isWebSocket {
				proxyRequest.Out.Header.Set("Origin", "http://"+localhostPort)
			}
		},
		ErrorHandler: func(errorWriter http.ResponseWriter, errorRequest *http.Request, proxyErr error) {
			if errorRequest.Context().Err() != nil {
				return
			}
			s.log.WarnContext(errorRequest.Context(), "proxying preview request", "workspace_id", workspaceID, "port", port, "error", proxyErr)
			writePreviewErrorPage(errorWriter, http.StatusBadGateway, "Port Not Listening", fmt.Sprintf("Nothing is listening on port %d inside the workspace.", port))
		},
	}
	reverseProxy.ServeHTTP(responseWriter, request)
}

func (s *Service) resolvePreviewPod(ctx context.Context, workspaceID string) (*corev1.Pod, error) {
	if strings.HasPrefix(workspaceID, "ws-") {
		workspacePod, err := s.pods.Get(ctx, workspaceID)
		if err == nil {
			return workspacePod, nil
		}
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
	}
	pods, err := s.pods.List(ctx)
	if err != nil {
		return nil, err
	}
	for index := range pods {
		workspaceName := pods[index].Annotations[pod.AnnotationWorkspace]
		workspaceRn, err := pb.ParseWorkspaceRn(workspaceName)
		if err == nil && strings.EqualFold(workspaceRn.Workspace, workspaceID) {
			return &pods[index], nil
		}
	}
	return nil, nil
}

func parsePreviewHost(host string) (int32, string, error) {
	hostWithoutPort := stripHostPort(strings.TrimSpace(host))
	hostWithoutPort = strings.TrimSuffix(hostWithoutPort, ".")
	label, domain, ok := strings.Cut(hostWithoutPort, ".")
	if !ok || label == "" || domain == "" {
		return 0, "", fmt.Errorf("invalid preview host %q", host)
	}
	portText, workspaceID, ok := strings.Cut(label, "-")
	if !ok || portText == "" || workspaceID == "" {
		return 0, "", fmt.Errorf("invalid preview host label %q", label)
	}
	parsedPort, err := strconv.ParseInt(portText, 10, 32)
	if err != nil || parsedPort <= 0 || parsedPort > 65535 {
		return 0, "", fmt.Errorf("invalid preview port %q", portText)
	}
	return int32(parsedPort), workspaceID, nil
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
	if origin == "" {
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
