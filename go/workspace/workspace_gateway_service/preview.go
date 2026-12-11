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

	corehttp "github.com/malonaz/core/go/http"
	"github.com/malonaz/core/go/workspace/pod"
	"github.com/malonaz/core/go/workspace/preview"
)

const previewAuthPath = "/__preview_auth"

// blockedPreviewPortSet holds workspace-server's own internal ports (health, gRPC, metrics).
var blockedPreviewPortSet = map[int32]bool{
	4040:  true,
	9090:  true,
	13434: true,
}

// RegisterRoutes mounts the workspace live-preview authentication and reverse-proxy handlers.
func (s *Service) RegisterRoutes(server *corehttp.Server) {
	_ = server.RegisterRoute(previewAuthPath, s.handlePreviewAuth)
	_ = server.RegisterRoute("/", s.handlePreviewProxy)
}

func (s *Service) handlePreviewAuth(responseWriter http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		writePreviewErrorPage(responseWriter, http.StatusMethodNotAllowed, "Method Not Allowed", "Preview authentication requires GET.")
		return
	}
	if s.previewSigner == nil {
		writePreviewErrorPage(responseWriter, http.StatusServiceUnavailable, "Preview Unavailable", "Workspace preview proxy is not configured.")
		return
	}

	code := request.URL.Query().Get("code")
	claims, err := s.previewSigner.VerifyTicket(code, s.now())
	if err != nil {
		writePreviewErrorPage(responseWriter, http.StatusUnauthorized, "Invalid Preview Link", "This preview link is invalid or expired.")
		return
	}
	if blockedPreviewPortSet[claims.Port] {
		writePreviewErrorPage(responseWriter, http.StatusForbidden, "Forbidden", "This port is reserved for workspace system services.")
		return
	}

	requestHost := preview.StripPort(request.Host)
	expectedHost := preview.StripPort(claims.Host)
	if requestHost == "" || requestHost != expectedHost {
		writePreviewErrorPage(responseWriter, http.StatusUnauthorized, "Host Mismatch", "This preview link does not match the requested host.")
		return
	}

	cookieClaims := &preview.Claims{
		Workspace:  claims.Workspace,
		Port:       claims.Port,
		Principal:  claims.Principal,
		Host:       expectedHost,
		ExpireTime: s.now().Add(s.previewSessionTTL),
	}
	signedValue, err := s.previewSigner.SignCookie(cookieClaims)
	if err != nil {
		s.log.ErrorContext(request.Context(), "signing preview session cookie", "error", err)
		writePreviewErrorPage(responseWriter, http.StatusInternalServerError, "Internal Error", "Could not create preview session.")
		return
	}

	// Host-only cookie: Domain is intentionally omitted so the cookie is scoped strictly to this preview host.
	http.SetCookie(responseWriter, &http.Cookie{
		Name:     preview.CookieName,
		Value:    signedValue,
		Path:     "/",
		HttpOnly: true,
		Secure:   !s.opts.PreviewInsecureCookie,
		SameSite: http.SameSiteLaxMode,
		MaxAge:   int(s.previewSessionTTL.Seconds()),
	})
	http.Redirect(responseWriter, request, preview.SanitizeRedirectPath(claims.Path), http.StatusFound)
}

func (s *Service) handlePreviewProxy(responseWriter http.ResponseWriter, request *http.Request) {
	if s.previewSigner == nil || s.pods == nil {
		writePreviewErrorPage(responseWriter, http.StatusServiceUnavailable, "Preview Unavailable", "Workspace preview proxy is not configured.")
		return
	}

	claims, ok := s.authenticatePreviewRequest(request)
	if !ok {
		writePreviewErrorPage(responseWriter, http.StatusUnauthorized, "Authentication Required", "Your preview session is missing or expired. Reopen the preview from Kantoku.")
		return
	}
	if blockedPreviewPortSet[claims.Port] {
		writePreviewErrorPage(responseWriter, http.StatusForbidden, "Forbidden", "This port is reserved for workspace system services.")
		return
	}
	isWebSocket := isWebSocketUpgrade(request)
	if isWebSocket && !s.isAllowedWebSocketOrigin(request) {
		writePreviewErrorPage(responseWriter, http.StatusForbidden, "Forbidden", "WebSocket origin does not match the preview host.")
		return
	}

	workspacePod, err := s.pods.Get(request.Context(), pod.Name(claims.Workspace))
	if err != nil {
		if apierrors.IsNotFound(err) {
			writePreviewErrorPage(responseWriter, http.StatusServiceUnavailable, "Workspace Stopped", "The workspace is currently stopped. Start it to preview the dev server.")
			return
		}
		s.log.WarnContext(request.Context(), "looking up workspace pod", "workspace", claims.Workspace, "error", err)
		writePreviewErrorPage(responseWriter, http.StatusServiceUnavailable, "Preview Unavailable", "Could not resolve the workspace pod.")
		return
	}
	if workspacePod.DeletionTimestamp != nil || !pod.IsReady(workspacePod) || workspacePod.Status.PodIP == "" {
		writePreviewErrorPage(responseWriter, http.StatusServiceUnavailable, "Workspace Stopped", "The workspace is not ready. Wait for it to start and reload.")
		return
	}

	s.maybeTouchPreviewPod(request.Context(), claims.Workspace, workspacePod)

	podHostPort := net.JoinHostPort(workspacePod.Status.PodIP, strconv.Itoa(int(claims.Port)))
	localhostPort := fmt.Sprintf("localhost:%d", claims.Port)

	reverseProxy := &httputil.ReverseProxy{
		Rewrite: func(proxyRequest *httputil.ProxyRequest) {
			proxyRequest.Out.URL.Scheme = "http"
			proxyRequest.Out.URL.Host = podHostPort
			proxyRequest.Out.Host = localhostPort
			stripPreviewCookie(proxyRequest.Out.Header)
			if isWebSocket {
				proxyRequest.Out.Header.Set("Origin", "http://"+localhostPort)
			}
		},
		ErrorHandler: func(errorWriter http.ResponseWriter, errorRequest *http.Request, _ error) {
			if errorRequest.Context().Err() != nil {
				return
			}
			writePreviewErrorPage(errorWriter, http.StatusBadGateway, "Port Not Listening", fmt.Sprintf("Nothing is listening on port %d inside the workspace.", claims.Port))
		},
	}
	reverseProxy.ServeHTTP(responseWriter, request)
}

func (s *Service) authenticatePreviewRequest(request *http.Request) (*preview.Claims, bool) {
	cookie, err := request.Cookie(preview.CookieName)
	if err != nil || cookie.Value == "" {
		return nil, false
	}
	claims, err := s.previewSigner.VerifyCookie(cookie.Value, s.now())
	if err != nil {
		return nil, false
	}
	if preview.StripPort(request.Host) != preview.StripPort(claims.Host) {
		return nil, false
	}
	return claims, true
}

func (s *Service) maybeTouchPreviewPod(ctx context.Context, workspace string, workspacePod *corev1.Pod) {
	now := s.now()
	s.previewTouchMu.Lock()
	if lastTouch, ok := s.workspaceToLastPreviewTouch[workspace]; ok && now.Sub(lastTouch) < s.previewTouchInterval {
		s.previewTouchMu.Unlock()
		return
	}
	s.workspaceToLastPreviewTouch[workspace] = now
	s.previewTouchMu.Unlock()

	if _, err := s.pods.Touch(ctx, workspacePod, now); err != nil {
		s.log.WarnContext(ctx, "touching workspace pod activity", "workspace", workspace, "error", err)
	}
}

func (s *Service) isAllowedWebSocketOrigin(request *http.Request) bool {
	origin := request.Header.Get("Origin")
	if origin == "" {
		return false
	}
	parsedOrigin, err := url.Parse(origin)
	if err != nil || parsedOrigin.Host == "" {
		return false
	}
	expectedScheme := "https"
	if s.opts.PreviewInsecureCookie {
		expectedScheme = "http"
	}
	if !strings.EqualFold(parsedOrigin.Scheme, expectedScheme) {
		return false
	}
	return normalizeHostPort(parsedOrigin.Host, expectedScheme) == normalizeHostPort(request.Host, expectedScheme)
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

func isWebSocketUpgrade(request *http.Request) bool {
	if !strings.EqualFold(request.Header.Get("Upgrade"), "websocket") {
		return false
	}
	for _, value := range request.Header.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "upgrade") {
				return true
			}
		}
	}
	return false
}

func stripPreviewCookie(header http.Header) {
	var kept []string
	for _, raw := range header.Values("Cookie") {
		for _, pair := range strings.Split(raw, ";") {
			trimmed := strings.TrimSpace(pair)
			if trimmed == "" {
				continue
			}
			name, _, _ := strings.Cut(trimmed, "=")
			if strings.TrimSpace(name) == preview.CookieName {
				continue
			}
			kept = append(kept, trimmed)
		}
	}
	if len(kept) == 0 {
		header.Del("Cookie")
		return
	}
	header.Set("Cookie", strings.Join(kept, "; "))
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
