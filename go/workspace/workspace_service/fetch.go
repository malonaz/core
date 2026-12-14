package workspace_service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	defaultFetchTimeoutSeconds = 30
	maxFetchTimeoutSeconds     = 120
	maxFetchRedirects          = 10
	defaultMaxFetchBodyBytes   = 10 << 20
	maxInlineContentBytes      = 8 << 10
	maxSlugLength              = 64
	defaultFetchedDir          = "/tmp/fetched"
	fetchUserAgent             = "malonaz-workspace-fetch/1.0"
)

type staticFetchResult struct {
	body        []byte
	finalURL    string
	statusCode  int
	contentType string
}

// FetchPage fetches a URL via static HTTP and/or headless Chromium, extracts markdown for HTML
// responses, saves the full content under fetchedDir, and returns inline content or an 8 KiB preview.
func (s *Service) FetchPage(ctx context.Context, request *pb.FetchPageRequest) (*pb.FetchPageResponse, error) {
	parsedURL, err := validateFetchURL(request.GetUrl())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err).Err()
	}

	renderMode, err := normalizeRenderMode(request.GetRenderMode())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err).Err()
	}

	timeoutSeconds := request.GetTimeoutSeconds()
	if timeoutSeconds < 0 || timeoutSeconds > maxFetchTimeoutSeconds {
		return nil, status.Errorf(codes.InvalidArgument, "timeout_seconds must be between 0 and %d", maxFetchTimeoutSeconds).Err()
	}
	if timeoutSeconds == 0 {
		timeoutSeconds = defaultFetchTimeoutSeconds
	}
	timeout := time.Duration(timeoutSeconds) * time.Second

	if renderMode == workspacepb.RenderMode_RENDER_MODE_BROWSER {
		return s.fetchViaBrowser(ctx, parsedURL.String(), timeout)
	}

	staticResult, err := s.fetchStaticHTTP(ctx, parsedURL.String(), timeout)
	if err != nil {
		return nil, err
	}

	if isHTMLMediaType(staticResult.contentType) {
		rawHTML := sanitizeUTF8(staticResult.body)
		extracted, err := extractHTMLToMarkdown(rawHTML)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "extracting html: %v", err).Err()
		}

		finalURL := staticResult.finalURL
		statusCode := staticResult.statusCode
		renderedByBrowser := false

		if renderMode == workspacepb.RenderMode_RENDER_MODE_AUTO && shouldFallbackToBrowser(statusCode, extracted.markdown, rawHTML) {
			renderedHTML, browserFinalURL, browserStatusCode, err := s.renderer.renderHTML(ctx, finalURL, timeout)
			if err != nil {
				return nil, browserError(finalURL, err)
			}
			rawHTML = strings.ToValidUTF8(renderedHTML, "\uFFFD")
			extracted, err = extractHTMLToMarkdown(rawHTML)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "extracting rendered html: %v", err).Err()
			}
			finalURL = browserFinalURL
			statusCode = browserStatusCode
			renderedByBrowser = true
		}

		return s.saveAndBuildHTMLResponse(finalURL, statusCode, staticResult.contentType, rawHTML, extracted, renderedByBrowser)
	}

	if !isSupportedTextMediaType(staticResult.contentType) {
		return nil, status.Errorf(codes.FailedPrecondition, "unsupported content type %q", staticResult.contentType).Err()
	}

	textContent := sanitizeUTF8(staticResult.body)
	extension := textFileExtension(staticResult.contentType)
	filePath, err := s.saveFetchedFile(staticResult.finalURL, extension, textContent)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "saving fetched content: %v", err).Err()
	}

	inlineContent, truncated := buildInlinePreview(textContent, maxInlineContentBytes)
	return &pb.FetchPageResponse{
		Path:        filePath,
		FinalUrl:    staticResult.finalURL,
		StatusCode:  int32(staticResult.statusCode),
		ContentType: staticResult.contentType,
		Bytes:       int32(len(textContent)),
		Lines:       int32(countContentLines(textContent)),
		Content:     inlineContent,
		Truncated:   truncated,
	}, nil
}

func (s *Service) fetchViaBrowser(ctx context.Context, rawURL string, timeout time.Duration) (*pb.FetchPageResponse, error) {
	renderedHTML, finalURL, statusCode, err := s.renderer.renderHTML(ctx, rawURL, timeout)
	if err != nil {
		return nil, browserError(rawURL, err)
	}
	rawHTML := strings.ToValidUTF8(renderedHTML, "\uFFFD")
	extracted, err := extractHTMLToMarkdown(rawHTML)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "extracting rendered html: %v", err).Err()
	}
	return s.saveAndBuildHTMLResponse(finalURL, statusCode, "text/html", rawHTML, extracted, true)
}

func (s *Service) saveAndBuildHTMLResponse(
	finalURL string,
	statusCode int,
	contentType string,
	rawHTML string,
	extracted extractedHTML,
	renderedByBrowser bool,
) (*pb.FetchPageResponse, error) {
	markdownPath, err := s.saveFetchedFile(finalURL, ".md", extracted.markdown)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "saving fetched markdown: %v", err).Err()
	}
	htmlPath, err := s.saveFetchedFile(finalURL, ".html", rawHTML)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "saving fetched html: %v", err).Err()
	}

	inlineContent, truncated := buildInlinePreview(extracted.markdown, maxInlineContentBytes)
	return &pb.FetchPageResponse{
		Path:              markdownPath,
		HtmlPath:          htmlPath,
		FinalUrl:          finalURL,
		StatusCode:        int32(statusCode),
		ContentType:       contentType,
		Title:             extracted.title,
		Bytes:             int32(len(extracted.markdown)),
		Lines:             int32(countContentLines(extracted.markdown)),
		Outline:           extracted.outline,
		Content:           inlineContent,
		Truncated:         truncated,
		RenderedByBrowser: renderedByBrowser,
	}, nil
}

func (s *Service) fetchStaticHTTP(ctx context.Context, rawURL string, timeout time.Duration) (*staticFetchResult, error) {
	httpClient := &http.Client{
		Timeout: timeout,
		CheckRedirect: func(redirectRequest *http.Request, via []*http.Request) error {
			if len(via) >= maxFetchRedirects {
				return fmt.Errorf("stopped after %d redirects", maxFetchRedirects)
			}
			return nil
		},
	}

	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "building request for %q: %v", rawURL, err).Err()
	}
	httpRequest.Header.Set("User-Agent", fetchUserAgent)
	httpRequest.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,application/json;q=0.8,text/plain;q=0.7,*/*;q=0.5")

	httpResponse, err := httpClient.Do(httpRequest)
	if err != nil {
		return nil, httpFetchError(rawURL, ctx, err)
	}
	defer httpResponse.Body.Close()

	body, err := io.ReadAll(io.LimitReader(httpResponse.Body, s.maxFetchBodyBytes))
	if err != nil {
		return nil, httpFetchError(rawURL, ctx, err)
	}

	mediaType := detectMediaType(httpResponse.Header.Get("Content-Type"), body)
	finalURL := rawURL
	if httpResponse.Request != nil && httpResponse.Request.URL != nil {
		finalURL = httpResponse.Request.URL.String()
	}

	return &staticFetchResult{
		body:        body,
		finalURL:    finalURL,
		statusCode:  httpResponse.StatusCode,
		contentType: mediaType,
	}, nil
}

func validateFetchURL(rawURL string) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, errors.New("url is required")
	}
	parsedURL, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("invalid url %q: %w", rawURL, err)
	}
	scheme := strings.ToLower(parsedURL.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("unsupported url scheme %q: expected http or https", parsedURL.Scheme)
	}
	if parsedURL.Host == "" || parsedURL.Hostname() == "" {
		return nil, fmt.Errorf("url %q must include a host", rawURL)
	}
	return parsedURL, nil
}

func normalizeRenderMode(mode workspacepb.RenderMode) (workspacepb.RenderMode, error) {
	switch mode {
	case workspacepb.RenderMode_RENDER_MODE_UNSPECIFIED, workspacepb.RenderMode_RENDER_MODE_AUTO:
		return workspacepb.RenderMode_RENDER_MODE_AUTO, nil
	case workspacepb.RenderMode_RENDER_MODE_STATIC, workspacepb.RenderMode_RENDER_MODE_BROWSER:
		return mode, nil
	default:
		return workspacepb.RenderMode_RENDER_MODE_UNSPECIFIED, fmt.Errorf("unsupported render_mode %v", mode)
	}
}

func detectMediaType(contentTypeHeader string, body []byte) string {
	if contentTypeHeader != "" {
		if mediaType, _, err := mime.ParseMediaType(contentTypeHeader); err == nil && mediaType != "" {
			return strings.ToLower(mediaType)
		}
	}
	sniffed := http.DetectContentType(body)
	if mediaType, _, err := mime.ParseMediaType(sniffed); err == nil && mediaType != "" {
		return strings.ToLower(mediaType)
	}
	return "application/octet-stream"
}

func isHTMLMediaType(mediaType string) bool {
	return mediaType == "text/html" || mediaType == "application/xhtml+xml"
}

func isSupportedTextMediaType(mediaType string) bool {
	if strings.HasPrefix(mediaType, "text/") {
		return true
	}
	switch mediaType {
	case "application/json",
		"application/xml",
		"application/javascript",
		"application/ecmascript",
		"application/x-javascript",
		"application/yaml",
		"application/x-yaml",
		"application/toml":
		return true
	}
	return strings.HasSuffix(mediaType, "+json") || strings.HasSuffix(mediaType, "+xml")
}

func textFileExtension(mediaType string) string {
	switch {
	case mediaType == "application/json" || strings.HasSuffix(mediaType, "+json"):
		return ".json"
	case mediaType == "application/xml" || mediaType == "text/xml" || strings.HasSuffix(mediaType, "+xml"):
		return ".xml"
	case mediaType == "text/markdown":
		return ".md"
	case mediaType == "text/csv":
		return ".csv"
	case mediaType == "text/css":
		return ".css"
	case mediaType == "application/javascript" || mediaType == "application/ecmascript" || mediaType == "application/x-javascript" || mediaType == "text/javascript":
		return ".js"
	case mediaType == "application/yaml" || mediaType == "application/x-yaml":
		return ".yaml"
	default:
		return ".txt"
	}
}

func (s *Service) saveFetchedFile(finalURL string, extension string, content string) (string, error) {
	filePath := fetchedFilePath(s.fetchedDir, finalURL, extension)
	if err := os.MkdirAll(filepath.Dir(filePath), 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(filePath, []byte(content), 0o644); err != nil {
		return "", err
	}
	return filePath, nil
}

func fetchedFilePath(fetchedDir string, rawURL string, extension string) string {
	hostSegment := "unknown"
	slugSegment := "index"
	if parsedURL, err := url.Parse(rawURL); err == nil {
		if sanitizedHost := sanitizePathSegment(parsedURL.Host); sanitizedHost != "" {
			hostSegment = sanitizedHost
		}
		trimmedPath := strings.Trim(parsedURL.Path, "/")
		if trimmedPath != "" {
			if sanitizedSlug := sanitizePathSegment(trimmedPath); sanitizedSlug != "" {
				slugSegment = sanitizedSlug
			}
		}
	}
	if len(slugSegment) > maxSlugLength {
		slugSegment = strings.TrimRight(slugSegment[:maxSlugLength], "-")
		if slugSegment == "" {
			slugSegment = "page"
		}
	}
	digest := sha256.Sum256([]byte(rawURL))
	hashSuffix := hex.EncodeToString(digest[:4])
	filename := fmt.Sprintf("%s-%s%s", slugSegment, hashSuffix, extension)
	return filepath.Join(fetchedDir, hostSegment, filename)
}

func sanitizePathSegment(value string) string {
	lower := strings.ToLower(value)
	var builder strings.Builder
	previousDash := false
	for index := range len(lower) {
		character := lower[index]
		if (character >= 'a' && character <= 'z') || (character >= '0' && character <= '9') || character == '.' || character == '_' {
			builder.WriteByte(character)
			previousDash = false
			continue
		}
		if !previousDash && builder.Len() > 0 {
			builder.WriteByte('-')
			previousDash = true
		}
	}
	return strings.Trim(builder.String(), "-.")
}

func sanitizeUTF8(data []byte) string {
	// Drop any partial UTF-8 sequence at the tail if the body was capped mid-rune.
	for trim := 0; trim < utf8.UTFMax && len(data) > 0; trim++ {
		if utf8.Valid(data) {
			break
		}
		lastRune, size := utf8.DecodeLastRune(data)
		if lastRune == utf8.RuneError && size == 1 {
			data = data[:len(data)-1]
		} else {
			break
		}
	}
	return strings.ToValidUTF8(string(data), "\uFFFD")
}

func buildInlinePreview(content string, maxBytes int) (string, bool) {
	if len(content) <= maxBytes {
		return content, false
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(content[cut]) {
		cut--
	}
	if newlineIndex := strings.LastIndexByte(content[:cut], '\n'); newlineIndex > cut/2 {
		cut = newlineIndex + 1
	}
	return content[:cut], true
}

func countContentLines(content string) int {
	if content == "" {
		return 0
	}
	return len(strings.Split(strings.TrimSuffix(content, "\n"), "\n"))
}

func httpFetchError(rawURL string, ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return status.FromError(context.Canceled, fmt.Sprintf("fetching %s", rawURL)).Err()
	}
	var netError net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) || (errors.As(err, &netError) && netError.Timeout()) {
		return status.Errorf(codes.DeadlineExceeded, "fetching %s timed out: %v", rawURL, err).Err()
	}
	return status.Errorf(codes.Unavailable, "fetching %s: %v", rawURL, err).Err()
}

func browserError(rawURL string, err error) error {
	if errors.Is(err, context.Canceled) {
		return status.FromError(context.Canceled, fmt.Sprintf("rendering %s", rawURL)).Err()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Errorf(codes.DeadlineExceeded, "rendering %s timed out: %v", rawURL, err).Err()
	}
	if errors.Is(err, errChromiumNotFound) {
		return status.Errorf(codes.FailedPrecondition, "rendering %s: %v", rawURL, err).Err()
	}
	return status.Errorf(codes.Internal, "rendering %s: %v", rawURL, err).Err()
}
