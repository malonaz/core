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
	"google.golang.org/protobuf/proto"

	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/http/ssrf"
)

const (
	defaultFetchTimeout            = 30 * time.Second
	maxFetchTimeout                = 120 * time.Second
	maxFetchRedirects              = 10
	defaultMaxFetchBodyBytes       = 10 << 20
	maxInlineContentBytes          = 8 << 10
	maxSlugLength                  = 64
	defaultFetchedDir              = "/tmp/fetched"
	defaultFetchCacheTTL           = 15 * time.Minute
	maxFetchCacheEntries           = 256
	defaultExternalHostMinInterval = time.Second

	defaultBrowserAcceptHeader         = "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8"
	defaultBrowserAcceptLanguageHeader = "en-US,en;q=0.9"
)

type fetchCacheEntry struct {
	response  *pb.FetchPageResponse
	expiresAt time.Time
}

type staticFetchResult struct {
	body        []byte
	finalURL    string
	statusCode  int
	contentType string
}

// FetchPage fetches a URI via static HTTP first with automatic headless Chromium fallback on 2xx
// thin JS shells, extracts markdown for HTML responses, saves the full content under fetchedDir,
// and returns inline content or an 8 KiB preview.
func (s *Service) FetchPage(ctx context.Context, request *pb.FetchPageRequest) (*pb.FetchPageResponse, error) {
	parsedURL, err := validateFetchURI(request.GetUri())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err).Err()
	}

	ctx, cancel := boundedRequestContext(ctx, defaultFetchTimeout, maxFetchTimeout)
	defer cancel()

	normalizedURL := parsedURL.String()
	if s.blockPrivateIPs {
		if err := ssrf.ValidateHost(ctx, nil, parsedURL.Hostname()); err != nil {
			return nil, httpFetchError(normalizedURL, ctx, err)
		}
	}
	externalHost := s.blockPrivateIPs || !isLoopbackHost(parsedURL.Host)
	if externalHost {
		if cachedResponse := s.lookupFetchCache(normalizedURL); cachedResponse != nil {
			return cachedResponse, nil
		}
		if err := s.paceExternalHost(ctx, parsedURL.Host); err != nil {
			return nil, err
		}
	}

	fetchPageResponse, err := s.fetchStaticWithFallback(ctx, normalizedURL)
	if err != nil {
		return nil, err
	}

	if externalHost && fetchPageResponse.GetStatusCode() >= 200 && fetchPageResponse.GetStatusCode() < 300 {
		s.storeFetchCache(normalizedURL, fetchPageResponse)
	}
	return fetchPageResponse, nil
}

func (s *Service) fetchStaticWithFallback(
	ctx context.Context,
	rawURL string,
) (*pb.FetchPageResponse, error) {
	staticResult, err := s.fetchStaticHTTP(ctx, rawURL)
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

		if shouldFallbackToBrowser(statusCode, extracted.markdown, rawHTML) {
			if finalParsedURL, parseErr := url.Parse(finalURL); parseErr == nil && (s.blockPrivateIPs || !isLoopbackHost(finalParsedURL.Host)) {
				if err := s.paceExternalHost(ctx, finalParsedURL.Host); err != nil {
					return nil, err
				}
			}
			renderedHTML, browserFinalURL, browserStatusCode, err := s.renderer.renderHTML(ctx, finalURL)
			if err != nil {
				return nil, browserError(finalURL, ctx, err)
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
		FinalUri:    staticResult.finalURL,
		StatusCode:  int32(staticResult.statusCode),
		ContentType: staticResult.contentType,
		SizeBytes:   int32(len(textContent)),
		LineCount:   int32(countContentLines(textContent)),
		Content:     inlineContent,
		Truncated:   truncated,
	}, nil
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
		FinalUri:          finalURL,
		StatusCode:        int32(statusCode),
		ContentType:       contentType,
		Title:             extracted.title,
		SizeBytes:         int32(len(extracted.markdown)),
		LineCount:         int32(countContentLines(extracted.markdown)),
		Outline:           extracted.outline,
		Content:           inlineContent,
		Truncated:         truncated,
		RenderedByBrowser: renderedByBrowser,
	}, nil
}

func (s *Service) fetchStaticHTTP(ctx context.Context, rawURL string) (*staticFetchResult, error) {
	transport := s.httpTransport
	if transport == nil && s.blockPrivateIPs {
		transport = ssrf.NewPublicTransport(nil)
	}
	httpClient := &http.Client{
		Transport: transport,
		CheckRedirect: func(redirectRequest *http.Request, via []*http.Request) error {
			if len(via) >= maxFetchRedirects {
				return fmt.Errorf("stopped after %d redirects", maxFetchRedirects)
			}
			scheme := strings.ToLower(redirectRequest.URL.Scheme)
			if scheme != "http" && scheme != "https" {
				return fmt.Errorf("unsupported redirect scheme %q: expected http or https", redirectRequest.URL.Scheme)
			}
			return nil
		},
	}

	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "building request for %q: %v", rawURL, err).Err()
	}
	// Match normal Chrome document navigation headers without setting Accept-Encoding so
	// Go's DefaultTransport negotiates and decompresses gzip transparently.
	httpRequest.Header.Set("User-Agent", defaultBrowserUserAgent)
	httpRequest.Header.Set("Accept", defaultBrowserAcceptHeader)
	httpRequest.Header.Set("Accept-Language", defaultBrowserAcceptLanguageHeader)
	httpRequest.Header.Set("Upgrade-Insecure-Requests", "1")
	httpRequest.Header.Set("Sec-Fetch-Dest", "document")
	httpRequest.Header.Set("Sec-Fetch-Mode", "navigate")
	httpRequest.Header.Set("Sec-Fetch-Site", "none")
	httpRequest.Header.Set("Sec-Fetch-User", "?1")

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

func validateFetchURI(rawURI string) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURI)
	if trimmed == "" {
		return nil, errors.New("uri is required")
	}
	parsedURL, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("invalid uri %q: %w", rawURI, err)
	}
	scheme := strings.ToLower(parsedURL.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("unsupported uri scheme %q: expected http or https", parsedURL.Scheme)
	}
	if parsedURL.Host == "" || parsedURL.Hostname() == "" {
		return nil, fmt.Errorf("uri %q must include a host", rawURI)
	}
	return parsedURL, nil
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
	if errors.Is(err, ssrf.ErrBlockedAddress) {
		return status.Errorf(codes.PermissionDenied, "fetching %s: %v", rawURL, err).Err()
	}
	var netError net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) || (errors.As(err, &netError) && netError.Timeout()) {
		return status.Errorf(codes.DeadlineExceeded, "fetching %s timed out: %v", rawURL, err).Err()
	}
	return status.Errorf(codes.Unavailable, "fetching %s: %v", rawURL, err).Err()
}

func boundedRequestContext(ctx context.Context, defaultTimeout time.Duration, maxTimeout time.Duration) (context.Context, context.CancelFunc) {
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		return context.WithTimeout(ctx, defaultTimeout)
	}
	if time.Until(deadline) > maxTimeout {
		return context.WithTimeout(ctx, maxTimeout)
	}
	return ctx, func() {}
}

func browserError(rawURL string, ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return status.Errorf(codes.DeadlineExceeded, "rendering %s timed out: %v", rawURL, err).Err()
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return status.FromError(context.Canceled, fmt.Sprintf("rendering %s", rawURL)).Err()
	}
	if errors.Is(err, ssrf.ErrBlockedAddress) {
		return status.Errorf(codes.PermissionDenied, "rendering %s: %v", rawURL, err).Err()
	}
	if errors.Is(err, errTooManyBrowserTabs) || errors.Is(err, errBrowserResponseTooLarge) {
		return status.Errorf(codes.ResourceExhausted, "rendering %s: %v", rawURL, err).Err()
	}
	if errors.Is(err, errChromiumNotFound) {
		return status.Errorf(codes.FailedPrecondition, "rendering %s: %v", rawURL, err).Err()
	}
	return status.Errorf(codes.Internal, "rendering %s: %v", rawURL, err).Err()
}

func extractHostname(host string) string {
	if hostname, _, err := net.SplitHostPort(host); err == nil {
		return hostname
	}
	return strings.Trim(host, "[]")
}

func isLoopbackHost(host string) bool {
	hostname := strings.ToLower(strings.TrimSuffix(extractHostname(host), "."))
	if hostname == "localhost" || strings.HasSuffix(hostname, ".localhost") {
		return true
	}
	ipAddress := net.ParseIP(hostname)
	return ipAddress != nil && ipAddress.IsLoopback()
}

func (s *Service) lookupFetchCache(normalizedURL string) *pb.FetchPageResponse {
	if s.fetchCacheTTL <= 0 {
		return nil
	}
	now := time.Now()
	s.fetchMutex.Lock()
	entry, ok := s.urlToFetchCacheEntry[normalizedURL]
	if !ok {
		s.fetchMutex.Unlock()
		return nil
	}
	if !now.Before(entry.expiresAt) {
		delete(s.urlToFetchCacheEntry, normalizedURL)
		s.fetchMutex.Unlock()
		return nil
	}
	cachedResponse := proto.Clone(entry.response).(*pb.FetchPageResponse)
	s.fetchMutex.Unlock()

	if cachedResponse.GetPath() != "" {
		if _, err := os.Stat(cachedResponse.GetPath()); err != nil {
			s.evictFetchCache(normalizedURL)
			return nil
		}
	}
	if cachedResponse.GetHtmlPath() != "" {
		if _, err := os.Stat(cachedResponse.GetHtmlPath()); err != nil {
			s.evictFetchCache(normalizedURL)
			return nil
		}
	}
	return cachedResponse
}

func (s *Service) evictFetchCache(normalizedURL string) {
	s.fetchMutex.Lock()
	delete(s.urlToFetchCacheEntry, normalizedURL)
	s.fetchMutex.Unlock()
}

func (s *Service) storeFetchCache(normalizedURL string, response *pb.FetchPageResponse) {
	if s.fetchCacheTTL <= 0 {
		return
	}
	now := time.Now()
	s.fetchMutex.Lock()
	defer s.fetchMutex.Unlock()

	if _, exists := s.urlToFetchCacheEntry[normalizedURL]; !exists && len(s.urlToFetchCacheEntry) >= maxFetchCacheEntries {
		for candidateURL, candidateEntry := range s.urlToFetchCacheEntry {
			if !now.Before(candidateEntry.expiresAt) {
				delete(s.urlToFetchCacheEntry, candidateURL)
			}
		}
		if len(s.urlToFetchCacheEntry) >= maxFetchCacheEntries {
			var oldestURL string
			var oldestExpiry time.Time
			first := true
			for candidateURL, candidateEntry := range s.urlToFetchCacheEntry {
				if first || candidateEntry.expiresAt.Before(oldestExpiry) {
					oldestURL = candidateURL
					oldestExpiry = candidateEntry.expiresAt
					first = false
				}
			}
			delete(s.urlToFetchCacheEntry, oldestURL)
		}
	}

	s.urlToFetchCacheEntry[normalizedURL] = fetchCacheEntry{
		response:  proto.Clone(response).(*pb.FetchPageResponse),
		expiresAt: now.Add(s.fetchCacheTTL),
	}
}

func (s *Service) paceExternalHost(ctx context.Context, host string) error {
	if s.externalHostMinInterval <= 0 || (!s.blockPrivateIPs && isLoopbackHost(host)) {
		return nil
	}
	hostKey := strings.ToLower(strings.TrimSuffix(extractHostname(host), "."))
	now := time.Now()

	s.fetchMutex.Lock()
	nextAllowed := s.hostToNextAllowedTime[hostKey]
	var waitDuration time.Duration
	if nextAllowed.After(now) {
		waitDuration = nextAllowed.Sub(now)
		s.hostToNextAllowedTime[hostKey] = nextAllowed.Add(s.externalHostMinInterval)
	} else {
		s.hostToNextAllowedTime[hostKey] = now.Add(s.externalHostMinInterval)
	}
	s.fetchMutex.Unlock()

	if waitDuration <= 0 {
		return nil
	}
	timer := time.NewTimer(waitDuration)
	select {
	case <-ctx.Done():
		timer.Stop()
		return status.FromError(ctx.Err(), fmt.Sprintf("pacing requests to %s", hostKey)).Err()
	case <-timer.C:
		return nil
	}
}
