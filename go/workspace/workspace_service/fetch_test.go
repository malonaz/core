package workspace_service

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/http/ssrf"
)

type fakePageRenderer struct {
	mutex        sync.Mutex
	calls        []string
	renderedHTML string
	finalURL     string
	statusCode   int
	renderErr    error
}

func (f *fakePageRenderer) renderHTML(ctx context.Context, rawURL string) (string, string, int, error) {
	f.mutex.Lock()
	f.calls = append(f.calls, rawURL)
	f.mutex.Unlock()
	if f.renderErr != nil {
		return "", "", 0, f.renderErr
	}
	finalURL := f.finalURL
	if finalURL == "" {
		finalURL = rawURL
	}
	statusCode := f.statusCode
	if statusCode == 0 {
		statusCode = http.StatusOK
	}
	return f.renderedHTML, finalURL, statusCode, nil
}

func (f *fakePageRenderer) callCount() int {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return len(f.calls)
}

func newFetchTestService(t *testing.T, renderer pageRenderer) (*Service, string) {
	t.Helper()
	service, _ := newTestService(t)
	fetchedDirectory := t.TempDir()
	service.fetchedDir = fetchedDirectory
	if renderer != nil {
		service.renderer = renderer
	}
	t.Cleanup(func() {
		service.chromium.shutdown()
	})
	return service, fetchedDirectory
}

func TestFetchPageStaticHTMLAndOutline(t *testing.T) {
	const rawHTML = `<!doctype html>
<html>
<head>
  <title>  Workspace   Guide  </title>
  <style>body { color: red; }</style>
</head>
<body>
  <nav><a href="/home">Nav Home</a></nav>
  <main>
    <h1>Getting Started</h1>
    <p>Welcome to <a href="https://example.com/docs">the docs</a> with <code>inline()</code> code.</p>
    <script>console.log("ignored");</script>
    <svg><text>ignored svg</text></svg>
    <template><p>ignored template</p></template>
    <noscript>ignored noscript</noscript>
    <h2>Steps</h2>
    <ol>
      <li>Install tooling</li>
      <li>Run tests
        <ul>
          <li>Unit tests</li>
          <li>Integration tests</li>
        </ul>
      </li>
    </ol>
    <blockquote><p>Keep builds deterministic.</p></blockquote>
    <pre><code class="language-go">fmt.Println("hi")</code></pre>
    <h3>Options</h3>
    <table>
      <thead><tr><th>Flag</th><th>Value</th></tr></thead>
      <tbody><tr><td>mode</td><td>auto|static</td></tr></tbody>
    </table>
  </main>
  <footer>Copyright 2026</footer>
</body>
</html>`

	var capturedHeaders http.Header
	httpServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		capturedHeaders = request.Header.Clone()
		writer.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = writer.Write([]byte(rawHTML))
	}))
	defer httpServer.Close()

	fakeRenderer := &fakePageRenderer{}
	service, fetchedDirectory := newFetchTestService(t, fakeRenderer)

	targetURL := httpServer.URL + "/docs/guide"
	fetchPageRequest := &pb.FetchPageRequest{Uri: targetURL}
	fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
	require.NoError(t, err)
	require.Equal(t, 0, fakeRenderer.callCount())

	require.Equal(t, map[string]string{
		"User-Agent":                defaultBrowserUserAgent,
		"Accept":                    defaultBrowserAcceptHeader,
		"Accept-Language":           defaultBrowserAcceptLanguageHeader,
		"Upgrade-Insecure-Requests": "1",
		"Sec-Fetch-Dest":            "document",
		"Sec-Fetch-Mode":            "navigate",
		"Sec-Fetch-Site":            "none",
		"Sec-Fetch-User":            "?1",
		"Accept-Encoding":           "gzip",
	}, map[string]string{
		"User-Agent":                capturedHeaders.Get("User-Agent"),
		"Accept":                    capturedHeaders.Get("Accept"),
		"Accept-Language":           capturedHeaders.Get("Accept-Language"),
		"Upgrade-Insecure-Requests": capturedHeaders.Get("Upgrade-Insecure-Requests"),
		"Sec-Fetch-Dest":            capturedHeaders.Get("Sec-Fetch-Dest"),
		"Sec-Fetch-Mode":            capturedHeaders.Get("Sec-Fetch-Mode"),
		"Sec-Fetch-Site":            capturedHeaders.Get("Sec-Fetch-Site"),
		"Sec-Fetch-User":            capturedHeaders.Get("Sec-Fetch-User"),
		"Accept-Encoding":           capturedHeaders.Get("Accept-Encoding"),
	})

	expectedMarkdown := strings.Join([]string{
		"# Getting Started",
		"",
		"Welcome to [the docs](https://example.com/docs) with `inline()` code.",
		"",
		"## Steps",
		"",
		"1. Install tooling",
		"2. Run tests",
		"  - Unit tests",
		"  - Integration tests",
		"",
		"> Keep builds deterministic.",
		"",
		"```go",
		`fmt.Println("hi")`,
		"```",
		"",
		"### Options",
		"",
		"| Flag | Value |",
		"| --- | --- |",
		"| mode | auto\\|static |",
	}, "\n") + "\n"

	expectedPath := fetchedFilePath(fetchedDirectory, targetURL, ".md")
	expectedHTMLPath := fetchedFilePath(fetchedDirectory, targetURL, ".html")
	expectedResponse := &pb.FetchPageResponse{
		Path:              expectedPath,
		HtmlPath:          expectedHTMLPath,
		FinalUri:          targetURL,
		StatusCode:        http.StatusOK,
		ContentType:       "text/html",
		Title:             "Workspace Guide",
		SizeBytes:         int32(len(expectedMarkdown)),
		LineCount:         int32(countContentLines(expectedMarkdown)),
		Outline:           []string{"# Getting Started", "## Steps", "### Options"},
		Content:           expectedMarkdown,
		Truncated:         false,
		RenderedByBrowser: false,
	}
	grpcrequire.Equal(t, expectedResponse, fetchPageResponse)

	savedMarkdown, err := os.ReadFile(expectedPath)
	require.NoError(t, err)
	require.Equal(t, expectedMarkdown, string(savedMarkdown))

	savedHTML, err := os.ReadFile(expectedHTMLPath)
	require.NoError(t, err)
	require.Equal(t, rawHTML, string(savedHTML))
}

func TestFetchPageBodyBoilerplateSkipping(t *testing.T) {
	const rawHTML = `<html><head><title>Plain Body</title></head><body>
		<nav><a href="/">Skip Nav</a></nav>
		<aside>Skip Aside</aside>
		<h1>Body Heading</h1>
		<p>Primary paragraph with enough words to represent meaningful static content without any script tags at all.</p>
		<footer>Skip Footer</footer>
	</body></html>`

	httpServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "text/html")
		_, _ = writer.Write([]byte(rawHTML))
	}))
	defer httpServer.Close()

	service, fetchedDirectory := newFetchTestService(t, &fakePageRenderer{})
	fetchPageRequest := &pb.FetchPageRequest{
		Uri: httpServer.URL,
	}
	fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
	require.NoError(t, err)

	expectedMarkdown := "# Body Heading\n\nPrimary paragraph with enough words to represent meaningful static content without any script tags at all.\n"
	expectedResponse := &pb.FetchPageResponse{
		Path:        fetchedFilePath(fetchedDirectory, httpServer.URL, ".md"),
		HtmlPath:    fetchedFilePath(fetchedDirectory, httpServer.URL, ".html"),
		FinalUri:    httpServer.URL,
		StatusCode:  http.StatusOK,
		ContentType: "text/html",
		Title:       "Plain Body",
		SizeBytes:   int32(len(expectedMarkdown)),
		LineCount:   int32(countContentLines(expectedMarkdown)),
		Outline:     []string{"# Body Heading"},
		Content:     expectedMarkdown,
	}
	grpcrequire.Equal(t, expectedResponse, fetchPageResponse)
}

func TestFetchPageTruncationAndSavedFiles(t *testing.T) {
	var paragraphBuilder strings.Builder
	for lineIndex := range 200 {
		fmt.Fprintf(&paragraphBuilder, "<p>Line %03d: %s — café résumé</p>\n", lineIndex+1, strings.Repeat("word ", 12))
	}
	rawHTML := "<html><head><title>Long Page</title></head><body><article><h1>Long Article</h1>" + paragraphBuilder.String() + "</article></body></html>"

	httpServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = writer.Write([]byte(rawHTML))
	}))
	defer httpServer.Close()

	service, fetchedDirectory := newFetchTestService(t, &fakePageRenderer{})
	targetURL := httpServer.URL + "/long"
	fetchPageRequest := &pb.FetchPageRequest{Uri: targetURL}
	fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
	require.NoError(t, err)

	expectedPath := fetchedFilePath(fetchedDirectory, targetURL, ".md")
	expectedHTMLPath := fetchedFilePath(fetchedDirectory, targetURL, ".html")
	savedMarkdownBytes, err := os.ReadFile(expectedPath)
	require.NoError(t, err)
	savedMarkdown := string(savedMarkdownBytes)
	require.Greater(t, len(savedMarkdown), maxInlineContentBytes)

	expectedPreview, expectedTruncated := buildInlinePreview(savedMarkdown, maxInlineContentBytes)
	require.True(t, expectedTruncated)
	require.LessOrEqual(t, len(expectedPreview), maxInlineContentBytes)
	require.True(t, utf8.ValidString(expectedPreview))

	expectedResponse := &pb.FetchPageResponse{
		Path:        expectedPath,
		HtmlPath:    expectedHTMLPath,
		FinalUri:    targetURL,
		StatusCode:  http.StatusOK,
		ContentType: "text/html",
		Title:       "Long Page",
		SizeBytes:   int32(len(savedMarkdown)),
		LineCount:   int32(countContentLines(savedMarkdown)),
		Outline:     []string{"# Long Article"},
		Content:     expectedPreview,
		Truncated:   true,
	}
	grpcrequire.Equal(t, expectedResponse, fetchPageResponse)

	savedHTML, err := os.ReadFile(expectedHTMLPath)
	require.NoError(t, err)
	require.Equal(t, rawHTML, string(savedHTML))
}

func TestFetchPageNonHTMLTextAndUnsupportedBinary(t *testing.T) {
	httpServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/api/data":
			writer.Header().Set("Content-Type", "application/json; charset=utf-8")
			_, _ = writer.Write([]byte("{\"status\":\"ok\",\"count\":3}\n"))
		case "/notes":
			writer.Header().Set("Content-Type", "text/plain")
			_, _ = writer.Write([]byte("line one\nline two\n"))
		case "/feed":
			writer.Header().Set("Content-Type", "application/atom+xml")
			_, _ = writer.Write([]byte("<feed><title>Updates</title></feed>"))
		case "/image":
			writer.Header().Set("Content-Type", "image/png")
			_, _ = writer.Write([]byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a})
		case "/doc":
			writer.Header().Set("Content-Type", "application/pdf")
			_, _ = writer.Write([]byte("%PDF-1.7"))
		case "/blob":
			writer.Header().Set("Content-Type", "application/octet-stream")
			_, _ = writer.Write([]byte{0x00, 0x01, 0x02})
		}
	}))
	defer httpServer.Close()

	service, fetchedDirectory := newFetchTestService(t, &fakePageRenderer{})

	t.Run("json response", func(t *testing.T) {
		targetURL := httpServer.URL + "/api/data"
		fetchPageRequest := &pb.FetchPageRequest{Uri: targetURL}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)

		expectedContent := "{\"status\":\"ok\",\"count\":3}\n"
		expectedPath := fetchedFilePath(fetchedDirectory, targetURL, ".json")
		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:        expectedPath,
			FinalUri:    targetURL,
			StatusCode:  http.StatusOK,
			ContentType: "application/json",
			SizeBytes:   int32(len(expectedContent)),
			LineCount:   1,
			Content:     expectedContent,
		}, fetchPageResponse)

		savedBytes, err := os.ReadFile(expectedPath)
		require.NoError(t, err)
		require.Equal(t, expectedContent, string(savedBytes))
	})

	t.Run("plain text response", func(t *testing.T) {
		targetURL := httpServer.URL + "/notes"
		fetchPageRequest := &pb.FetchPageRequest{Uri: targetURL}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)

		expectedContent := "line one\nline two\n"
		expectedPath := fetchedFilePath(fetchedDirectory, targetURL, ".txt")
		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:        expectedPath,
			FinalUri:    targetURL,
			StatusCode:  http.StatusOK,
			ContentType: "text/plain",
			SizeBytes:   int32(len(expectedContent)),
			LineCount:   2,
			Content:     expectedContent,
		}, fetchPageResponse)
	})

	t.Run("plus-xml response", func(t *testing.T) {
		targetURL := httpServer.URL + "/feed"
		fetchPageRequest := &pb.FetchPageRequest{Uri: targetURL}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)

		expectedContent := "<feed><title>Updates</title></feed>"
		expectedPath := fetchedFilePath(fetchedDirectory, targetURL, ".xml")
		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:        expectedPath,
			FinalUri:    targetURL,
			StatusCode:  http.StatusOK,
			ContentType: "application/atom+xml",
			SizeBytes:   int32(len(expectedContent)),
			LineCount:   1,
			Content:     expectedContent,
		}, fetchPageResponse)
	})

	for _, binaryPath := range []string{"/image", "/doc", "/blob"} {
		t.Run("rejects binary "+binaryPath, func(t *testing.T) {
			fetchPageRequest := &pb.FetchPageRequest{Uri: httpServer.URL + binaryPath}
			_, err := service.FetchPage(context.Background(), fetchPageRequest)
			grpcrequire.Error(t, codes.FailedPrecondition, err)
		})
	}
}

func TestFetchPageValidationErrors(t *testing.T) {
	service, _ := newFetchTestService(t, &fakePageRenderer{})

	testCases := []struct {
		name    string
		request *pb.FetchPageRequest
	}{
		{name: "empty url", request: &pb.FetchPageRequest{}},
		{name: "missing scheme", request: &pb.FetchPageRequest{Uri: "example.com/page"}},
		{name: "ftp scheme", request: &pb.FetchPageRequest{Uri: "ftp://example.com/file"}},
		{name: "file scheme", request: &pb.FetchPageRequest{Uri: "file:///etc/passwd"}},
		{name: "missing host", request: &pb.FetchPageRequest{Uri: "https:///only-path"}},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := service.FetchPage(context.Background(), testCase.request)
			grpcrequire.Error(t, codes.InvalidArgument, err)
		})
	}
}

func TestFetchPageContextDeadline(t *testing.T) {
	t.Run("boundedRequestContext applies default and caps excessive deadlines", func(t *testing.T) {
		defaultCtx, defaultCancel := boundedRequestContext(context.Background(), 30*time.Second, 120*time.Second)
		defer defaultCancel()
		defaultDeadline, hasDeadline := defaultCtx.Deadline()
		require.True(t, hasDeadline)
		require.InDelta(t, 30.0, time.Until(defaultDeadline).Seconds(), 1.0)

		shortParent, shortParentCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shortParentCancel()
		shortCtx, shortCancel := boundedRequestContext(shortParent, 30*time.Second, 120*time.Second)
		defer shortCancel()
		shortDeadline, hasDeadline := shortCtx.Deadline()
		require.True(t, hasDeadline)
		require.InDelta(t, 5.0, time.Until(shortDeadline).Seconds(), 1.0)

		longParent, longParentCancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer longParentCancel()
		cappedCtx, cappedCancel := boundedRequestContext(longParent, 30*time.Second, 120*time.Second)
		defer cappedCancel()
		cappedDeadline, hasDeadline := cappedCtx.Deadline()
		require.True(t, hasDeadline)
		require.InDelta(t, 120.0, time.Until(cappedDeadline).Seconds(), 1.0)
	})

	t.Run("honors caller context deadline during slow static fetch", func(t *testing.T) {
		releaseServer := make(chan struct{})
		httpServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			select {
			case <-releaseServer:
			case <-request.Context().Done():
			}
		}))
		defer func() {
			close(releaseServer)
			httpServer.Close()
		}()

		service, _ := newFetchTestService(t, &fakePageRenderer{})
		timeoutCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()

		fetchPageRequest := &pb.FetchPageRequest{Uri: httpServer.URL + "/slow"}
		_, err := service.FetchPage(timeoutCtx, fetchPageRequest)
		grpcrequire.Error(t, codes.DeadlineExceeded, err)
	})
}

func TestFetchPageRedirectsAndOversizeBody(t *testing.T) {
	httpServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/start":
			http.Redirect(writer, request, "/final", http.StatusFound)
		case "/final":
			writer.Header().Set("Content-Type", "text/plain")
			_, _ = writer.Write([]byte("arrived\n"))
		case "/loop":
			http.Redirect(writer, request, "/loop", http.StatusFound)
		case "/huge":
			writer.Header().Set("Content-Type", "text/plain")
			_, _ = writer.Write([]byte(strings.Repeat("a", 4096)))
		}
	}))
	defer httpServer.Close()

	service, fetchedDirectory := newFetchTestService(t, &fakePageRenderer{})

	t.Run("follows redirect and records final url", func(t *testing.T) {
		fetchPageRequest := &pb.FetchPageRequest{Uri: httpServer.URL + "/start"}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)

		expectedFinalURL := httpServer.URL + "/final"
		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:        fetchedFilePath(fetchedDirectory, expectedFinalURL, ".txt"),
			FinalUri:    expectedFinalURL,
			StatusCode:  http.StatusOK,
			ContentType: "text/plain",
			SizeBytes:   8,
			LineCount:   1,
			Content:     "arrived\n",
		}, fetchPageResponse)
	})

	t.Run("stops after redirect limit", func(t *testing.T) {
		fetchPageRequest := &pb.FetchPageRequest{Uri: httpServer.URL + "/loop"}
		_, err := service.FetchPage(context.Background(), fetchPageRequest)
		grpcrequire.Error(t, codes.Unavailable, err)
	})

	t.Run("caps oversize response body cleanly", func(t *testing.T) {
		service.maxFetchBodyBytes = 1024
		targetURL := httpServer.URL + "/huge"
		fetchPageRequest := &pb.FetchPageRequest{Uri: targetURL}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)

		expectedContent := strings.Repeat("a", 1024)
		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:        fetchedFilePath(fetchedDirectory, targetURL, ".txt"),
			FinalUri:    targetURL,
			StatusCode:  http.StatusOK,
			ContentType: "text/plain",
			SizeBytes:   1024,
			LineCount:   1,
			Content:     expectedContent,
		}, fetchPageResponse)
	})
}

func TestFetchPageBrowserFallback(t *testing.T) {
	const spaShellHTML = `<!doctype html><html><head><title>App</title></head><body><div id="root"></div><script src="/bundle.js"></script></body></html>`
	const renderedHTML = `<!doctype html><html><head><title>Hydrated App</title></head><body><main><h1>Dashboard</h1><p>Hydrated client-side content.</p></main></body></html>`

	httpServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "text/html")
		switch request.URL.Path {
		case "/missing":
			writer.WriteHeader(http.StatusNotFound)
		case "/rate-limited":
			writer.WriteHeader(http.StatusTooManyRequests)
		case "/forbidden":
			writer.WriteHeader(http.StatusForbidden)
		}
		_, _ = writer.Write([]byte(spaShellHTML))
	}))
	defer httpServer.Close()

	t.Run("falls back to browser on 2xx thin JS shell", func(t *testing.T) {
		fakeRenderer := &fakePageRenderer{
			renderedHTML: renderedHTML,
			finalURL:     httpServer.URL + "/app/dashboard",
			statusCode:   http.StatusOK,
		}
		service, fetchedDirectory := newFetchTestService(t, fakeRenderer)

		fetchPageRequest := &pb.FetchPageRequest{
			Uri: httpServer.URL + "/app",
		}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)
		require.Equal(t, 1, fakeRenderer.callCount())

		expectedMarkdown := "# Dashboard\n\nHydrated client-side content.\n"
		expectedFinalURL := httpServer.URL + "/app/dashboard"
		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:              fetchedFilePath(fetchedDirectory, expectedFinalURL, ".md"),
			HtmlPath:          fetchedFilePath(fetchedDirectory, expectedFinalURL, ".html"),
			FinalUri:          expectedFinalURL,
			StatusCode:        http.StatusOK,
			ContentType:       "text/html",
			Title:             "Hydrated App",
			SizeBytes:         int32(len(expectedMarkdown)),
			LineCount:         int32(countContentLines(expectedMarkdown)),
			Outline:           []string{"# Dashboard"},
			Content:           expectedMarkdown,
			RenderedByBrowser: true,
		}, fetchPageResponse)
	})

	t.Run("does not fall back on 403, 404, or 429 HTML", func(t *testing.T) {
		statusCases := []struct {
			path       string
			statusCode int32
		}{
			{path: "/forbidden", statusCode: http.StatusForbidden},
			{path: "/missing", statusCode: http.StatusNotFound},
			{path: "/rate-limited", statusCode: http.StatusTooManyRequests},
		}
		for _, statusCase := range statusCases {
			fakeRenderer := &fakePageRenderer{renderedHTML: renderedHTML}
			service, fetchedDirectory := newFetchTestService(t, fakeRenderer)

			targetURL := httpServer.URL + statusCase.path
			fetchPageRequest := &pb.FetchPageRequest{Uri: targetURL}
			fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
			require.NoError(t, err)
			require.Equal(t, 0, fakeRenderer.callCount())

			grpcrequire.Equal(t, &pb.FetchPageResponse{
				Path:              fetchedFilePath(fetchedDirectory, targetURL, ".md"),
				HtmlPath:          fetchedFilePath(fetchedDirectory, targetURL, ".html"),
				FinalUri:          targetURL,
				StatusCode:        statusCase.statusCode,
				ContentType:       "text/html",
				Title:             "App",
				RenderedByBrowser: false,
			}, fetchPageResponse)
		}
	})

	t.Run("browser failure paths map errors cleanly", func(t *testing.T) {
		errorCases := []struct {
			name         string
			renderErr    error
			expectedCode codes.Code
		}{
			{
				name:         "missing chromium",
				renderErr:    errChromiumNotFound,
				expectedCode: codes.FailedPrecondition,
			},
			{
				name:         "browser timeout",
				renderErr:    context.DeadlineExceeded,
				expectedCode: codes.DeadlineExceeded,
			},
			{
				name:         "generic failure",
				renderErr:    errors.New("cdp target crashed"),
				expectedCode: codes.Internal,
			},
		}

		for _, errorCase := range errorCases {
			t.Run(errorCase.name, func(t *testing.T) {
				fakeRenderer := &fakePageRenderer{renderErr: errorCase.renderErr}
				service, _ := newFetchTestService(t, fakeRenderer)
				fetchPageRequest := &pb.FetchPageRequest{
					Uri: httpServer.URL + "/app",
				}
				_, err := service.FetchPage(context.Background(), fetchPageRequest)
				grpcrequire.Error(t, errorCase.expectedCode, err)
			})
		}
	})
}

func newExternalHostTestTransport(serverAddress string) *http.Transport {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	return &http.Transport{
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, serverAddress)
		},
	}
}

func TestIsLoopbackHost(t *testing.T) {
	testCases := []struct {
		host     string
		expected bool
	}{
		{host: "localhost", expected: true},
		{host: "localhost:3000", expected: true},
		{host: "api.localhost:8080", expected: true},
		{host: "LOCALHOST.", expected: true},
		{host: "127.0.0.1", expected: true},
		{host: "127.0.0.1:8080", expected: true},
		{host: "127.0.0.2", expected: true},
		{host: "::1", expected: true},
		{host: "[::1]:8080", expected: true},
		{host: "example.com", expected: false},
		{host: "example.com:443", expected: false},
		{host: "notlocalhost.com", expected: false},
		{host: "10.0.0.1:8080", expected: false},
	}
	for _, testCase := range testCases {
		require.Equal(t, testCase.expected, isLoopbackHost(testCase.host), testCase.host)
	}
}

func TestFetchPageExternalCacheAndLoopbackBypass(t *testing.T) {
	var requestCount atomic.Int32
	httpServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		count := requestCount.Add(1)
		writer.Header().Set("Content-Type", "text/plain")
		if request.URL.Path == "/rate-limited" {
			writer.WriteHeader(http.StatusTooManyRequests)
		}
		_, _ = fmt.Fprintf(writer, "response-%d\n", count)
	}))
	defer httpServer.Close()

	service, fetchedDirectory := newFetchTestService(t, &fakePageRenderer{})
	service.httpTransport = newExternalHostTestTransport(httpServer.Listener.Addr().String())
	service.externalHostMinInterval = 0
	service.fetchCacheTTL = 80 * time.Millisecond

	t.Run("caches external 2xx response and serves subsequent call from cache", func(t *testing.T) {
		requestCount.Store(0)
		targetURL := "http://example.com/cached"
		fetchPageRequest := &pb.FetchPageRequest{Uri: targetURL}

		firstResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)
		secondResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)

		require.Equal(t, int32(1), requestCount.Load())
		expectedResponse := &pb.FetchPageResponse{
			Path:        fetchedFilePath(fetchedDirectory, targetURL, ".txt"),
			FinalUri:    targetURL,
			StatusCode:  http.StatusOK,
			ContentType: "text/plain",
			SizeBytes:   11,
			LineCount:   1,
			Content:     "response-1\n",
		}
		grpcrequire.Equal(t, expectedResponse, firstResponse)
		grpcrequire.Equal(t, expectedResponse, secondResponse)

		// After TTL expires, the next request fetches fresh content.
		time.Sleep(100 * time.Millisecond)
		thirdResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)
		require.Equal(t, int32(2), requestCount.Load())
		expectedRefreshed := &pb.FetchPageResponse{
			Path:        fetchedFilePath(fetchedDirectory, targetURL, ".txt"),
			FinalUri:    targetURL,
			StatusCode:  http.StatusOK,
			ContentType: "text/plain",
			SizeBytes:   11,
			LineCount:   1,
			Content:     "response-2\n",
		}
		grpcrequire.Equal(t, expectedRefreshed, thirdResponse)
	})

	t.Run("does not cache non-2xx external responses", func(t *testing.T) {
		requestCount.Store(0)
		targetURL := "http://example.com/rate-limited"
		fetchPageRequest := &pb.FetchPageRequest{Uri: targetURL}

		_, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)
		_, err = service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)
		require.Equal(t, int32(2), requestCount.Load())
	})

	t.Run("never caches loopback hosts", func(t *testing.T) {
		requestCount.Store(0)
		targetURL := httpServer.URL + "/dev"
		fetchPageRequest := &pb.FetchPageRequest{Uri: targetURL}

		firstResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)
		secondResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)

		require.Equal(t, int32(2), requestCount.Load())
		require.NotEqual(t, firstResponse.GetContent(), secondResponse.GetContent())
	})
}

func TestFetchPageExternalHostPacingAndLoopbackBypass(t *testing.T) {
	var mutex sync.Mutex
	var arrivalTimes []time.Time

	httpServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		mutex.Lock()
		arrivalTimes = append(arrivalTimes, time.Now())
		mutex.Unlock()
		writer.Header().Set("Content-Type", "text/plain")
		_, _ = writer.Write([]byte("ok\n"))
	}))
	defer httpServer.Close()

	service, _ := newFetchTestService(t, &fakePageRenderer{})
	service.httpTransport = newExternalHostTestTransport(httpServer.Listener.Addr().String())
	service.fetchCacheTTL = 0

	t.Run("spaces consecutive requests to the same external host", func(t *testing.T) {
		service.externalHostMinInterval = 50 * time.Millisecond
		mutex.Lock()
		arrivalTimes = nil
		mutex.Unlock()

		firstRequest := &pb.FetchPageRequest{Uri: "http://example.com/one"}
		secondRequest := &pb.FetchPageRequest{Uri: "http://example.com/two"}
		_, err := service.FetchPage(context.Background(), firstRequest)
		require.NoError(t, err)
		_, err = service.FetchPage(context.Background(), secondRequest)
		require.NoError(t, err)

		mutex.Lock()
		require.Len(t, arrivalTimes, 2)
		gap := arrivalTimes[1].Sub(arrivalTimes[0])
		mutex.Unlock()
		require.GreaterOrEqual(t, gap, 40*time.Millisecond)
	})

	t.Run("cancelling context aborts pacing wait", func(t *testing.T) {
		service.externalHostMinInterval = 5 * time.Second
		firstRequest := &pb.FetchPageRequest{Uri: "http://paced-cancel.example/one"}
		_, err := service.FetchPage(context.Background(), firstRequest)
		require.NoError(t, err)

		cancelledCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		secondRequest := &pb.FetchPageRequest{Uri: "http://paced-cancel.example/two"}
		_, err = service.FetchPage(cancelledCtx, secondRequest)
		grpcrequire.Error(t, codes.DeadlineExceeded, err)
	})

	t.Run("loopback hosts bypass pacing completely", func(t *testing.T) {
		service.externalHostMinInterval = 10 * time.Second
		start := time.Now()
		firstRequest := &pb.FetchPageRequest{Uri: httpServer.URL + "/local-1"}
		secondRequest := &pb.FetchPageRequest{Uri: httpServer.URL + "/local-2"}
		_, err := service.FetchPage(context.Background(), firstRequest)
		require.NoError(t, err)
		_, err = service.FetchPage(context.Background(), secondRequest)
		require.NoError(t, err)
		require.Less(t, time.Since(start), time.Second)
	})
}

func TestFetchPageLiveChromium(t *testing.T) {
	if _, err := findChromiumBinary(); err != nil {
		t.Skipf("skipping live chromium test: %v", err)
	}

	const jsRenderedPage = `<!doctype html>
<html>
<head><title>Initial Shell</title></head>
<body>
  <div id="root"></div>
  <noscript>Please enable JavaScript to view this page.</noscript>
  <script>
    document.title = "Live Rendered Page";
    document.getElementById("root").innerHTML =
      "<main><h1>Client Rendered Heading</h1>" +
      "<p>webdriver=" + String(navigator.webdriver) + " ua=" + navigator.userAgent + "</p></main>";
  </script>
</body>
</html>`

	var mutex sync.Mutex
	var observedUserAgents []string
	httpServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		mutex.Lock()
		observedUserAgents = append(observedUserAgents, request.Header.Get("User-Agent"))
		mutex.Unlock()
		writer.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = writer.Write([]byte(jsRenderedPage))
	}))
	defer httpServer.Close()

	service, fetchedDirectory := newFetchTestService(t, nil)

	targetURL := httpServer.URL + "/spa"
	fetchPageRequest := &pb.FetchPageRequest{
		Uri: targetURL,
	}
	fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
	require.NoError(t, err)

	expectedMarkdown := fmt.Sprintf("# Client Rendered Heading\n\nwebdriver=false ua=%s\n", defaultBrowserUserAgent)
	expectedResponse := &pb.FetchPageResponse{
		Path:              fetchedFilePath(fetchedDirectory, targetURL, ".md"),
		HtmlPath:          fetchedFilePath(fetchedDirectory, targetURL, ".html"),
		FinalUri:          targetURL,
		StatusCode:        http.StatusOK,
		ContentType:       "text/html",
		Title:             "Live Rendered Page",
		SizeBytes:         int32(len(expectedMarkdown)),
		LineCount:         int32(countContentLines(expectedMarkdown)),
		Outline:           []string{"# Client Rendered Heading"},
		Content:           expectedMarkdown,
		Truncated:         false,
		RenderedByBrowser: true,
	}
	grpcrequire.Equal(t, expectedResponse, fetchPageResponse)
	require.NotContains(t, fetchPageResponse.GetContent(), "HeadlessChrome")

	// Verify a second thin JS-shell URL reuses the live shared Chromium process.
	secondURL := httpServer.URL + "/spa-second"
	secondRequest := &pb.FetchPageRequest{
		Uri: secondURL,
	}
	secondResponse, err := service.FetchPage(context.Background(), secondRequest)
	require.NoError(t, err)
	expectedSecondResponse := &pb.FetchPageResponse{
		Path:              fetchedFilePath(fetchedDirectory, secondURL, ".md"),
		HtmlPath:          fetchedFilePath(fetchedDirectory, secondURL, ".html"),
		FinalUri:          secondURL,
		StatusCode:        http.StatusOK,
		ContentType:       "text/html",
		Title:             "Live Rendered Page",
		SizeBytes:         int32(len(expectedMarkdown)),
		LineCount:         int32(countContentLines(expectedMarkdown)),
		Outline:           []string{"# Client Rendered Heading"},
		Content:           expectedMarkdown,
		Truncated:         false,
		RenderedByBrowser: true,
	}
	grpcrequire.Equal(t, expectedSecondResponse, secondResponse)

	mutex.Lock()
	defer mutex.Unlock()
	require.NotEmpty(t, observedUserAgents)
	for _, observedUserAgent := range observedUserAgents {
		require.Equal(t, defaultBrowserUserAgent, observedUserAgent)
		require.NotContains(t, observedUserAgent, "HeadlessChrome")
	}
}

func TestFetchPageSSRFAndBrowserLimitErrors(t *testing.T) {
	httpServer := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/redirect-file":
			responseWriter.Header().Set("Location", "file:///etc/passwd")
			responseWriter.WriteHeader(http.StatusFound)
		case "/shell":
			responseWriter.Header().Set("Content-Type", "text/html")
			_, _ = responseWriter.Write([]byte(`<!doctype html><html><body><div id="root"></div><script>window.x=1;</script></body></html>`))
		default:
			_, _ = responseWriter.Write([]byte("secret"))
		}
	}))
	defer httpServer.Close()

	t.Run("blocks loopback, metadata, and private IPs when blockPrivateIPs is enabled", func(t *testing.T) {
		service, err := New(&Opts{Directory: t.TempDir(), BlockPrivateIPs: true})
		require.NoError(t, err)
		service.fetchedDir = t.TempDir()
		t.Cleanup(func() { service.chromium.shutdown() })

		for _, blockedURI := range []string{
			httpServer.URL + "/secret",
			"http://127.0.0.1:8080/secret",
			"http://[::1]:8080/secret",
			"http://localhost:8080/secret",
			"http://169.254.169.254/latest/meta-data/",
			"http://10.0.0.1/internal",
			"http://192.168.1.1/internal",
		} {
			fetchPageRequest := &pb.FetchPageRequest{Uri: blockedURI}
			_, err := service.FetchPage(context.Background(), fetchPageRequest)
			grpcrequire.Error(t, codes.PermissionDenied, err)
		}
	})

	t.Run("rejects redirect to non-http scheme", func(t *testing.T) {
		service, _ := newFetchTestService(t, &fakePageRenderer{})
		fetchPageRequest := &pb.FetchPageRequest{Uri: httpServer.URL + "/redirect-file"}
		_, err := service.FetchPage(context.Background(), fetchPageRequest)
		grpcrequire.Error(t, codes.Unavailable, err)
	})

	t.Run("maps browser SSRF, tab limit, and response size errors to gRPC codes", func(t *testing.T) {
		for _, testCase := range []struct {
			name         string
			renderErr    error
			expectedCode codes.Code
		}{
			{
				name:         "blocked address",
				renderErr:    fmt.Errorf("%w: 169.254.169.254", ssrf.ErrBlockedAddress),
				expectedCode: codes.PermissionDenied,
			},
			{
				name:         "too many browser tabs",
				renderErr:    fmt.Errorf("%w (4)", errTooManyBrowserTabs),
				expectedCode: codes.ResourceExhausted,
			},
			{
				name:         "rendered response too large",
				renderErr:    fmt.Errorf("%w: 2048 bytes exceeds limit of 1024 bytes", errBrowserResponseTooLarge),
				expectedCode: codes.ResourceExhausted,
			},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				service, _ := newFetchTestService(t, &fakePageRenderer{renderErr: testCase.renderErr})
				fetchPageRequest := &pb.FetchPageRequest{Uri: httpServer.URL + "/shell"}
				_, err := service.FetchPage(context.Background(), fetchPageRequest)
				grpcrequire.Error(t, testCase.expectedCode, err)
			})
		}
	})
}
