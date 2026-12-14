package workspace_service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

type fakePageRenderer struct {
	mutex        sync.Mutex
	calls        []string
	renderedHTML string
	finalURL     string
	statusCode   int
	renderErr    error
}

func (f *fakePageRenderer) renderHTML(ctx context.Context, rawURL string, timeout time.Duration) (string, string, int, error) {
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

	httpServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		require.Equal(t, fetchUserAgent, request.Header.Get("User-Agent"))
		writer.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = writer.Write([]byte(rawHTML))
	}))
	defer httpServer.Close()

	fakeRenderer := &fakePageRenderer{}
	service, fetchedDirectory := newFetchTestService(t, fakeRenderer)

	targetURL := httpServer.URL + "/docs/guide"
	fetchPageRequest := &pb.FetchPageRequest{Url: targetURL}
	fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
	require.NoError(t, err)
	require.Equal(t, 0, fakeRenderer.callCount())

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
		FinalUrl:          targetURL,
		StatusCode:        http.StatusOK,
		ContentType:       "text/html",
		Title:             "Workspace Guide",
		Bytes:             int32(len(expectedMarkdown)),
		Lines:             int32(countContentLines(expectedMarkdown)),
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
		Url:        httpServer.URL,
		RenderMode: workspacepb.RenderMode_RENDER_MODE_STATIC,
	}
	fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
	require.NoError(t, err)

	expectedMarkdown := "# Body Heading\n\nPrimary paragraph with enough words to represent meaningful static content without any script tags at all.\n"
	expectedResponse := &pb.FetchPageResponse{
		Path:        fetchedFilePath(fetchedDirectory, httpServer.URL, ".md"),
		HtmlPath:    fetchedFilePath(fetchedDirectory, httpServer.URL, ".html"),
		FinalUrl:    httpServer.URL,
		StatusCode:  http.StatusOK,
		ContentType: "text/html",
		Title:       "Plain Body",
		Bytes:       int32(len(expectedMarkdown)),
		Lines:       int32(countContentLines(expectedMarkdown)),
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
	fetchPageRequest := &pb.FetchPageRequest{Url: targetURL}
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
		FinalUrl:    targetURL,
		StatusCode:  http.StatusOK,
		ContentType: "text/html",
		Title:       "Long Page",
		Bytes:       int32(len(savedMarkdown)),
		Lines:       int32(countContentLines(savedMarkdown)),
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
		fetchPageRequest := &pb.FetchPageRequest{Url: targetURL}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)

		expectedContent := "{\"status\":\"ok\",\"count\":3}\n"
		expectedPath := fetchedFilePath(fetchedDirectory, targetURL, ".json")
		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:        expectedPath,
			FinalUrl:    targetURL,
			StatusCode:  http.StatusOK,
			ContentType: "application/json",
			Bytes:       int32(len(expectedContent)),
			Lines:       1,
			Content:     expectedContent,
		}, fetchPageResponse)

		savedBytes, err := os.ReadFile(expectedPath)
		require.NoError(t, err)
		require.Equal(t, expectedContent, string(savedBytes))
	})

	t.Run("plain text response", func(t *testing.T) {
		targetURL := httpServer.URL + "/notes"
		fetchPageRequest := &pb.FetchPageRequest{Url: targetURL}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)

		expectedContent := "line one\nline two\n"
		expectedPath := fetchedFilePath(fetchedDirectory, targetURL, ".txt")
		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:        expectedPath,
			FinalUrl:    targetURL,
			StatusCode:  http.StatusOK,
			ContentType: "text/plain",
			Bytes:       int32(len(expectedContent)),
			Lines:       2,
			Content:     expectedContent,
		}, fetchPageResponse)
	})

	t.Run("plus-xml response", func(t *testing.T) {
		targetURL := httpServer.URL + "/feed"
		fetchPageRequest := &pb.FetchPageRequest{Url: targetURL}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)

		expectedContent := "<feed><title>Updates</title></feed>"
		expectedPath := fetchedFilePath(fetchedDirectory, targetURL, ".xml")
		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:        expectedPath,
			FinalUrl:    targetURL,
			StatusCode:  http.StatusOK,
			ContentType: "application/atom+xml",
			Bytes:       int32(len(expectedContent)),
			Lines:       1,
			Content:     expectedContent,
		}, fetchPageResponse)
	})

	for _, binaryPath := range []string{"/image", "/doc", "/blob"} {
		t.Run("rejects binary "+binaryPath, func(t *testing.T) {
			fetchPageRequest := &pb.FetchPageRequest{Url: httpServer.URL + binaryPath}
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
		{name: "missing scheme", request: &pb.FetchPageRequest{Url: "example.com/page"}},
		{name: "ftp scheme", request: &pb.FetchPageRequest{Url: "ftp://example.com/file"}},
		{name: "file scheme", request: &pb.FetchPageRequest{Url: "file:///etc/passwd"}},
		{name: "missing host", request: &pb.FetchPageRequest{Url: "https:///only-path"}},
		{name: "negative timeout", request: &pb.FetchPageRequest{Url: "https://example.com", TimeoutSeconds: -1}},
		{name: "excessive timeout", request: &pb.FetchPageRequest{Url: "https://example.com", TimeoutSeconds: 121}},
		{name: "unknown render mode", request: &pb.FetchPageRequest{Url: "https://example.com", RenderMode: workspacepb.RenderMode(99)}},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := service.FetchPage(context.Background(), testCase.request)
			grpcrequire.Error(t, codes.InvalidArgument, err)
		})
	}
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
		fetchPageRequest := &pb.FetchPageRequest{Url: httpServer.URL + "/start"}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)

		expectedFinalURL := httpServer.URL + "/final"
		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:        fetchedFilePath(fetchedDirectory, expectedFinalURL, ".txt"),
			FinalUrl:    expectedFinalURL,
			StatusCode:  http.StatusOK,
			ContentType: "text/plain",
			Bytes:       8,
			Lines:       1,
			Content:     "arrived\n",
		}, fetchPageResponse)
	})

	t.Run("stops after redirect limit", func(t *testing.T) {
		fetchPageRequest := &pb.FetchPageRequest{Url: httpServer.URL + "/loop"}
		_, err := service.FetchPage(context.Background(), fetchPageRequest)
		grpcrequire.Error(t, codes.Unavailable, err)
	})

	t.Run("caps oversize response body cleanly", func(t *testing.T) {
		service.maxFetchBodyBytes = 1024
		targetURL := httpServer.URL + "/huge"
		fetchPageRequest := &pb.FetchPageRequest{Url: targetURL}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)

		expectedContent := strings.Repeat("a", 1024)
		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:        fetchedFilePath(fetchedDirectory, targetURL, ".txt"),
			FinalUrl:    targetURL,
			StatusCode:  http.StatusOK,
			ContentType: "text/plain",
			Bytes:       1024,
			Lines:       1,
			Content:     expectedContent,
		}, fetchPageResponse)
	})
}

func TestFetchPageRenderModesAndFallback(t *testing.T) {
	const spaShellHTML = `<!doctype html><html><head><title>App</title></head><body><div id="root"></div><script src="/bundle.js"></script></body></html>`
	const renderedHTML = `<!doctype html><html><head><title>Hydrated App</title></head><body><main><h1>Dashboard</h1><p>Hydrated client-side content.</p></main></body></html>`

	httpServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "text/html")
		if request.URL.Path == "/missing" {
			writer.WriteHeader(http.StatusNotFound)
		}
		_, _ = writer.Write([]byte(spaShellHTML))
	}))
	defer httpServer.Close()

	t.Run("AUTO falls back to browser on thin JS shell", func(t *testing.T) {
		fakeRenderer := &fakePageRenderer{
			renderedHTML: renderedHTML,
			finalURL:     httpServer.URL + "/app/dashboard",
			statusCode:   http.StatusOK,
		}
		service, fetchedDirectory := newFetchTestService(t, fakeRenderer)

		fetchPageRequest := &pb.FetchPageRequest{
			Url:        httpServer.URL + "/app",
			RenderMode: workspacepb.RenderMode_RENDER_MODE_AUTO,
		}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)
		require.Equal(t, 1, fakeRenderer.callCount())

		expectedMarkdown := "# Dashboard\n\nHydrated client-side content.\n"
		expectedFinalURL := httpServer.URL + "/app/dashboard"
		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:              fetchedFilePath(fetchedDirectory, expectedFinalURL, ".md"),
			HtmlPath:          fetchedFilePath(fetchedDirectory, expectedFinalURL, ".html"),
			FinalUrl:          expectedFinalURL,
			StatusCode:        http.StatusOK,
			ContentType:       "text/html",
			Title:             "Hydrated App",
			Bytes:             int32(len(expectedMarkdown)),
			Lines:             int32(countContentLines(expectedMarkdown)),
			Outline:           []string{"# Dashboard"},
			Content:           expectedMarkdown,
			RenderedByBrowser: true,
		}, fetchPageResponse)
	})

	t.Run("AUTO does not fall back on non-2xx HTML", func(t *testing.T) {
		fakeRenderer := &fakePageRenderer{renderedHTML: renderedHTML}
		service, fetchedDirectory := newFetchTestService(t, fakeRenderer)

		targetURL := httpServer.URL + "/missing"
		fetchPageRequest := &pb.FetchPageRequest{Url: targetURL}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)
		require.Equal(t, 0, fakeRenderer.callCount())

		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:              fetchedFilePath(fetchedDirectory, targetURL, ".md"),
			HtmlPath:          fetchedFilePath(fetchedDirectory, targetURL, ".html"),
			FinalUrl:          targetURL,
			StatusCode:        http.StatusNotFound,
			ContentType:       "text/html",
			Title:             "App",
			RenderedByBrowser: false,
		}, fetchPageResponse)
	})

	t.Run("STATIC never calls browser even on thin JS shell", func(t *testing.T) {
		fakeRenderer := &fakePageRenderer{renderedHTML: renderedHTML}
		service, fetchedDirectory := newFetchTestService(t, fakeRenderer)

		targetURL := httpServer.URL + "/app"
		fetchPageRequest := &pb.FetchPageRequest{
			Url:        targetURL,
			RenderMode: workspacepb.RenderMode_RENDER_MODE_STATIC,
		}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)
		require.Equal(t, 0, fakeRenderer.callCount())

		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:              fetchedFilePath(fetchedDirectory, targetURL, ".md"),
			HtmlPath:          fetchedFilePath(fetchedDirectory, targetURL, ".html"),
			FinalUrl:          targetURL,
			StatusCode:        http.StatusOK,
			ContentType:       "text/html",
			Title:             "App",
			RenderedByBrowser: false,
		}, fetchPageResponse)
	})

	t.Run("BROWSER calls renderer directly without static HTTP", func(t *testing.T) {
		fakeRenderer := &fakePageRenderer{
			renderedHTML: renderedHTML,
			finalURL:     "http://127.0.0.1:9999/direct",
			statusCode:   http.StatusOK,
		}
		service, fetchedDirectory := newFetchTestService(t, fakeRenderer)

		fetchPageRequest := &pb.FetchPageRequest{
			Url:        "http://127.0.0.1:9999/direct",
			RenderMode: workspacepb.RenderMode_RENDER_MODE_BROWSER,
		}
		fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
		require.NoError(t, err)
		require.Equal(t, 1, fakeRenderer.callCount())

		expectedMarkdown := "# Dashboard\n\nHydrated client-side content.\n"
		grpcrequire.Equal(t, &pb.FetchPageResponse{
			Path:              fetchedFilePath(fetchedDirectory, "http://127.0.0.1:9999/direct", ".md"),
			HtmlPath:          fetchedFilePath(fetchedDirectory, "http://127.0.0.1:9999/direct", ".html"),
			FinalUrl:          "http://127.0.0.1:9999/direct",
			StatusCode:        http.StatusOK,
			ContentType:       "text/html",
			Title:             "Hydrated App",
			Bytes:             int32(len(expectedMarkdown)),
			Lines:             int32(countContentLines(expectedMarkdown)),
			Outline:           []string{"# Dashboard"},
			Content:           expectedMarkdown,
			RenderedByBrowser: true,
		}, fetchPageResponse)
	})

	t.Run("browser failure paths map errors cleanly", func(t *testing.T) {
		errorCases := []struct {
			name         string
			renderErr    error
			renderMode   workspacepb.RenderMode
			expectedCode codes.Code
		}{
			{
				name:         "AUTO fallback missing chromium",
				renderErr:    errChromiumNotFound,
				renderMode:   workspacepb.RenderMode_RENDER_MODE_AUTO,
				expectedCode: codes.FailedPrecondition,
			},
			{
				name:         "BROWSER timeout",
				renderErr:    context.DeadlineExceeded,
				renderMode:   workspacepb.RenderMode_RENDER_MODE_BROWSER,
				expectedCode: codes.DeadlineExceeded,
			},
			{
				name:         "BROWSER generic failure",
				renderErr:    errors.New("cdp target crashed"),
				renderMode:   workspacepb.RenderMode_RENDER_MODE_BROWSER,
				expectedCode: codes.Internal,
			},
		}

		for _, errorCase := range errorCases {
			t.Run(errorCase.name, func(t *testing.T) {
				fakeRenderer := &fakePageRenderer{renderErr: errorCase.renderErr}
				service, _ := newFetchTestService(t, fakeRenderer)
				fetchPageRequest := &pb.FetchPageRequest{
					Url:        httpServer.URL + "/app",
					RenderMode: errorCase.renderMode,
				}
				_, err := service.FetchPage(context.Background(), fetchPageRequest)
				grpcrequire.Error(t, errorCase.expectedCode, err)
			})
		}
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
      "<main><h1>Client Rendered Heading</h1><p>This paragraph was created dynamically by JavaScript inside headless Chromium.</p></main>";
  </script>
</body>
</html>`

	httpServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = writer.Write([]byte(jsRenderedPage))
	}))
	defer httpServer.Close()

	service, fetchedDirectory := newFetchTestService(t, nil)

	targetURL := httpServer.URL + "/spa"
	fetchPageRequest := &pb.FetchPageRequest{
		Url:            targetURL,
		RenderMode:     workspacepb.RenderMode_RENDER_MODE_AUTO,
		TimeoutSeconds: 30,
	}
	fetchPageResponse, err := service.FetchPage(context.Background(), fetchPageRequest)
	require.NoError(t, err)

	expectedMarkdown := "# Client Rendered Heading\n\nThis paragraph was created dynamically by JavaScript inside headless Chromium.\n"
	expectedResponse := &pb.FetchPageResponse{
		Path:              fetchedFilePath(fetchedDirectory, targetURL, ".md"),
		HtmlPath:          fetchedFilePath(fetchedDirectory, targetURL, ".html"),
		FinalUrl:          targetURL,
		StatusCode:        http.StatusOK,
		ContentType:       "text/html",
		Title:             "Live Rendered Page",
		Bytes:             int32(len(expectedMarkdown)),
		Lines:             int32(countContentLines(expectedMarkdown)),
		Outline:           []string{"# Client Rendered Heading"},
		Content:           expectedMarkdown,
		Truncated:         false,
		RenderedByBrowser: true,
	}
	grpcrequire.Equal(t, expectedResponse, fetchPageResponse)

	// Verify a second call reuses the live shared Chromium process via RENDER_MODE_BROWSER.
	secondURL := httpServer.URL + "/spa-direct"
	secondRequest := &pb.FetchPageRequest{
		Url:            secondURL,
		RenderMode:     workspacepb.RenderMode_RENDER_MODE_BROWSER,
		TimeoutSeconds: 30,
	}
	secondResponse, err := service.FetchPage(context.Background(), secondRequest)
	require.NoError(t, err)
	expectedSecondResponse := &pb.FetchPageResponse{
		Path:              fetchedFilePath(fetchedDirectory, secondURL, ".md"),
		HtmlPath:          fetchedFilePath(fetchedDirectory, secondURL, ".html"),
		FinalUrl:          secondURL,
		StatusCode:        http.StatusOK,
		ContentType:       "text/html",
		Title:             "Live Rendered Page",
		Bytes:             int32(len(expectedMarkdown)),
		Lines:             int32(countContentLines(expectedMarkdown)),
		Outline:           []string{"# Client Rendered Heading"},
		Content:           expectedMarkdown,
		Truncated:         false,
		RenderedByBrowser: true,
	}
	grpcrequire.Equal(t, expectedSecondResponse, secondResponse)
}
