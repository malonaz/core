package grpc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/require"
)

func TestForwardResponseOptionHTTPHeadersForwarder(t *testing.T) {
	testCases := []struct {
		name               string
		headerToValue      map[string]string
		expectedStatusCode int
	}{
		{
			name:               "no headers",
			expectedStatusCode: http.StatusOK,
		},
		{
			name:               "cache control only",
			headerToValue:      map[string]string{HTTPHeaderCacheControl: "private, max-age=60"},
			expectedStatusCode: http.StatusOK,
		},
		{
			name:               "location only",
			headerToValue:      map[string]string{HTTPHeaderLocation: "https://example.com/file"},
			expectedStatusCode: http.StatusFound,
		},
		{
			name: "location and cache control",
			headerToValue: map[string]string{
				HTTPHeaderLocation:     "https://example.com/file",
				HTTPHeaderCacheControl: "private, max-age=60",
			},
			expectedStatusCode: http.StatusFound,
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			// The forwarder ranges over a map: repeat so every iteration order is exercised.
			for range 100 {
				responseRecorder := httptest.NewRecorder()
				for key, value := range testCase.headerToValue {
					responseRecorder.Header().Set(runtime.MetadataHeaderPrefix+key, value)
				}
				require.NoError(t, forwardResponseOptionHTTPHeadersForwarder(context.Background(), responseRecorder, nil))

				// Result reports the headers as they were when the status was written.
				response := responseRecorder.Result()
				require.Equal(t, testCase.expectedStatusCode, response.StatusCode)
				for key, value := range testCase.headerToValue {
					require.Equal(t, value, response.Header.Get(key))
				}
			}
		})
	}
}

func TestSecurityOptionsIgnoreHTTPMethodOverride(t *testing.T) {
	mux := runtime.NewServeMux(withSecurityOptions()...)
	calledMethod := ""
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		require.NoError(t, mux.HandlePath(method, "/v1/things/{id}", func(w http.ResponseWriter, r *http.Request, _ map[string]string) {
			calledMethod = r.Method
			w.WriteHeader(http.StatusOK)
		}))
	}

	request := httptest.NewRequest(http.MethodPost, "/v1/things/1", strings.NewReader("a=b"))
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	request.Header.Set("X-HTTP-Method-Override", http.MethodDelete)
	mux.ServeHTTP(httptest.NewRecorder(), request)

	// The form POST falls back to GET only: the override must never reach the DELETE handler.
	require.NotEqual(t, http.MethodDelete, calledMethod)
}

func TestRoutingErrorHandler(t *testing.T) {
	mux := runtime.NewServeMux(runtime.WithRoutingErrorHandler(routingErrorHandler))
	require.NoError(t, mux.HandlePath(http.MethodGet, "/v1/things/{id}", func(w http.ResponseWriter, _ *http.Request, _ map[string]string) {
		w.WriteHeader(http.StatusOK)
	}))
	for _, testCase := range []struct {
		method, path string
		statusCode   int
	}{
		{http.MethodGet, "/v1/things/1", http.StatusOK},
		{http.MethodHead, "/v1/things/1", http.StatusMethodNotAllowed},
		{http.MethodOptions, "/v1/things/1", http.StatusMethodNotAllowed},
		{http.MethodDelete, "/v1/things/1", http.StatusMethodNotAllowed},
		{http.MethodGet, "/v1/nothing", http.StatusNotFound},
	} {
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, httptest.NewRequest(testCase.method, testCase.path, nil))
		require.Equal(t, testCase.statusCode, recorder.Code, "%s %s", testCase.method, testCase.path)
	}
}

func TestNoIndex(t *testing.T) {
	testCases := []struct {
		name            string
		method          string
		headerToValue   map[string]string
		statusCode      int
		expectPreflight bool
	}{
		{
			name:       "ok",
			method:     http.MethodGet,
			statusCode: http.StatusOK,
		},
		{
			name:       "redirect",
			method:     http.MethodGet,
			statusCode: http.StatusFound,
		},
		{
			name:       "forbidden",
			method:     http.MethodGet,
			statusCode: http.StatusForbidden,
		},
		{
			name:   "cors preflight",
			method: http.MethodOptions,
			headerToValue: map[string]string{
				"Origin":                        "https://example.com",
				"Access-Control-Request-Method": http.MethodGet,
			},
			statusCode:      http.StatusOK,
			expectPreflight: true,
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			nextCalled := false
			handler := noIndex(allowCORS(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				nextCalled = true
				w.WriteHeader(testCase.statusCode)
			})))
			request := httptest.NewRequest(testCase.method, "/v1/test", nil)
			for key, value := range testCase.headerToValue {
				request.Header.Set(key, value)
			}
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)

			response := recorder.Result()
			require.Equal(t, !testCase.expectPreflight, nextCalled)
			require.Equal(t, testCase.statusCode, response.StatusCode)
			require.Equal(t, "noindex, nofollow, noarchive", response.Header.Get("X-Robots-Tag"))
		})
	}
}
