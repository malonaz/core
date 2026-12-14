package workspace_gateway_service

import (
	"compress/gzip"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

const previewMinGzipBytes = 256

var previewGzipWriterPool = sync.Pool{
	New: func() any {
		writer, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
		return writer
	},
}

var compressibleMediaTypeSet = map[string]bool{
	"application/javascript":   true,
	"application/x-javascript": true,
	"application/json":         true,
	"application/xml":          true,
	"application/wasm":         true,
	"image/svg+xml":            true,
	"font/ttf":                 true,
	"font/otf":                 true,
}

type previewGzipResponseWriter struct {
	http.ResponseWriter
	wroteHeader bool
	compressing bool
	gzipWriter  *gzip.Writer
}

func shouldTryPreviewGzip(request *http.Request) bool {
	if request.Method == http.MethodHead || request.Header.Get("Range") != "" {
		return false
	}
	return acceptsGzip(request.Header)
}

func acceptsGzip(header http.Header) bool {
	for _, value := range header.Values("Accept-Encoding") {
		for _, item := range strings.Split(value, ",") {
			encoding, params, hasParams := strings.Cut(strings.TrimSpace(item), ";")
			if !strings.EqualFold(strings.TrimSpace(encoding), "gzip") {
				continue
			}
			if !hasParams {
				return true
			}
			if qualityAllows(params) {
				return true
			}
		}
	}
	return false
}

func qualityAllows(params string) bool {
	for _, part := range strings.Split(params, ";") {
		key, rawValue, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || !strings.EqualFold(strings.TrimSpace(key), "q") {
			continue
		}
		quality, err := strconv.ParseFloat(strings.TrimSpace(rawValue), 64)
		if err != nil {
			return false
		}
		return quality > 0
	}
	return true
}

func isCompressibleContentType(contentType string) bool {
	if contentType == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		mediaType, _, _ = strings.Cut(strings.TrimSpace(contentType), ";")
		mediaType = strings.ToLower(strings.TrimSpace(mediaType))
	}
	if mediaType == "text/event-stream" {
		return false
	}
	if strings.HasPrefix(mediaType, "text/") {
		return true
	}
	if compressibleMediaTypeSet[mediaType] {
		return true
	}
	return strings.HasSuffix(mediaType, "+json") || strings.HasSuffix(mediaType, "+xml")
}

func addVaryAcceptEncoding(header http.Header) {
	for _, existing := range header.Values("Vary") {
		for _, token := range strings.Split(existing, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "Accept-Encoding") {
				return
			}
		}
	}
	header.Add("Vary", "Accept-Encoding")
}

func weakenStrongETag(header http.Header) {
	etag := header.Get("ETag")
	if strings.HasPrefix(etag, "\"") {
		header.Set("ETag", "W/"+etag)
	}
}

func (writer *previewGzipResponseWriter) WriteHeader(statusCode int) {
	if writer.wroteHeader {
		return
	}
	if statusCode >= 100 && statusCode <= 199 && statusCode != http.StatusSwitchingProtocols {
		writer.ResponseWriter.WriteHeader(statusCode)
		return
	}
	writer.wroteHeader = true

	header := writer.Header()
	compressible := isCompressibleContentType(header.Get("Content-Type"))
	if compressible {
		addVaryAcceptEncoding(header)
	}

	if compressible &&
		statusCode >= http.StatusOK &&
		statusCode != http.StatusNoContent &&
		statusCode != http.StatusNotModified &&
		statusCode != http.StatusPartialContent &&
		header.Get("Content-Encoding") == "" &&
		header.Get("Upgrade") == "" &&
		!belowMinGzipLength(header.Get("Content-Length")) {
		header.Del("Content-Length")
		header.Set("Content-Encoding", "gzip")
		weakenStrongETag(header)

		pooled := previewGzipWriterPool.Get().(*gzip.Writer)
		pooled.Reset(writer.ResponseWriter)
		writer.gzipWriter = pooled
		writer.compressing = true
	}

	writer.ResponseWriter.WriteHeader(statusCode)
}

func belowMinGzipLength(contentLength string) bool {
	if contentLength == "" {
		return false
	}
	length, err := strconv.ParseInt(strings.TrimSpace(contentLength), 10, 64)
	if err != nil {
		return false
	}
	return length >= 0 && length < previewMinGzipBytes
}

func (writer *previewGzipResponseWriter) Write(data []byte) (int, error) {
	if !writer.wroteHeader {
		writer.WriteHeader(http.StatusOK)
	}
	if writer.compressing {
		return writer.gzipWriter.Write(data)
	}
	return writer.ResponseWriter.Write(data)
}

func (writer *previewGzipResponseWriter) Flush() {
	if writer.compressing && writer.gzipWriter != nil {
		_ = writer.gzipWriter.Flush()
	}
	_ = http.NewResponseController(writer.ResponseWriter).Flush()
}

func (writer *previewGzipResponseWriter) Close() {
	if writer.gzipWriter == nil {
		return
	}
	_ = writer.gzipWriter.Close()
	writer.gzipWriter.Reset(io.Discard)
	previewGzipWriterPool.Put(writer.gzipWriter)
	writer.gzipWriter = nil
}
