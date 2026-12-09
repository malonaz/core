package google

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	jsonpb "github.com/malonaz/core/genproto/json/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	"github.com/malonaz/core/go/grpc/status"
)

const testModel = "providers/google-vertex/models/gemini-3.8-flash"

// fakeVertex answers every request with the given stream chunks (each the JSON of one
// GenerateContentResponse, as Vertex sends them) and keeps the request's body, or with
// errorCode's error when set.
type fakeVertex struct {
	chunks      []string
	errorCode   int
	requests    int
	requestBody []byte
}

func (f *fakeVertex) RoundTrip(request *http.Request) (*http.Response, error) {
	requestBody, err := io.ReadAll(request.Body)
	if err != nil {
		return nil, err
	}
	f.requestBody = requestBody
	f.requests++
	if f.errorCode != 0 {
		return &http.Response{
			StatusCode: f.errorCode,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(fmt.Sprintf(`{"error":{"code":%d,"message":"failed"}}`, f.errorCode))),
			Request:    request,
		}, nil
	}
	var body strings.Builder
	for _, chunk := range f.chunks {
		body.WriteString("data: " + chunk + "\n\n")
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(body.String())),
		Request:    request,
	}, nil
}

type testMessageStream struct {
	ctx       context.Context
	mutex     sync.Mutex
	responses []*aiservicepb.StreamGenerateMessageResponse
}

func (s *testMessageStream) Send(response *aiservicepb.StreamGenerateMessageResponse) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.responses = append(s.responses, response)
	return nil
}

func (s *testMessageStream) Context() context.Context { return s.ctx }

// generate runs one generation against the fake and returns what the provider streamed out.
func generate(t *testing.T, vertex *fakeVertex, tools ...*aipb.Tool) ([]*aiservicepb.StreamGenerateMessageResponse, error) {
	t.Helper()
	ctx := context.Background()
	modelService, err := provider.NewModelService()
	require.NoError(t, err)
	client := NewVertexClient(&Opts{Project: "project", Location: "global"}, modelService)
	client.config.HTTPClient = &http.Client{Transport: vertex}
	require.NoError(t, client.Start(ctx))
	require.NoError(t, modelService.RegisterProvider(ctx, client))

	request := &aiservicepb.GenerateMessageRequest{
		Model:         testModel,
		Tools:         tools,
		Configuration: &aiservicepb.MessageGenerationConfiguration{StreamPartialToolCalls: true},
	}
	stream := &testMessageStream{ctx: ctx}
	sender := provider.NewAsyncMessageContentSender(stream, 100)
	generationError := client.StreamGenerateMessage(ctx, request, []*aipb.Message{ai.NewUserMessage(ai.NewTextBlock("hello"))}, sender)
	sender.Close()
	require.NoError(t, sender.Wait(ctx))
	return stream.responses, generationError
}

func TestToolSchemaKeywords(t *testing.T) {
	tool := &aipb.Tool{
		Name: "CreateReport",
		JsonSchema: &jsonpb.Schema{
			Type: "object",
			Properties: map[string]*jsonpb.Schema{
				"title": {Type: "string", MaxLength: 256},
				"tags":  {Type: "array", Items: &jsonpb.Schema{Type: "string"}, MinItems: 1},
				"labels": {
					Type:                 "object",
					AdditionalProperties: &jsonpb.Schema{Type: "string", MaxLength: 63},
				},
			},
		},
	}
	vertex := &fakeVertex{chunks: []string{`{"candidates":[{"content":{"role":"model","parts":[{"text":"hi"}]},"finishReason":"STOP"}]}`}}
	_, err := generate(t, vertex, tool)
	require.NoError(t, err)

	var request struct {
		Tools []struct {
			FunctionDeclarations []struct {
				ParametersJSONSchema map[string]any `json:"parametersJsonSchema"`
			} `json:"functionDeclarations"`
		} `json:"tools"`
	}
	require.NoError(t, json.Unmarshal(vertex.requestBody, &request))
	properties := request.Tools[0].FunctionDeclarations[0].ParametersJSONSchema["properties"].(map[string]any)
	require.Equal(t, map[string]any{"type": "string", "maxLength": float64(256)}, properties["title"])
	require.Equal(t, map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "minItems": float64(1)}, properties["tags"])
	require.Equal(t, map[string]any{
		"type":                 "object",
		"additionalProperties": map[string]any{"type": "string", "maxLength": float64(63)},
	}, properties["labels"])
}

// functionCallChunk is one stream chunk carrying a function call part.
func functionCallChunk(functionCall string) string {
	return `{"candidates":[{"content":{"role":"model","parts":[{"functionCall":` + functionCall + `}]}}]}`
}

// partialArgChunk is one stream chunk of a call's streamed arguments.
func partialArgChunk(partialArg string) string {
	return functionCallChunk(`{"partialArgs":[` + partialArg + `],"willContinue":true}`)
}

const stopChunk = `{"candidates":[{"content":{"role":"model","parts":[{"text":""}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5}}`

// toolCalls returns the complete tool calls among the streamed responses.
func toolCalls(responses []*aiservicepb.StreamGenerateMessageResponse) []*aipb.ToolCall {
	var toolCalls []*aipb.ToolCall
	for _, response := range responses {
		if toolCall := response.GetBlock().GetToolCall(); toolCall != nil {
			toolCalls = append(toolCalls, toolCall)
		}
	}
	return toolCalls
}

// The chunks of a real CreateReport: Vertex writes the label keys unquoted, dots and all.
func TestStreamedToolCallDottedMapKey(t *testing.T) {
	tool := &aipb.Tool{
		Name: "CreateReport",
		JsonSchema: &jsonpb.Schema{
			Type: "object",
			Properties: map[string]*jsonpb.Schema{
				"parent": {Type: "string"},
				"report": {
					Type: "object",
					Properties: map[string]*jsonpb.Schema{
						"title":  {Type: "string"},
						"labels": {Type: "object", AdditionalProperties: &jsonpb.Schema{Type: "string"}},
					},
				},
			},
		},
	}
	vertex := &fakeVertex{chunks: []string{
		functionCallChunk(`{"name":"CreateReport","id":"q2myMac0","willContinue":true}`),
		partialArgChunk(`{"jsonPath":"$.parent","stringValue":"organizations/hearth","willContinue":true}`),
		partialArgChunk(`{"jsonPath":"$.parent","stringValue":""}`),
		partialArgChunk(`{"jsonPath":"$.report.labels.analytics.onikisu.com/folder","stringValue":"payments","willContinue":true}`),
		partialArgChunk(`{"jsonPath":"$.report.labels.analytics.onikisu.com/folder","stringValue":""}`),
		partialArgChunk(`{"jsonPath":"$.report.labels.analytics.onikisu.com/tag.sample","stringValue":""}`),
		partialArgChunk(`{"jsonPath":"$.report.labels{}"}`),
		partialArgChunk(`{"jsonPath":"$.report.title","stringValue":"Payments Overview Sample","willContinue":true}`),
		partialArgChunk(`{"jsonPath":"$.report.title","stringValue":""}`),
		partialArgChunk(`{"jsonPath":"$.report{}"}`),
		functionCallChunk(`{}`),
		stopChunk,
	}}
	responses, err := generate(t, vertex, tool)
	require.NoError(t, err)

	toolCalls := toolCalls(responses)
	require.Len(t, toolCalls, 1)
	require.Equal(t, map[string]any{
		"parent": "organizations/hearth",
		"report": map[string]any{
			"title": "Payments Overview Sample",
			"labels": map[string]any{
				"analytics.onikisu.com/folder":     "payments",
				"analytics.onikisu.com/tag.sample": "",
			},
		},
	}, toolCalls[0].GetArguments().AsMap())
}

// updateReportRevisionChunks opens a real UpdateReportRevision as Vertex streams it.
var updateReportRevisionChunks = []string{
	functionCallChunk(`{"name":"UpdateReportRevision","id":"rIlcWftg","willContinue":true}`),
	partialArgChunk(`{"jsonPath":"$.report_revision.change_description","stringValue":"Rename plain to Payments total.","willContinue":true}`),
	partialArgChunk(`{"jsonPath":"$.report_revision.change_description","stringValue":""}`),
}

func TestStreamedToolCall(t *testing.T) {
	vertex := &fakeVertex{chunks: append(slices.Clone(updateReportRevisionChunks),
		partialArgChunk(`{"jsonPath":"$.report_revision.metadata.components.plain.position","numberValue":40}`),
		partialArgChunk(`{"jsonPath":"$.report_revision.metadata.components.plain.title","stringValue":"Payments total","willContinue":true}`),
		partialArgChunk(`{"jsonPath":"$.report_revision.metadata.components.plain.title","stringValue":""}`),
		partialArgChunk(`{"jsonPath":"$.report_revision.metadata.components.plain{}"}`),
		partialArgChunk(`{"jsonPath":"$.report_revision.name","stringValue":"organizations/hearth/reports/payments/revisions/1","willContinue":true}`),
		partialArgChunk(`{"jsonPath":"$.report_revision.name","stringValue":""}`),
		partialArgChunk(`{"jsonPath":"$.report_revision{}"}`),
		partialArgChunk(`{"jsonPath":"$.update_mask","stringValue":"change_description,metadata.components","willContinue":true}`),
		partialArgChunk(`{"jsonPath":"$.update_mask","stringValue":".plain","willContinue":true}`),
		partialArgChunk(`{"jsonPath":"$.update_mask","stringValue":""}`),
		functionCallChunk(`{}`),
		stopChunk,
	)}
	responses, err := generate(t, vertex)
	require.NoError(t, err)

	toolCalls := toolCalls(responses)
	require.Len(t, toolCalls, 1)
	require.Equal(t, "UpdateReportRevision", toolCalls[0].GetName())
	require.Equal(t, map[string]any{
		"report_revision": map[string]any{
			"name":               "organizations/hearth/reports/payments/revisions/1",
			"change_description": "Rename plain to Payments total.",
			"metadata": map[string]any{
				"components": map[string]any{"plain": map[string]any{"position": float64(40), "title": "Payments total"}},
			},
		},
		"update_mask": "change_description,metadata.components.plain",
	}, toolCalls[0].GetArguments().AsMap())
}

// Vertex drops a call it judges malformed mid-arguments: no closing chunk, only the finish
// reason. What it had streamed is not a call.
func TestUnfinishedToolCall(t *testing.T) {
	for name, lastChunks := range map[string][]string{
		"malformed function call": {`{"candidates":[{"content":{"role":"model"},"finishReason":"MALFORMED_FUNCTION_CALL"}],"usageMetadata":{"promptTokenCount":10}}`},
		"max tokens":              {`{"candidates":[{"content":{"role":"model"},"finishReason":"MAX_TOKENS"}],"usageMetadata":{"promptTokenCount":10}}`},
		"stream cut short":        nil,
	} {
		t.Run(name, func(t *testing.T) {
			vertex := &fakeVertex{chunks: append(slices.Clone(updateReportRevisionChunks), lastChunks...)}
			responses, err := generate(t, vertex)
			require.True(t, status.HasCode(err, codes.Unavailable), "error: %v", err)
			var reasons []string
			for errorInfo := range status.ErrorDetails[*errdetails.ErrorInfo](err) {
				reasons = append(reasons, errorInfo.GetReason())
				require.Equal(t, "UpdateReportRevision", errorInfo.GetMetadata()["tool_name"])
			}
			require.Equal(t, []string{ai.ErrorInfoReasonToolCallUnfinished}, reasons)
			require.Empty(t, toolCalls(responses))
		})
	}
}

// The last call may end at STOP with no closing chunk: it is complete.
func TestToolCallEndedByStop(t *testing.T) {
	vertex := &fakeVertex{chunks: []string{
		functionCallChunk(`{"name":"Get_Workspace","id":"TckprinQ","willContinue":true}`),
		functionCallChunk(`{"name":"AdvertisingGateway_Discover","id":"Xq2v9LmA","willContinue":true}`),
		partialArgChunk(`{"jsonPath":"$.methods[0]","stringValue":"ListCampaigns"}`),
		stopChunk,
	}}
	responses, err := generate(t, vertex)
	require.NoError(t, err)

	arguments := map[string]map[string]any{}
	for _, toolCall := range toolCalls(responses) {
		arguments[toolCall.GetName()] = toolCall.GetArguments().AsMap()
	}
	require.Equal(t, map[string]map[string]any{
		"Get_Workspace":               {},
		"AdvertisingGateway_Discover": {"methods": []any{"ListCampaigns"}},
	}, arguments)
}

// A call may end at the next call's first chunk rather than at a closing chunk of its own.
func TestToolCallEndedByTheNext(t *testing.T) {
	vertex := &fakeVertex{chunks: append(slices.Clone(updateReportRevisionChunks),
		functionCallChunk(`{"name":"GetReport","id":"HkNhn6ji","willContinue":true}`),
		partialArgChunk(`{"jsonPath":"$.name","stringValue":"organizations/hearth/reports/payments"}`),
		functionCallChunk(`{}`),
		stopChunk,
	)}
	responses, err := generate(t, vertex)
	require.NoError(t, err)

	var names []string
	for _, toolCall := range toolCalls(responses) {
		names = append(names, toolCall.GetName())
	}
	require.ElementsMatch(t, []string{"UpdateReportRevision", "GetReport"}, names)
}

// Each attempt reaches Vertex once: retries are the gRPC client's, on Unavailable.
func TestAPIErrorCodes(t *testing.T) {
	for httpCode, expectedCode := range map[int]codes.Code{
		http.StatusBadRequest:          codes.InvalidArgument,
		http.StatusTooManyRequests:     codes.Unavailable,
		http.StatusInternalServerError: codes.Internal,
		http.StatusBadGateway:          codes.Unavailable,
		http.StatusServiceUnavailable:  codes.Unavailable,
	} {
		t.Run(http.StatusText(httpCode), func(t *testing.T) {
			vertex := &fakeVertex{errorCode: httpCode}
			_, err := generate(t, vertex)
			require.True(t, status.HasCode(err, expectedCode), "error: %v", err)
			require.Equal(t, 1, vertex.requests)
		})
	}
}

func TestVertexMultimodalToolResult(t *testing.T) {
	type wireInlineData struct {
		MIMEType string `json:"mimeType"`
		Data     string `json:"data"`
	}
	type wireFunctionResponsePart struct {
		InlineData *wireInlineData `json:"inlineData,omitempty"`
	}
	type wireFunctionResponse struct {
		ID       string                     `json:"id,omitempty"`
		Name     string                     `json:"name"`
		Response map[string]string          `json:"response"`
		Parts    []wireFunctionResponsePart `json:"parts,omitempty"`
	}
	type wirePart struct {
		Text             string                `json:"text,omitempty"`
		FunctionResponse *wireFunctionResponse `json:"functionResponse,omitempty"`
	}
	type wireContent struct {
		Role  string     `json:"role"`
		Parts []wirePart `json:"parts"`
	}
	type wireRequest struct {
		Contents []wireContent `json:"contents"`
	}

	urlImageBytes := []byte("downloaded-webp-bytes")
	inferredHeaderBytes := []byte("header-declared-png-bytes")
	sniffedPNGBytes := []byte("\x89PNG\r\n\x1a\nsniffed-png-bytes")
	oversizedImageBytes := bytes.Repeat([]byte{7}, ai.MaxToolResultImageBytes+1)
	imageServer := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/shot.webp":
			writer.Header().Set("Content-Type", "image/webp")
			writer.WriteHeader(http.StatusOK)
			_, _ = writer.Write(urlImageBytes)
		case "/header.png":
			writer.Header().Set("Content-Type", "image/png; charset=binary")
			writer.WriteHeader(http.StatusOK)
			_, _ = writer.Write(inferredHeaderBytes)
		case "/sniffed":
			writer.Header().Set("Content-Type", "application/octet-stream")
			writer.WriteHeader(http.StatusOK)
			_, _ = writer.Write(sniffedPNGBytes)
		case "/bad.html":
			writer.Header().Set("Content-Type", "text/html; charset=utf-8")
			writer.WriteHeader(http.StatusOK)
			_, _ = writer.Write([]byte("<html>not an image</html>"))
		case "/bad.svg":
			writer.Header().Set("Content-Type", "image/svg+xml")
			writer.WriteHeader(http.StatusOK)
			_, _ = writer.Write([]byte("<svg></svg>"))
		case "/huge.png":
			writer.Header().Set("Content-Type", "image/png")
			writer.WriteHeader(http.StatusOK)
			_, _ = writer.Write(oversizedImageBytes)
		case "/unavailable.png":
			writer.WriteHeader(http.StatusServiceUnavailable)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer imageServer.Close()

	runWithMessages := func(t *testing.T, downloadClient *http.Client, messages []*aipb.Message) (*fakeVertex, error) {
		t.Helper()
		ctx := context.Background()
		modelService, err := provider.NewModelService()
		require.NoError(t, err)
		vertex := &fakeVertex{chunks: []string{stopChunk}}
		client := NewVertexClient(&Opts{Project: "project", Location: "global"}, modelService)
		client.config.HTTPClient = &http.Client{Transport: vertex}
		client.downloadHTTPClient = downloadClient
		require.NoError(t, client.Start(ctx))
		require.NoError(t, modelService.RegisterProvider(ctx, client))

		request := &aiservicepb.GenerateMessageRequest{Model: testModel}
		stream := &testMessageStream{ctx: ctx}
		sender := provider.NewAsyncMessageContentSender(stream, 100)
		generationErr := client.StreamGenerateMessage(ctx, request, messages, sender)
		sender.Close()
		require.NoError(t, sender.Wait(ctx))
		return vertex, generationErr
	}

	pngBytes := []byte("\x89PNG\r\n\x1a\npage")
	messages := []*aipb.Message{
		ai.NewUserMessage(ai.NewTextBlock("Check screenshots.")),
		ai.NewToolMessage(
			ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
				"take_screenshot", "call_1",
				ai.NewToolResultTextBlock("viewport 1280x720"),
				ai.NewToolResultImageBlock(ai.NewImageFromData(pngBytes, "image/png")),
				ai.NewToolResultImageBlock(&aipb.Image{
					Source:    &aipb.Image_Url{Url: imageServer.URL + "/shot.webp"},
					MediaType: "image/webp",
				}),
				ai.NewToolResultImageBlock(ai.NewImageFromURL(imageServer.URL+"/header.png")),
				ai.NewToolResultImageBlock(ai.NewImageFromURL(imageServer.URL+"/sniffed")),
			)),
			ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
				"image_only", "call_2",
				ai.NewToolResultImageBlock(ai.NewImageFromData([]byte("jpg"), "image/jpeg")),
			)),
			ai.NewToolResultBlock(ai.NewToolResult("echo", "call_3", "ok")),
		),
	}

	vertex, err := runWithMessages(t, imageServer.Client(), messages)
	require.NoError(t, err)

	var actual wireRequest
	require.NoError(t, json.Unmarshal(vertex.requestBody, &actual))
	expected := wireRequest{
		Contents: []wireContent{
			{
				Role:  "user",
				Parts: []wirePart{{Text: "Check screenshots."}},
			},
			{
				Role: "user",
				Parts: []wirePart{
					{
						FunctionResponse: &wireFunctionResponse{
							ID:       "call_1",
							Name:     "take_screenshot",
							Response: map[string]string{"output": "viewport 1280x720"},
							Parts: []wireFunctionResponsePart{
								{InlineData: &wireInlineData{MIMEType: "image/png", Data: base64.StdEncoding.EncodeToString(pngBytes)}},
								{InlineData: &wireInlineData{MIMEType: "image/webp", Data: base64.StdEncoding.EncodeToString(urlImageBytes)}},
								{InlineData: &wireInlineData{MIMEType: "image/png", Data: base64.StdEncoding.EncodeToString(inferredHeaderBytes)}},
								{InlineData: &wireInlineData{MIMEType: "image/png", Data: base64.StdEncoding.EncodeToString(sniffedPNGBytes)}},
							},
						},
					},
					{
						FunctionResponse: &wireFunctionResponse{
							ID:       "call_2",
							Name:     "image_only",
							Response: map[string]string{"output": ""},
							Parts: []wireFunctionResponsePart{
								{InlineData: &wireInlineData{MIMEType: "image/jpeg", Data: base64.StdEncoding.EncodeToString([]byte("jpg"))}},
							},
						},
					},
					{
						FunctionResponse: &wireFunctionResponse{
							ID:       "call_3",
							Name:     "echo",
							Response: map[string]string{"output": "ok"},
						},
					},
				},
			},
		},
	}
	require.Equal(t, expected, actual)

	t.Run("failure paths", func(t *testing.T) {
		failureCases := []struct {
			name           string
			downloadClient *http.Client
			toolResult     *aipb.ToolResult
			expectedCode   codes.Code
			errorContains  string
		}{
			{
				name:           "production default client blocks loopback url (SSRF)",
				downloadClient: nil,
				toolResult: ai.NewContentBlocksToolResult(
					"shot", "call_ssrf",
					ai.NewToolResultImageBlock(ai.NewImageFromURL(imageServer.URL+"/header.png")),
				),
				expectedCode:  codes.InvalidArgument,
				errorContains: "address is blocked",
			},
			{
				name:           "data url rejected",
				downloadClient: imageServer.Client(),
				toolResult: ai.NewContentBlocksToolResult(
					"shot", "call_data",
					ai.NewToolResultImageBlock(ai.NewImageFromURL("data:image/png;base64,iVBORw0KGgo=")),
				),
				expectedCode:  codes.InvalidArgument,
				errorContains: "https://",
			},
			{
				name:           "url image with unsupported inferred html media_type",
				downloadClient: imageServer.Client(),
				toolResult: ai.NewContentBlocksToolResult(
					"shot", "call_html",
					ai.NewToolResultImageBlock(ai.NewImageFromURL(imageServer.URL+"/bad.html")),
				),
				expectedCode:  codes.InvalidArgument,
				errorContains: `unsupported inferred image media_type "text/html"`,
			},
			{
				name:           "url image with unsupported inferred svg media_type",
				downloadClient: imageServer.Client(),
				toolResult: ai.NewContentBlocksToolResult(
					"shot", "call_svg",
					ai.NewToolResultImageBlock(ai.NewImageFromURL(imageServer.URL+"/bad.svg")),
				),
				expectedCode:  codes.InvalidArgument,
				errorContains: `unsupported inferred image media_type "image/svg+xml"`,
			},
			{
				name:           "downloaded url image exceeds 5 MiB cap",
				downloadClient: imageServer.Client(),
				toolResult: ai.NewContentBlocksToolResult(
					"shot", "call_huge",
					ai.NewToolResultImageBlock(&aipb.Image{
						Source:    &aipb.Image_Url{Url: imageServer.URL + "/huge.png"},
						MediaType: "image/png",
					}),
				),
				expectedCode:  codes.InvalidArgument,
				errorContains: "exceeds 5242880 byte maximum",
			},
			{
				name:           "downloaded url image 404 maps to InvalidArgument",
				downloadClient: imageServer.Client(),
				toolResult: ai.NewContentBlocksToolResult(
					"shot", "call_404",
					ai.NewToolResultImageBlock(&aipb.Image{
						Source:    &aipb.Image_Url{Url: imageServer.URL + "/missing.png"},
						MediaType: "image/png",
					}),
				),
				expectedCode:  codes.InvalidArgument,
				errorContains: "status 404",
			},
			{
				name:           "downloaded url image 503 preserves Unavailable",
				downloadClient: imageServer.Client(),
				toolResult: ai.NewContentBlocksToolResult(
					"shot", "call_503",
					ai.NewToolResultImageBlock(&aipb.Image{
						Source:    &aipb.Image_Url{Url: imageServer.URL + "/unavailable.png"},
						MediaType: "image/png",
					}),
				),
				expectedCode:  codes.Unavailable,
				errorContains: "status 503",
			},
			{
				name:           "unsupported media type",
				downloadClient: imageServer.Client(),
				toolResult: ai.NewContentBlocksToolResult(
					"shot", "call_bmp",
					ai.NewToolResultImageBlock(ai.NewImageFromData(pngBytes, "image/bmp")),
				),
				expectedCode:  codes.InvalidArgument,
				errorContains: "unsupported image media_type",
			},
			{
				name:           "total inline image data exceeds 10 MiB cap",
				downloadClient: imageServer.Client(),
				toolResult: ai.NewContentBlocksToolResult(
					"shot", "call_total",
					ai.NewToolResultImageBlock(ai.NewImageFromData(bytes.Repeat([]byte{1}, 4<<20), "image/png")),
					ai.NewToolResultImageBlock(ai.NewImageFromData(bytes.Repeat([]byte{2}, 4<<20), "image/png")),
					ai.NewToolResultImageBlock(ai.NewImageFromData(bytes.Repeat([]byte{3}, 4<<20), "image/png")),
				),
				expectedCode:  codes.InvalidArgument,
				errorContains: "total inline image data",
			},
		}
		for _, testCase := range failureCases {
			t.Run(testCase.name, func(t *testing.T) {
				_, err := runWithMessages(t, testCase.downloadClient, []*aipb.Message{ai.NewToolMessage(ai.NewToolResultBlock(testCase.toolResult))})
				require.True(t, status.HasCode(err, testCase.expectedCode), "expected %v, got error: %v", testCase.expectedCode, err)
				require.ErrorContains(t, err, testCase.errorContains)
			})
		}
	})
}
