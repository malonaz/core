package google

import (
	"bytes"
	"context"
	"crypto/x509"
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
	modelService := provider.NewModelService()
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
		"malformed response":      {`{"candidates":[{"content":{"role":"model"},"finishReason":"MALFORMED_RESPONSE"}],"usageMetadata":{"promptTokenCount":10}}`},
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

func TestFinishReasons(t *testing.T) {
	for finishReason, expectedStopReason := range map[string]aiservicepb.StopReason{
		"MALFORMED_RESPONSE":        aiservicepb.StopReason_STOP_REASON_END_TURN,
		"TOO_MANY_TOOL_CALLS":       aiservicepb.StopReason_STOP_REASON_END_TURN,
		"MISSING_THOUGHT_SIGNATURE": aiservicepb.StopReason_STOP_REASON_END_TURN,
		"CONTINUATION":              aiservicepb.StopReason_STOP_REASON_MAX_TOKENS,
		"ESCALATION":                aiservicepb.StopReason_STOP_REASON_REFUSAL,
		"PUP_LIMITED_DISABLED":      aiservicepb.StopReason_STOP_REASON_REFUSAL,
		"MODEL_ARMOR":               aiservicepb.StopReason_STOP_REASON_REFUSAL,
	} {
		t.Run(finishReason, func(t *testing.T) {
			chunk := fmt.Sprintf(`{"candidates":[{"content":{"role":"model","parts":[{"text":"partial"}]},"finishReason":%q}]}`, finishReason)
			responses, err := generate(t, &fakeVertex{chunks: []string{chunk}})
			require.NoError(t, err)

			var gotStopReason aiservicepb.StopReason
			for _, response := range responses {
				if stopReason := response.GetStopReason(); stopReason != aiservicepb.StopReason_STOP_REASON_UNSPECIFIED {
					gotStopReason = stopReason
				}
			}
			require.Equal(t, expectedStopReason, gotStopReason)
		})
	}

	t.Run("unknown finish reason returns Internal", func(t *testing.T) {
		chunk := `{"candidates":[{"content":{"role":"model","parts":[{"text":"partial"}]},"finishReason":"FUTURE_UNKNOWN_REASON"}]}`
		_, err := generate(t, &fakeVertex{chunks: []string{chunk}})
		require.True(t, status.HasCode(err, codes.Internal), "error: %v", err)
		require.ErrorContains(t, err, "unknown finish reason: FUTURE_UNKNOWN_REASON")
	})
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
	imageServer := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/shot.webp":
			_, _ = writer.Write(urlImageBytes)
		case "/huge.png":
			_, _ = writer.Write(bytes.Repeat([]byte{7}, ai.MaxToolResultImageBytes+1))
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer imageServer.Close()
	certPool := x509.NewCertPool()
	certPool.AddCert(imageServer.Certificate())
	t.Cleanup(provider.SetDownloadClientForTest(certPool))

	runWithMessages := func(t *testing.T, messages []*aipb.Message) (*fakeVertex, error) {
		t.Helper()
		ctx := context.Background()
		modelService := provider.NewModelService()
		vertex := &fakeVertex{chunks: []string{stopChunk}}
		client := NewVertexClient(&Opts{Project: "project", Location: "global"}, modelService)
		client.config.HTTPClient = &http.Client{Transport: vertex}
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
			)),
			ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
				"image_only", "call_2",
				ai.NewToolResultImageBlock(ai.NewImageFromData([]byte("jpg"), "image/jpeg")),
			)),
			ai.NewToolResultBlock(ai.NewToolResult("echo", "call_3", "ok")),
		),
	}

	vertex, err := runWithMessages(t, messages)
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

	for _, testCase := range []struct {
		name          string
		image         *aipb.Image
		errorContains string
	}{
		{
			name:          "url image without media type",
			image:         ai.NewImageFromURL(imageServer.URL + "/shot.webp"),
			errorContains: "media_type required",
		},
		{
			name:          "downloaded image over its byte cap",
			image:         &aipb.Image{Source: &aipb.Image_Url{Url: imageServer.URL + "/huge.png"}, MediaType: "image/png"},
			errorContains: "over the 5242880 a tool result image may hold",
		},
		{
			name:          "failed download",
			image:         &aipb.Image{Source: &aipb.Image_Url{Url: imageServer.URL + "/missing.png"}, MediaType: "image/png"},
			errorContains: "status 404",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			toolResult := ai.NewContentBlocksToolResult("shot", "call", ai.NewToolResultImageBlock(testCase.image))
			_, err := runWithMessages(t, []*aipb.Message{ai.NewToolMessage(ai.NewToolResultBlock(toolResult))})
			require.True(t, status.HasCode(err, codes.InvalidArgument), err)
			require.ErrorContains(t, err, testCase.errorContains)
		})
	}
}

func TestVertexAttachmentBudget(t *testing.T) {
	type wireInlineData struct {
		MIMEType string `json:"mimeType"`
		Data     string `json:"data"`
	}
	type wireFunctionResponse struct {
		Name     string            `json:"name"`
		Response map[string]string `json:"response"`
	}
	type wirePart struct {
		Text             string                `json:"text,omitempty"`
		InlineData       *wireInlineData       `json:"inlineData,omitempty"`
		FunctionResponse *wireFunctionResponse `json:"functionResponse,omitempty"`
	}
	type wireContent struct {
		Role  string     `json:"role"`
		Parts []wirePart `json:"parts"`
	}
	type wireRequest struct {
		Contents []wireContent `json:"contents"`
	}
	type result struct {
		Request     wireRequest
		PathToCount map[string]int
	}

	const budgetBytes = 1 << 20
	oldBytes := bytes.Repeat([]byte{1}, 600<<10)
	newBytes := bytes.Repeat([]byte{2}, 600<<10)
	var mutex sync.Mutex
	pathToCount := map[string]int{}
	imageServer := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		mutex.Lock()
		pathToCount[request.URL.Path]++
		mutex.Unlock()
		switch request.URL.Path {
		case "/old.png":
			_, _ = writer.Write(oldBytes)
		case "/new.png":
			_, _ = writer.Write(newBytes)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer imageServer.Close()
	certPool := x509.NewCertPool()
	certPool.AddCert(imageServer.Certificate())
	t.Cleanup(provider.SetDownloadClientForTest(certPool))

	runWithMessages := func(t *testing.T, messages []*aipb.Message) (*fakeVertex, error) {
		t.Helper()
		mutex.Lock()
		clear(pathToCount)
		mutex.Unlock()
		ctx := context.Background()
		modelService := provider.NewModelService()
		vertex := &fakeVertex{chunks: []string{stopChunk}}
		client := NewVertexClient(&Opts{Project: "project", Location: "global"}, modelService)
		client.config.HTTPClient = &http.Client{Transport: vertex}
		client.attachmentBudgetBytes = budgetBytes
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
	urlImage := func(path string) *aipb.Block {
		return ai.NewImageBlock(&aipb.Image{Source: &aipb.Image_Url{Url: imageServer.URL + path}, MediaType: "image/png"})
	}

	t.Run("older attachments dropped newest first", func(t *testing.T) {
		messages := []*aipb.Message{
			ai.NewUserMessage(
				ai.NewTextBlock("first"),
				ai.NewDocumentBlock(ai.NewDocumentFromURL(imageServer.URL+"/missing.pdf", "application/pdf")),
				urlImage("/old.png"),
			),
			ai.NewToolMessage(ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
				"shot", "call_1",
				ai.NewToolResultImageBlock(ai.NewImageFromData(bytes.Repeat([]byte{3}, 500<<10), "image/jpeg")),
			))),
			ai.NewAssistantMessage(ai.NewTextBlock("ok")),
			ai.NewUserMessage(ai.NewTextBlock("second"), urlImage("/new.png")),
		}
		vertex, err := runWithMessages(t, messages)
		require.NoError(t, err)

		actual := result{PathToCount: pathToCount}
		require.NoError(t, json.Unmarshal(vertex.requestBody, &actual.Request))
		expected := result{
			Request: wireRequest{
				Contents: []wireContent{
					{
						Role: "user",
						Parts: []wirePart{
							{Text: "first"},
							{Text: "[document omitted: over the request's attachment budget]"},
							{Text: "[image omitted: over the request's attachment budget]"},
						},
					},
					{
						Role: "user",
						Parts: []wirePart{{FunctionResponse: &wireFunctionResponse{
							Name:     "shot",
							Response: map[string]string{"output": "[image omitted: over the request's attachment budget]"},
						}}},
					},
					{Role: "model", Parts: []wirePart{{Text: "ok"}}},
					{
						Role: "user",
						Parts: []wirePart{
							{Text: "second"},
							{InlineData: &wireInlineData{MIMEType: "image/png", Data: base64.StdEncoding.EncodeToString(newBytes)}},
						},
					},
				},
			},
			// The tool image is the first not to fit; nothing older is downloaded.
			PathToCount: map[string]int{"/new.png": 1},
		}
		require.Equal(t, expected, actual)
	})

	for _, testCase := range []struct {
		name          string
		messages      []*aipb.Message
		errorContains string
	}{
		{
			name:          "newest message over the budget",
			messages:      []*aipb.Message{ai.NewUserMessage(urlImage("/old.png"), urlImage("/new.png"))},
			errorContains: "this message's attachments exceed the 1 MiB a message may carry; send fewer or smaller files",
		},
		{
			name: "failed download within the budget",
			messages: []*aipb.Message{
				ai.NewUserMessage(urlImage("/missing.png")),
				ai.NewAssistantMessage(ai.NewTextBlock("ok")),
				ai.NewUserMessage(ai.NewTextBlock("again")),
			},
			errorContains: "status 404",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := runWithMessages(t, testCase.messages)
			require.True(t, status.HasCode(err, codes.InvalidArgument), err)
			require.ErrorContains(t, err, testCase.errorContains)
		})
	}
}
