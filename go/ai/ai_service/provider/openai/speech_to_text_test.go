package openai

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	audiopb "github.com/malonaz/core/genproto/audio/v1"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

// The usage is the audio's own duration, whatever the client declares.
func TestSpeechToTextUsage(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(writer, `{"text": " hello "}`)
	}))
	t.Cleanup(server.Close)

	const model = "providers/openai/models/gpt-transcribe"
	modelService := provider.NewModelService()
	client := newClient("key", modelService, &config{ID: provider.Openai, BaseUrl: server.URL})
	require.NoError(t, modelService.RegisterProvider(t.Context(), client))

	request := &aiservicepb.SpeechToTextRequest{
		Model:       model,
		AudioFormat: &audiopb.Format{SampleRate: 8000, Channels: 1, BitsPerSample: 16},
		Source: &aiservicepb.SpeechToTextRequest_AudioChunk{AudioChunk: &audiopb.Chunk{
			Duration: durationpb.New(time.Second),
			Data:     make([]byte, 3*16000),
		}},
	}
	response, err := client.SpeechToText(t.Context(), request)
	require.NoError(t, err)
	require.NotNil(t, response.GetGenerationMetrics().GetTtlb())
	response.GenerationMetrics = nil
	want := &aiservicepb.SpeechToTextResponse{
		Transcript: "hello",
		ModelUsage: &aipb.ModelUsage{Model: model, InputSecond: &aipb.ResourceConsumption{Quantity: 3}},
	}
	grpcrequire.Equal(t, want, response)
}
