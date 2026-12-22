package elevenlabs

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"syscall"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

// fakeElevenlabs answers with audio, then drops the connection; without audio it never answers.
type fakeElevenlabs struct {
	audio []byte
}

func (f *fakeElevenlabs) RoundTrip(request *http.Request) (*http.Response, error) {
	reset := &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	if f.audio == nil {
		return nil, reset
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(io.MultiReader(bytes.NewReader(f.audio), iotest.ErrReader(reset))),
		Request:    request,
	}, nil
}

type fakeStream struct {
	aiservicepb.AiService_TextToSpeechStreamServer
	ctx       context.Context
	responses int
}

func (s *fakeStream) Context() context.Context { return s.ctx }

func (s *fakeStream) Send(*aiservicepb.TextToSpeechStreamResponse) error {
	s.responses++
	return nil
}

func TestTextToSpeechStreamDroppedConnection(t *testing.T) {
	tests := []struct {
		name  string
		audio []byte
		// Clients retry a stream only until its first response.
		expectedResponses int
	}{
		{name: "before the response", expectedResponses: 0},
		{name: "within the audio", audio: make([]byte, 320), expectedResponses: 2},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			modelService := provider.NewModelService()
			client := NewClient("key", modelService)
			client.client.Transport = &fakeElevenlabs{audio: test.audio}
			require.NoError(t, modelService.RegisterProvider(ctx, client))

			request := &aiservicepb.TextToSpeechStreamRequest{
				Model:          "providers/elevenlabs/models/v4-turbo",
				Text:           "hello",
				VoiceSelection: &aiservicepb.TextToSpeechStreamRequest_ProviderVoiceId{ProviderVoiceId: "voice"},
			}
			stream := &fakeStream{ctx: ctx}
			err := client.TextToSpeechStream(request, stream)
			grpcrequire.Error(t, codes.Unavailable, err)
			require.Equal(t, test.expectedResponses, stream.responses)
		})
	}
}
