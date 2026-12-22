package mock

import (
	"context"
	"io"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	audiopb "github.com/malonaz/core/genproto/audio/v1"
	"github.com/malonaz/core/go/audio"
	"github.com/malonaz/core/go/grpc/status"
)

// Transcript is what the mock provider hears in any audio.
const Transcript = "mock transcript"

var speechAudioFormat = &audiopb.Format{SampleRate: 8000, Channels: 1, BitsPerSample: 16}

// SpeechToText implements the provider.SpeechToTextClient interface.
func (c *Client) SpeechToText(ctx context.Context, request *aiservicepb.SpeechToTextRequest) (*aiservicepb.SpeechToTextResponse, error) {
	duration, err := audio.CalculatePCMDuration(request.GetAudioFormat(), len(request.GetAudioChunk().GetData()))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "calculating audio duration: %v", err).Err()
	}
	return &aiservicepb.SpeechToTextResponse{
		Transcript: Transcript,
		ModelUsage: &aipb.ModelUsage{
			Model:       request.GetModel(),
			InputSecond: &aipb.ResourceConsumption{Quantity: int64(duration.Seconds())},
		},
	}, nil
}

// SpeechToTextStream implements the provider.SpeechToTextStreamClient
// interface: one turn, updated by every audio chunk.
func (c *Client) SpeechToTextStream(srv aiservicepb.AiService_SpeechToTextStreamServer) error {
	for {
		request, err := srv.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if request.GetAudioChunk() == nil {
			continue
		}
		response := &aiservicepb.SpeechToTextStreamResponse{
			Content: &aiservicepb.SpeechToTextStreamResponse_TurnUpdate{
				TurnUpdate: &aiservicepb.SpeechToTextStreamTurnEvent{Transcript: Transcript},
			},
		}
		if err := srv.Send(response); err != nil {
			return err
		}
	}
}

// TextToSpeechStream implements the provider.TextToSpeechClient interface: any
// text is one second of silence.
func (c *Client) TextToSpeechStream(request *aiservicepb.TextToSpeechStreamRequest, srv aiservicepb.AiService_TextToSpeechStreamServer) error {
	responses := []*aiservicepb.TextToSpeechStreamResponse{
		{Content: &aiservicepb.TextToSpeechStreamResponse_AudioFormat{AudioFormat: speechAudioFormat}},
		{Content: &aiservicepb.TextToSpeechStreamResponse_AudioChunk{AudioChunk: &audiopb.Chunk{
			Index:       1,
			CaptureTime: timestamppb.Now(),
			Duration:    durationpb.New(time.Second),
			Data:        make([]byte, 16000),
		}}},
		{Content: &aiservicepb.TextToSpeechStreamResponse_ModelUsage{ModelUsage: &aipb.ModelUsage{
			Model:          request.GetModel(),
			InputCharacter: &aipb.ResourceConsumption{Quantity: int64(utf8.RuneCountInString(request.GetText()))},
			OutputSecond:   &aipb.ResourceConsumption{Quantity: 1},
		}}},
	}
	for _, response := range responses {
		if err := srv.Send(response); err != nil {
			return err
		}
	}
	return nil
}
