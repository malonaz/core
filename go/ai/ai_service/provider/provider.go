package provider

import (
	"context"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
)

type Provider interface {
	ProviderId() string
	Start(context.Context) error
	Stop()
}

type SpeechToTextClient interface {
	Provider
	SpeechToText(context.Context, *aiservicepb.SpeechToTextRequest) (*aiservicepb.SpeechToTextResponse, error)
}

type SpeechToTextStreamClient interface {
	Provider
	SpeechToTextStream(aiservicepb.AiService_SpeechToTextStreamServer) error
}

// GenerateMessageClient generates an assistant message from the given
// conversation history. Messages are passed separately from the request as
// they are loaded from the chat by the service layer, which also owns the
// sender lifecycle (Close/Wait): providers only emit events and return.
type GenerateMessageClient interface {
	Provider
	StreamGenerateMessage(ctx context.Context, request *aiservicepb.GenerateMessageRequest, messages []*aipb.Message, sender *AsyncMessageContentSender) error
}

// CreateDecisionClient asks a decision model the questions of a decision about
// its input, and returns one answer per question, in question order, with the
// usage incurred. The service layer owns the rest: validation, pricing,
// persistence and the answers' question ids.
type CreateDecisionClient interface {
	Provider
	CreateDecision(ctx context.Context, model *aipb.Model, decision *aipb.Decision) ([]*aipb.Answer, *aipb.ModelUsage, error)
}

// TextToEmbeddingClient embeds the request's texts with an embedding model, and
// returns one embedding per text, in request order, with the usage incurred.
// The service resolves the request's dimensions before the call (never 0) and
// owns the rest: validation, normalization and pricing.
type TextToEmbeddingClient interface {
	Provider
	TextToEmbedding(ctx context.Context, model *aipb.Model, request *aiservicepb.TextToEmbeddingRequest) ([]*aiservicepb.Embedding, *aipb.ModelUsage, error)
}

// StreamTextToSpeechClient synthesizes speech from incrementally streamed
// text over a bidirectional stream. The configuration (with the voice already
// resolved to a provider voice id) is passed alongside the stream: the
// service layer consumes the first message before dispatching.
type StreamTextToSpeechClient interface {
	Provider
	StreamTextToSpeech(configuration *aiservicepb.StreamTextToSpeechConfiguration, srv aiservicepb.AiService_StreamTextToSpeechServer) error
}

// TextToSpeechClient uses the exact gRPC server streaming interface
type TextToSpeechClient interface {
	Provider
	TextToSpeechStream(*aiservicepb.TextToSpeechStreamRequest, aiservicepb.AiService_TextToSpeechStreamServer) error
}
