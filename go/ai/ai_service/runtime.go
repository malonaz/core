package ai_service

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	audiopb "github.com/malonaz/core/genproto/audio/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	"github.com/malonaz/core/go/ai/ai_service/provider/anthropic"
	"github.com/malonaz/core/go/ai/ai_service/provider/cartesia"
	"github.com/malonaz/core/go/ai/ai_service/provider/deepgram"
	"github.com/malonaz/core/go/ai/ai_service/provider/elevenlabs"
	"github.com/malonaz/core/go/ai/ai_service/provider/google"
	"github.com/malonaz/core/go/ai/ai_service/provider/mock"
	"github.com/malonaz/core/go/ai/ai_service/provider/openai"
	"github.com/malonaz/core/go/ai/ai_service/provider/typesafe"
	"github.com/malonaz/core/go/ai/ai_service/provider/xai"
	"github.com/malonaz/core/go/grpc/grpcinproc"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
)

type Opts struct {
	VoicesFile       string       `long:"voices-file"     env:"VOICES_FILE" description:"Path to JSON file containing voices to preload"`
	OpenAIApiKey     string       `long:"openai-api-key"     env:"OPENAI_API_KEY" description:"Open AI api key"`
	GroqApiKey       string       `long:"groq-api-key"     env:"GROQ_API_KEY" description:"Groq api key"`
	ElevenlabsApiKey string       `long:"elevenlabs-api-key"     env:"ELEVENLABS_API_KEY" description:"Elevenlabs api key"`
	AnthropicApiKey  string       `long:"anthropic-api-key"     env:"ANTHROPIC_API_KEY" description:"Anthropic api key"`
	CartesiaApiKey   string       `long:"cartesia-api-key"     env:"CARTESIA_API_KEY" description:"Cartesia api key"`
	CerebrasApiKey   string       `long:"cerebras-api-key"     env:"CEREBRAS_API_KEY" description:"Cerebras api key"`
	XaiApiKey        string       `long:"xai-api-key"     env:"XAI_API_KEY" description:"Xai api key"`
	MoonshotApiKey   string       `long:"moonshot-api-key"     env:"MOONSHOT_API_KEY" description:"Moonshot api key"`
	BasetenApiKey    string       `long:"baseten-api-key"     env:"BASETEN_API_KEY" description:"Baseten api key"`
	DeepgramApiKey   string       `long:"deepgram-api-key"     env:"DEEPGRAM_API_KEY" description:"Deepgram api key"`
	TypesafeApiKey   string       `long:"typesafe-api-key"     env:"TYPESAFE_API_KEY" description:"TypeSafe api key"`
	GoogleApiKey     string       `long:"google-api-key"     env:"GOOGLE_API_KEY" description:"Google api key"`
	Google           *google.Opts `group:"Google" namespace:"google" env-namespace:"GOOGLE"`
	MockProvider     bool         `long:"mock-provider" env:"MOCK_PROVIDER" description:"Register the scriptable mock provider (tests only)"`
}

type runtime struct {
	*provider.VoiceService
	*provider.ModelService
	providers           []provider.Provider
	speechUsageRecorder *speechUsageRecorder
}

func newRuntime(opts *Opts) (*runtime, error) {
	voiceService := provider.NewVoiceService()
	modelService := provider.NewModelService()

	var providers []provider.Provider
	if opts.OpenAIApiKey != "" {
		providers = append(providers, openai.NewClient(opts.OpenAIApiKey, modelService))
	}
	if opts.XaiApiKey != "" {
		providers = append(providers, xai.NewClient(opts.XaiApiKey, modelService))
	}
	if opts.GroqApiKey != "" {
		providers = append(providers, openai.NewGroqClient(opts.GroqApiKey, modelService))
	}
	if opts.CerebrasApiKey != "" {
		providers = append(providers, openai.NewCerebrasClient(opts.CerebrasApiKey, modelService))
	}
	if opts.MoonshotApiKey != "" {
		providers = append(providers, openai.NewMoonshotClient(opts.MoonshotApiKey, modelService))
	}
	if opts.BasetenApiKey != "" {
		providers = append(providers, openai.NewBasetenClient(opts.BasetenApiKey, modelService))
	}
	if opts.ElevenlabsApiKey != "" {
		providers = append(providers, elevenlabs.NewClient(opts.ElevenlabsApiKey, modelService))
	}
	if opts.AnthropicApiKey != "" {
		providers = append(providers, anthropic.NewClient(opts.AnthropicApiKey, modelService))
	}
	if opts.CartesiaApiKey != "" {
		providers = append(providers, cartesia.NewClient(opts.CartesiaApiKey, modelService))
	}
	if opts.DeepgramApiKey != "" {
		providers = append(providers, deepgram.NewClient(opts.DeepgramApiKey, modelService))
	}
	if opts.TypesafeApiKey != "" {
		providers = append(providers, typesafe.NewClient(opts.TypesafeApiKey))
	}
	if opts.GoogleApiKey != "" {
		providers = append(providers, google.NewClient(opts.GoogleApiKey, modelService))
	}
	if opts.Google.Valid() {
		providers = append(providers, google.NewVertexClient(opts.Google, modelService))
	}
	if opts.MockProvider {
		providers = append(providers, mock.NewClient())
	}
	return &runtime{
		VoiceService: voiceService,
		ModelService: modelService,
		providers:    providers,
	}, nil
}

func (s *Service) start(ctx context.Context) (func(), error) {
	s.speechUsageRecorder = &speechUsageRecorder{store: s.aiPostgresStore, log: s.log}
	for _, provider := range s.providers {
		if err := provider.Start(ctx); err != nil {
			return nil, fmt.Errorf("starting provider %s: %v", provider.ProviderId(), err)
		}
		if err := s.RegisterProvider(ctx, provider); err != nil {
			return nil, fmt.Errorf("registering provider %s: %v", provider.ProviderId(), err)
		}
	}

	// Load voices from file if specified
	if s.opts.VoicesFile != "" {
		if err := s.loadVoicesFromFile(ctx, s.opts.VoicesFile); err != nil {
			return nil, fmt.Errorf("loading voices from file: %v", err)
		}
	}

	return func() {
		for _, provider := range s.providers {
			provider.Stop()
		}
		s.speechUsageRecorder.writes.Wait()
	}, nil
}

func (s *Service) loadVoicesFromFile(ctx context.Context, filepath string) error {
	file, err := os.Open(filepath)
	if err != nil {
		return fmt.Errorf("opening voices file: %v", err)
	}
	defer file.Close()

	data, err := io.ReadAll(file)
	if err != nil {
		return fmt.Errorf("reading voices file: %v", err)
	}

	// Unmarshal slice of CreateVoiceRequest messages
	requests, err := pbutil.JSONUnmarshalSlice[pb.CreateVoiceRequest](pbutil.JsonUnmarshalStrictOptions, data)
	if err != nil {
		return fmt.Errorf("parsing voices file: %v", err)
	}

	// Create each voice
	for i, request := range requests {
		if _, err := s.CreateVoice(ctx, request); err != nil {
			return fmt.Errorf("creating voice at index %d: %v", i, err)
		}
	}

	return nil
}

// SpeechToText forwards the request to the appropriate registered client.
func (s *Service) SpeechToText(ctx context.Context, request *pb.SpeechToTextRequest) (*pb.SpeechToTextResponse, error) {
	owner, err := speechOwner(ctx, request.GetParent())
	if err != nil {
		return nil, err
	}
	provider, model, err := s.GetSpeechToTextProvider(ctx, request.Model)
	if err != nil {
		return nil, err
	}
	if err := checkModelDeprecation(model); err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "%s", err.Error()).Err()
	}

	response, err := provider.SpeechToText(ctx, request)
	if err != nil {
		return nil, err
	}
	if modelUsage := response.GetModelUsage(); modelUsage != nil {
		multilingual := request.GetLanguageCode() == multilingualLanguageCode
		ai.SetSpeechToTextPrices(modelUsage, model.GetStt().GetPricing(), multilingual, len(request.GetKeyterms()) > 0)
		s.speechUsageRecorder.record(ctx, aipb.SpeechType_SPEECH_TYPE_SPEECH_TO_TEXT, owner, modelUsage)
	}
	recordGenerationMetrics(request.GetModel(), response.GetGenerationMetrics())
	return response, nil
}

// TextToSpeechStream passes the provider's stream through, and records its usage once it ends, however it ends.
func (s *Service) TextToSpeechStream(request *pb.TextToSpeechStreamRequest, srv pb.AiService_TextToSpeechStreamServer) error {
	ctx := srv.Context()
	owner, err := speechOwner(ctx, request.GetParent())
	if err != nil {
		return err
	}
	provider, model, err := s.GetTextToSpeechProvider(ctx, request.Model)
	if err != nil {
		return err
	}
	if err := checkModelDeprecation(model); err != nil {
		return status.Errorf(codes.FailedPrecondition, "%s", err.Error()).Err()
	}

	var providerVoiceID string
	switch voiceSelection := request.GetVoiceSelection().(type) {
	case *pb.TextToSpeechStreamRequest_Voice:
		getVoiceRequest := &pb.GetVoiceRequest{Name: voiceSelection.Voice}
		voice, err := s.GetVoice(ctx, getVoiceRequest)
		if err != nil {
			return err
		}
		for _, modelConfig := range voice.ModelConfigs {
			if request.Model == modelConfig.Model {
				providerVoiceID = modelConfig.ProviderVoiceId
				break
			}
		}
		if providerVoiceID == "" {
			return status.Errorf(codes.FailedPrecondition, "%s has no configuration for %s", request.Model, voiceSelection.Voice).Err()
		}
	case *pb.TextToSpeechStreamRequest_ProviderVoiceId:
		providerVoiceID = voiceSelection.ProviderVoiceId
	default:
		return status.Errorf(codes.Internal, "unknown voice selection type: %T", voiceSelection).Err()
	}
	if providerVoiceID == "" {
		return status.Errorf(codes.Internal, "missing provider voice id").Err()
	}
	request.VoiceSelection = &pb.TextToSpeechStreamRequest_ProviderVoiceId{
		ProviderVoiceId: providerVoiceID,
	}

	meter := &textToSpeechMeter{model: model}
	meter.sentCharacterCount.Store(int64(utf8.RuneCountInString(request.GetText())))
	err = provider.TextToSpeechStream(request, &meteredTextToSpeechStream{AiService_TextToSpeechStreamServer: srv, meter: meter})
	if modelUsage := meter.modelUsage(); modelUsage != nil {
		s.speechUsageRecorder.record(ctx, aipb.SpeechType_SPEECH_TYPE_TEXT_TO_SPEECH, owner, modelUsage)
	}
	return err
}

// StreamTextToSpeech implements the bidirectional gRPC streaming method.
// It consumes the leading configuration message, resolves the voice to a
// provider voice id, hands the stream to the provider, and records its usage
// once it ends, however it ends.
func (s *Service) StreamTextToSpeech(srv pb.AiService_StreamTextToSpeechServer) error {
	ctx := srv.Context()

	// First message must be the stream configuration.
	request, err := srv.Recv()
	if err != nil {
		return status.FromError(err, "receiving configuration").Err()
	}
	configuration := request.GetConfiguration()
	if configuration == nil {
		return status.Errorf(codes.FailedPrecondition, "first message must be configuration").Err()
	}
	owner, err := speechOwner(ctx, configuration.GetParent())
	if err != nil {
		return err
	}

	provider, model, err := s.GetStreamTextToSpeechProvider(ctx, configuration.Model)
	if err != nil {
		return err
	}
	if err := checkModelDeprecation(model); err != nil {
		return status.Errorf(codes.FailedPrecondition, "%s", err.Error()).Err()
	}

	// Resolve the voice to a provider voice id.
	var providerVoiceID string
	switch voiceSelection := configuration.GetVoiceSelection().(type) {
	case *pb.StreamTextToSpeechConfiguration_Voice:
		getVoiceRequest := &pb.GetVoiceRequest{Name: voiceSelection.Voice}
		voice, err := s.GetVoice(ctx, getVoiceRequest)
		if err != nil {
			return err
		}
		for _, modelConfig := range voice.ModelConfigs {
			if configuration.Model == modelConfig.Model {
				providerVoiceID = modelConfig.ProviderVoiceId
				break
			}
		}
		if providerVoiceID == "" {
			return status.Errorf(codes.FailedPrecondition, "%s has no configuration for %s", configuration.Model, voiceSelection.Voice).Err()
		}
	case *pb.StreamTextToSpeechConfiguration_ProviderVoiceId:
		providerVoiceID = voiceSelection.ProviderVoiceId
	default:
		return status.Errorf(codes.Internal, "unknown voice selection type: %T", voiceSelection).Err()
	}
	configuration.VoiceSelection = &pb.StreamTextToSpeechConfiguration_ProviderVoiceId{
		ProviderVoiceId: providerVoiceID,
	}

	meter := &textToSpeechMeter{model: model}
	err = provider.StreamTextToSpeech(configuration, &meteredStreamTextToSpeech{AiService_StreamTextToSpeechServer: srv, meter: meter})
	if modelUsage := meter.modelUsage(); modelUsage != nil {
		s.speechUsageRecorder.record(ctx, aipb.SpeechType_SPEECH_TYPE_TEXT_TO_SPEECH, owner, modelUsage)
	}
	return err
}

// TextToSpeech collects all streamed audio chunks into a single response. TextToSpeechStream records the usage.
func (s *Service) TextToSpeech(ctx context.Context, request *pb.TextToSpeechRequest) (*pb.TextToSpeechResponse, error) {
	// Convert to streaming request
	textToSpeechStreamRequest := &pb.TextToSpeechStreamRequest{
		Model:         request.Model,
		Text:          request.Text,
		Configuration: request.Configuration,
		Parent:        request.Parent,
	}

	switch voiceSelection := request.GetVoiceSelection().(type) {
	case *pb.TextToSpeechRequest_Voice:
		textToSpeechStreamRequest.VoiceSelection = &pb.TextToSpeechStreamRequest_Voice{
			Voice: voiceSelection.Voice,
		}
	case *pb.TextToSpeechRequest_ProviderVoiceId:
		textToSpeechStreamRequest.VoiceSelection = &pb.TextToSpeechStreamRequest_ProviderVoiceId{
			ProviderVoiceId: voiceSelection.ProviderVoiceId,
		}
	}

	// Create a local streaming client using grpcinproc
	serverStreamClient := grpcinproc.NewServerStreamAsClient[
		pb.TextToSpeechStreamRequest,
		pb.TextToSpeechStreamResponse,
		pb.AiService_TextToSpeechStreamServer,
	](s.TextToSpeechStream)

	stream, err := serverStreamClient(ctx, textToSpeechStreamRequest)
	if err != nil {
		return nil, err
	}

	// Collect all chunks into a single response
	var totalDuration time.Duration
	response := &pb.TextToSpeechResponse{
		AudioChunk: &audiopb.Chunk{
			Index:       1,
			CaptureTime: timestamppb.Now(),
		},
	}

	for {
		event, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}

		switch content := event.GetContent().(type) {
		case *pb.TextToSpeechStreamResponse_AudioFormat:
			response.AudioFormat = content.AudioFormat

		case *pb.TextToSpeechStreamResponse_AudioChunk:
			if response.AudioFormat == nil {
				return nil, fmt.Errorf("received audio chunk before receiving audio format")
			}
			response.AudioChunk.Data = append(response.AudioChunk.Data, content.AudioChunk.Data...)
			totalDuration += content.AudioChunk.Duration.AsDuration()

		case *pb.TextToSpeechStreamResponse_ModelUsage:
			response.ModelUsage = content.ModelUsage

		case *pb.TextToSpeechStreamResponse_GenerationMetrics:
			content.GenerationMetrics.Ttfb = nil
			response.GenerationMetrics = content.GenerationMetrics
		}
	}

	response.AudioChunk.Duration = durationpb.New(totalDuration)
	recordGenerationMetrics(request.GetModel(), response.GetGenerationMetrics())
	return response, nil
}

// SpeechToTextStream forwards the bidirectional stream to the appropriate provider, and records the audio sent to it
// once the stream ends, however it ends.
func (s *Service) SpeechToTextStream(server pb.AiService_SpeechToTextStreamServer) error {
	ctx := server.Context()

	// Receive the first event which must be the configuration
	event, err := server.Recv()
	if err != nil {
		return err
	}
	configuration := event.GetConfiguration()
	if configuration == nil {
		return status.Errorf(codes.InvalidArgument, "first message must be configuration").Err()
	}
	owner, err := speechOwner(ctx, configuration.GetParent())
	if err != nil {
		return err
	}

	// Retrieve the provider.
	provider, model, err := s.GetSpeechToTextStreamProvider(ctx, configuration.Model)
	if err != nil {
		return err
	}
	if err := checkModelDeprecation(model); err != nil {
		return status.Errorf(codes.FailedPrecondition, "%s", err.Error()).Err()
	}
	meteredStream := &meteredSpeechToTextStream{AiService_SpeechToTextStreamServer: server, firstEvent: event}
	streamErr := provider.SpeechToTextStream(meteredStream)

	modelUsage, err := meteredStream.modelUsage(model.GetName(), configuration.GetAudioFormat())
	if err != nil {
		s.log.ErrorContext(ctx, "measuring speech to text audio", "model", model.GetName(), "error", err)
	}
	if modelUsage == nil {
		return streamErr
	}
	ai.SetSpeechToTextPrices(modelUsage, model.GetStt().GetPricing(), false, false)
	s.speechUsageRecorder.record(ctx, aipb.SpeechType_SPEECH_TYPE_SPEECH_TO_TEXT, owner, modelUsage)
	if streamErr != nil {
		return streamErr
	}
	return meteredStream.Send(&pb.SpeechToTextStreamResponse{
		Content: &pb.SpeechToTextStreamResponse_ModelUsage{ModelUsage: modelUsage},
	})
}
