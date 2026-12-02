package openai

import (
	"context"
	"errors"

	openai2 "github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/option"
	openai "github.com/sashabaranov/go-openai"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	"github.com/malonaz/core/go/grpc/status"
)

type config struct {
	ID      string
	BaseUrl string
	// Generates messages through the Responses API rather than Chat Completions.
	ResponsesAPI bool
}

var (
	configOpenAI = &config{
		ID:           provider.Openai,
		BaseUrl:      "https://api.openai.com/v1",
		ResponsesAPI: true,
	}

	configCerebras = &config{
		ID:      provider.Cerebras,
		BaseUrl: "https://api.cerebras.ai/v1",
	}

	configGoogle = &config{
		ID:      provider.Google,
		BaseUrl: "https://generativelanguage.googleapis.com/v1beta/openai",
	}

	configGroq = &config{
		ID:      provider.Groq,
		BaseUrl: "https://api.groq.com/openai/v1",
	}

	configXai = &config{
		ID:      provider.Xai,
		BaseUrl: "https://api.x.ai/v1",
	}

	configMoonshot = &config{
		ID:      provider.Moonshot,
		BaseUrl: "https://api.moonshot.ai/v1",
	}

	configBaseten = &config{
		ID:      provider.Baseten,
		BaseUrl: "https://inference.baseten.co/v1",
	}
)

func (c *config) clientConfig(apiKey string) openai.ClientConfig {
	clientConfig := openai.DefaultConfig(apiKey)
	clientConfig.BaseURL = c.BaseUrl
	return clientConfig
}

// Client generates messages, transcribes speech and answers decisions through
// OpenAI's API and the APIs compatible with it.
type Client struct {
	config       *config
	apiKey       string
	client       *openai.Client
	client2      openai2.Client
	modelService *provider.ModelService
}

func newClient(apiKey string, modelService *provider.ModelService, config *config) *Client {
	return &Client{
		config:       config,
		apiKey:       apiKey,
		client:       openai.NewClientWithConfig(config.clientConfig(apiKey)),
		client2:      openai2.NewClient(option.WithAPIKey(apiKey), option.WithBaseURL(config.BaseUrl)),
		modelService: modelService,
	}
}

func NewClient(apiKey string, modelService *provider.ModelService) *Client {
	return newClient(apiKey, modelService, configOpenAI)
}

func NewGroqClient(apiKey string, modelService *provider.ModelService) *Client {
	return newClient(apiKey, modelService, configGroq)
}

func NewCerebrasClient(apiKey string, modelService *provider.ModelService) *Client {
	return newClient(apiKey, modelService, configCerebras)
}

func NewGoogleClient(apiKey string, modelService *provider.ModelService) *Client {
	return newClient(apiKey, modelService, configGoogle)
}

func NewXaiClient(apiKey string, modelService *provider.ModelService) *Client {
	return newClient(apiKey, modelService, configXai)
}

func NewMoonshotClient(apiKey string, modelService *provider.ModelService) *Client {
	return newClient(apiKey, modelService, configMoonshot)
}

func NewBasetenClient(apiKey string, modelService *provider.ModelService) *Client {
	return newClient(apiKey, modelService, configBaseten)
}

// apiError codes a failed call as provider.PostJSON does. The SDK's error text
// stops at the status line, so the provider's answer is put back.
func apiError(err error, action string) error {
	var apiError *openai2.Error
	if !errors.As(err, &apiError) {
		return status.FromError(err, "%s", action).Err()
	}
	return status.Errorf(provider.CodeFromHTTPStatus(apiError.StatusCode), "%s: HTTP status %d: %s", action, apiError.StatusCode, apiError.RawJSON()).Err()
}

// Implements the provider.Provider interface.
func (c *Client) ProviderId() string { return c.config.ID }

// Implements the provider.Provider interface.
func (c *Client) Start(context.Context) error { return nil }

// Implements the provider.Provider interface.
func (c *Client) Stop() {}

// Implements the provider.GenerateMessageClient interface.
func (c *Client) StreamGenerateMessage(
	ctx context.Context,
	request *aiservicepb.GenerateMessageRequest,
	messages []*aipb.Message,
	sender *provider.AsyncMessageContentSender,
) error {
	if c.config.ResponsesAPI {
		return c.streamResponse(ctx, request, messages, sender)
	}
	return c.streamChatCompletion(ctx, request, messages, sender)
}

// Verify interface compliance at compile time.
var (
	_ provider.SpeechToTextClient    = (*Client)(nil)
	_ provider.GenerateMessageClient = (*Client)(nil)
	_ provider.CreateDecisionClient  = (*Client)(nil)
	_ provider.TextToEmbeddingClient = (*Client)(nil)
)
