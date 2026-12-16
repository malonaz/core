package sat

import (
	"context"
	"strconv"
	"testing"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/sat"
	"github.com/malonaz/core/go/uuid"
)

var (
	ctx             = context.Background()
	aiServiceClient aiservicepb.AiServiceClient
)

const (
	aiServicePort = 9090

	// The scriptable mock model registered by the mock provider.
	mockModel = "providers/mock/models/mock-1"
)

func newChatParent() string {
	return (&aipb.ChatRn{
		Organization: uuid.MustNewV7().String(),
		User:         uuid.MustNewV7().String(),
		Chat:         uuid.MustNewV7().String(),
	}).String()
}

func TestMain(m *testing.M) {
	config := &sat.Config{
		SUTS: []sat.SUT{{
			Name: "ai-service",
			Path: "cmd/ai-service/ai-service",
			Args: []string{
				"--ai-service-external-grpc.port", strconv.Itoa(aiServicePort),
				"--ai-service-external-grpc.disable-tls",
				"--ai-service.mock-provider",
			},
		}},
		Databases: []sat.Database{{Namespace: "ai", Directory: "go/ai/migrations"}},
	}
	sat.Main(m, config, func(ctx context.Context, s *sat.SAT) error {
		aiServiceClient = aiservicepb.NewAiServiceClient(s.MustConnect(aiServicePort))
		return nil
	})
}
