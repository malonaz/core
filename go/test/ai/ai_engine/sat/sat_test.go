package sat

import (
	"context"
	"strconv"
	"testing"

	aienginepb "github.com/malonaz/core/genproto/ai/ai_engine/v1"
	"github.com/malonaz/core/go/sat"
)

var (
	ctx            = context.Background()
	aiEngineClient aienginepb.AiEngineClient
)

const aiEnginePort = 9090

func TestMain(m *testing.M) {
	// The engine's reflection client points at the engine's own gRPC server: the engine
	// introspects (and builds tools for) itself.
	config := &sat.Config{
		SUTS: []sat.SUT{{
			Name: "ai-engine",
			Path: "cmd/ai-engine/ai-engine",
			Port: aiEnginePort,
			Args: []string{
				"--ai-engine-external-grpc.port", strconv.Itoa(aiEnginePort),
				"--ai-engine-external-grpc.disable-tls",
				"--ai-engine-external-grpc.enable-reflection",
				"--server-reflection-grpc.host", "localhost",
				"--server-reflection-grpc.port", strconv.Itoa(aiEnginePort),
				"--server-reflection-grpc.disable-tls",
				"--ai-engine.default-model", "providers/mock/models/mock-1",
			},
		}},
	}
	sat.Main(m, config, func(ctx context.Context, s *sat.SAT) error {
		aiEngineClient = aienginepb.NewAiEngineClient(s.MustConnect(aiEnginePort))
		return nil
	})
}
