package sat

import (
	"context"
	"strconv"
	"testing"

	"github.com/malonaz/core/go/sat"
	"github.com/malonaz/core/go/uuid"

	userservicepb "github.com/malonaz/core/genproto/test/user/user_service/v1"
)

var (
	ctx               = context.Background()
	userServiceClient userservicepb.UserServiceClient
)

const userServicePort = 9090

func getOrganizationParent() string {
	return "organizations/" + uuid.MustNewV7().String()
}

func TestMain(m *testing.M) {
	config := &sat.Config{
		SUTS: []sat.SUT{{
			Name: "user-service",
			Path: "cmd/user-service/user-service",
			Port: userServicePort,
			Args: []string{
				"--user-service-external-grpc.port", strconv.Itoa(userServicePort),
				"--user-service-external-grpc.disable-tls",
			},
		}},
		Databases: []sat.Database{{Namespace: "user", Directory: "go/test/user/migrations"}},
		Nats:      true,
	}
	sat.Main(m, config, func(ctx context.Context, s *sat.SAT) error {
		userServiceClient = userservicepb.NewUserServiceClient(s.MustConnect(userServicePort))
		return nil
	})
}
