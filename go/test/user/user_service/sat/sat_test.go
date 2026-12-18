package sat

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	userservicepb "github.com/malonaz/core/genproto/test/user/user_service/v1"
	userpb "github.com/malonaz/core/genproto/test/user/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/sat"
)

var (
	ctx               = context.Background()
	userServiceClient userservicepb.UserServiceClient
)

const userServicePort = 9090

func userName(t *testing.T, organization, userID string) string {
	t.Helper()
	userRn, err := userpb.NewUserRn(organization, userID)
	require.NoError(t, err)
	return userRn.String()
}

func allUsersParent(t *testing.T, organization string) string {
	t.Helper()
	return userName(t, organization, aip.Wildcard)
}

func TestMain(m *testing.M) {
	config := &sat.Config{
		SUTS: []sat.SUT{{
			Name: "user-service",
			Path: "cmd/user-service/user-service",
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
