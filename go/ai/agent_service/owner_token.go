package agent_service

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc/codes"

	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	"github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/grpc/status"
)

// ownerTokenRenewal is how long before it expires the owner's token is exchanged again, so no call starts on one
// about to lapse.
const ownerTokenRenewal = time.Minute

// ownerToken is the token a turn's generations and tool calls carry: exchanged for the agent's owner, the agent its actor, so the
// owner's own grants decide each call.
type ownerToken struct {
	mutex       sync.Mutex
	accessToken string
	expireTime  time.Time
}

// asOwner returns ctx making calls as the agent's owner, their token its one credential. Each request reads the token
// anew, so a call outliving one (an awaited operation's waits) goes on with the next.
func (b *toolbox) asOwner(ctx context.Context) (context.Context, error) {
	return b.ownerToken.asOwner(ctx, b.service, b.agent.GetName())
}

// asOwner returns ctx making calls as agentName's owner, exchanging and renewing the token per call.
func (t *ownerToken) asOwner(ctx context.Context, service *Service, agentName string) (context.Context, error) {
	authorize := func(ctx context.Context) (map[string]string, error) {
		return t.authorization(ctx, service, agentName)
	}
	if _, err := authorize(ctx); err != nil {
		return nil, err
	}
	return grpc.WithCallMetadata(withoutIdentity(ctx), authorize), nil
}

// authorization returns the metadata carrying the owner's token, exchanged again once it is about to lapse.
func (t *ownerToken) authorization(ctx context.Context, service *Service, agentName string) (map[string]string, error) {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	if time.Until(t.expireTime) < ownerTokenRenewal {
		agentRn, err := agentpb.ParseAgentRn(agentName)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
		}
		exchangeTokenRequest := &authenticationpb.ExchangeTokenRequest{
			Issuer:  service.opts.OwnerTokenIssuer,
			Subject: agentRn.UserRn().String(),
			Actor:   agentName,
		}
		exchangeTokenResponse, err := service.tokenServiceClient.ExchangeToken(service.asService(ctx), exchangeTokenRequest)
		if err != nil {
			return nil, status.FromError(err, "exchanging a token for %s", exchangeTokenRequest.GetSubject()).Err()
		}
		t.accessToken = exchangeTokenResponse.GetAccessToken()
		t.expireTime = exchangeTokenResponse.GetExpireTime().AsTime()
	}
	return map[string]string{"authorization": "Bearer " + t.accessToken}, nil
}
