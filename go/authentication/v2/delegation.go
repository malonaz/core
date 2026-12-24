package authentication

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	coregrpc "github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	// delegationRenewal is how long before it expires a delegated token is exchanged again, so no call starts on one
	// about to lapse.
	delegationRenewal = time.Minute
	// delegationIdle is how long a delegated token no call reads is kept.
	delegationIdle = time.Hour
)

// OnBehalfOf returns ctx making calls as the subject, the actor acting for them: each call carries a token of the
// configuration's delegation issuer as its one credential, so the subject's own grants decide it. The token is
// exchanged through the TokenService by the service account ctx's calls are made as (As's, else the account serving
// the call ctx belongs to), shared by every such context of the process, and exchanged again a minute before it
// expires: each call reads it as it is sent, so a context outliving one token goes on with the next. Any other identity
// on ctx is dropped. A call that cannot get one fails: unconfigured, PERMISSION_DENIED from the exchange rules, or
// UNAUTHENTICATED for a subject the host does not know.
func OnBehalfOf(ctx context.Context, subject, actor string) context.Context {
	account, _ := ctx.Value(accountKey{}).(*serviceAccount)
	callMetadata := func(ctx context.Context) (map[string]string, error) {
		if account == nil {
			return nil, status.Errorf(codes.Internal, "calling on behalf of %s: no service account makes this context's calls, to exchange its token", subject).Err()
		}
		return account.delegation.metadata(ctx, account, subject, actor)
	}
	return coregrpc.WithCallMetadata(metadata.NewOutgoingContext(ctx, metadata.MD{}), callMetadata)
}

// ExchangeThrough names the TokenService the tokens of calls made OnBehalfOf a subject are exchanged through. Call it
// before serving.
func (i *Interceptor) ExchangeThrough(tokenServiceClient authenticationpb.TokenServiceClient) {
	i.delegation.tokenServiceClient = tokenServiceClient
}

// accountKey holds the service account a context's calls are made as, which exchanges its delegated tokens.
type accountKey struct{}

func withAccount(ctx context.Context, account *serviceAccount) context.Context {
	return context.WithValue(ctx, accountKey{}, account)
}

// delegation holds the tokens of the calls made OnBehalfOf a subject, by exchanging account, subject and actor.
type delegation struct {
	// issuer is the configuration's delegation issuer, empty when it names none.
	issuer             string
	tokenServiceClient authenticationpb.TokenServiceClient
	mutex              sync.Mutex
	keyToToken         map[delegationKey]*delegatedToken
	sweepTime          time.Time
}

type delegationKey struct {
	account, subject, actor string
}

type delegatedToken struct {
	// mutex is held while exchanging, so that concurrent calls exchange once.
	mutex       sync.Mutex
	accessToken string
	expireTime  time.Time
	// readTime is when a call last read it, guarded by the delegation's mutex.
	readTime time.Time
}

func newDelegation(issuer string) *delegation {
	return &delegation{issuer: issuer, keyToToken: map[delegationKey]*delegatedToken{}}
}

// metadata returns the metadata carrying the subject's token, exchanged as the account when about to lapse.
func (d *delegation) metadata(ctx context.Context, account *serviceAccount, subject, actor string) (map[string]string, error) {
	if d.issuer == "" {
		return nil, status.Errorf(codes.Internal, "calling on behalf of %s: the authentication configuration names no delegation_issuer", subject).Err()
	}
	if d.tokenServiceClient == nil {
		return nil, status.Errorf(codes.Internal, "calling on behalf of %s: no TokenService to exchange its token through", subject).Err()
	}
	token := d.token(delegationKey{account: account.subject, subject: subject, actor: actor})
	token.mutex.Lock()
	defer token.mutex.Unlock()
	if time.Until(token.expireTime) < delegationRenewal {
		exchangeTokenRequest := &authenticationpb.ExchangeTokenRequest{Issuer: d.issuer, Subject: subject, Actor: actor}
		// The account calling as itself, as only it may exchange.
		exchangeCtx := coregrpc.WithCallMetadata(metadata.NewOutgoingContext(ctx, metadata.MD{}), carrier{account: account, session: account.session()}.metadata)
		exchangeTokenResponse, err := d.tokenServiceClient.ExchangeToken(exchangeCtx, exchangeTokenRequest)
		if err != nil {
			return nil, exchangeError(err, subject, actor)
		}
		token.accessToken, token.expireTime = exchangeTokenResponse.GetAccessToken(), exchangeTokenResponse.GetExpireTime().AsTime()
	}
	return map[string]string{metadataKeyAuthorization: "Bearer " + token.accessToken}, nil
}

// token returns the token of a key, forgetting those no call read for a while.
func (d *delegation) token(key delegationKey) *delegatedToken {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	now := time.Now()
	if now.Sub(d.sweepTime) > delegationIdle {
		for otherKey, token := range d.keyToToken {
			if now.Sub(token.readTime) > delegationIdle {
				delete(d.keyToToken, otherKey)
			}
		}
		d.sweepTime = now
	}
	token, ok := d.keyToToken[key]
	if !ok {
		token = &delegatedToken{}
		d.keyToToken[key] = token
	}
	token.readTime = now
	return token
}

// exchangeError is a refused exchange as the call's error. gRPC turns a credential's control plane codes into INTERNAL
// (gRFC A54): a subject the host does not know or cannot exchange for reads UNAUTHENTICATED instead.
func exchangeError(err error, subject, actor string) error {
	code := status.Code(err)
	switch code {
	case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.FailedPrecondition, codes.Aborted, codes.OutOfRange, codes.DataLoss:
		code = codes.Unauthenticated
	}
	return status.Errorf(code, "exchanging a token for %s acted for by %q: %v", subject, actor, err).Err()
}
