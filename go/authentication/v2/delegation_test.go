package authentication_test

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"

	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	librarypb "github.com/malonaz/core/genproto/test/library/library_service/v1"
	authentication "github.com/malonaz/core/go/authentication/v2"
	"github.com/malonaz/core/go/grpc/status"
)

// countedSubjects is the host, counting the exchanges for each subject.
type countedSubjects struct {
	mutex              sync.Mutex
	subjectToExchanges map[string]int
}

func (s *countedSubjects) Claims(ctx context.Context, issuer, subject string) (map[string]any, error) {
	s.mutex.Lock()
	s.subjectToExchanges[subject]++
	s.mutex.Unlock()
	return host(ctx, issuer, subject)
}

func (s *countedSubjects) exchanges(subject string) int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.subjectToExchanges[subject]
}

// delegationPlatform is the platform delegating to the agent issuer, exchanged for lifetime, through a TokenService it
// serves.
type delegationPlatform struct {
	*platform
	fixture  *fixture
	subjects *countedSubjects
	library  librarypb.LibraryServiceClient
}

func newDelegationPlatform(t *testing.T, lifetime time.Duration) *delegationPlatform {
	t.Helper()
	f := newFixture(t)
	withExchange(f)
	f.configuration.Issuers[1].ExchangeLifetime = durationpb.New(lifetime)
	f.configuration.DelegationIssuer = "agent"
	p := &delegationPlatform{platform: newPlatform(t, f), fixture: f, subjects: &countedSubjects{subjectToExchanges: map[string]int{}}}
	tokenServer := p.newServer()
	authenticationpb.RegisterTokenServiceServer(tokenServer, newTokenService(t, f, p.subjects))
	socket := filepath.Join(p.directory, "token.socket")
	p.serve(t, tokenServer, socket)
	p.interceptor.ExchangeThrough(authenticationpb.NewTokenServiceClient(p.dial(t, socket)))
	p.library = librarypb.NewLibraryServiceClient(p.dial(t, p.librarySocket))
	return p
}

func TestOnBehalfOf(t *testing.T) {
	p := newDelegationPlatform(t, 10*time.Minute)

	t.Run("calls are made as the subject, the actor acting, on one token exchanged by the account", func(t *testing.T) {
		for range 2 {
			_, err := p.library.GetBook(authentication.OnBehalfOf(p.as(t, "worker"), alice, "agents/1"), getBookRequest)
			require.NoError(t, err)
			seen := p.platform.library.last()
			require.Equal(t, alice, seen.session.GetPrincipal().GetSubject())
			require.Equal(t, "agents/1", seen.session.GetActor().GetSubject())
			require.Nil(t, seen.session.GetCaller())
		}
		require.Equal(t, 1, p.subjects.exchanges(alice))
	})
	t.Run("any other identity on the context is dropped", func(t *testing.T) {
		ctx := metadata.NewOutgoingContext(p.as(t, "worker"), apiKey("key-1"))
		_, err := p.library.GetBook(authentication.OnBehalfOf(ctx, alice, "agents/1"), getBookRequest)
		require.NoError(t, err)
		require.Equal(t, alice, p.platform.library.last().session.GetPrincipal().GetSubject())
	})
	t.Run("a handler's context exchanges as the account serving its call", func(t *testing.T) {
		handler := func(ctx context.Context, _ any) (any, error) {
			return p.library.GetBook(authentication.OnBehalfOf(ctx, alice, "agents/2"), getBookRequest)
		}
		ctx := metadata.NewIncomingContext(context.Background(), bearer(p.fixture.token(t, nil)))
		_, err := p.interceptor.Unary()(ctx, getBookRequest, &grpc.UnaryServerInfo{FullMethod: getBookMethod}, handler)
		require.NoError(t, err)
		require.Equal(t, "agents/2", p.platform.library.last().session.GetActor().GetSubject())
	})
	t.Run("an exchange the rules refuse", func(t *testing.T) {
		_, err := p.library.GetBook(authentication.OnBehalfOf(p.as(t, "gateway"), alice, "agents/1"), getBookRequest)
		require.True(t, status.HasCode(err, codes.PermissionDenied), "gateway holds no exchanger: %v", err)
		_, err = p.library.GetBook(authentication.OnBehalfOf(p.as(t, "worker"), alice, "users/mallory"), getBookRequest)
		require.True(t, status.HasCode(err, codes.PermissionDenied), "the rule reads the actor: %v", err)
	})
	t.Run("a subject the host does not know", func(t *testing.T) {
		_, err := p.library.GetBook(authentication.OnBehalfOf(p.as(t, "worker"), "organizations/1/users/ghost", "agents/1"), getBookRequest)
		require.True(t, status.HasCode(err, codes.Unauthenticated), "%v", err)
		require.ErrorContains(t, err, "no subject organizations/1/users/ghost")
	})
	t.Run("a context no service account makes calls on", func(t *testing.T) {
		_, err := p.library.GetBook(authentication.OnBehalfOf(context.Background(), alice, "agents/1"), getBookRequest)
		require.True(t, status.HasCode(err, codes.Internal), "%v", err)
		require.ErrorContains(t, err, "no service account makes this context's calls")
	})
}

// A token about to lapse is exchanged again as the next call is sent, on the same context: one exchanged for less than
// the minute before expiry it is renewed in is exchanged for every call.
func TestOnBehalfOfRenewsTheToken(t *testing.T) {
	p := newDelegationPlatform(t, 30*time.Second)
	ctx := authentication.OnBehalfOf(p.as(t, "worker"), alice, "agents/1")

	for range 2 {
		_, err := p.library.GetBook(ctx, getBookRequest)
		require.NoError(t, err)
	}

	require.Equal(t, 2, p.subjects.exchanges(alice))
}

func TestOnBehalfOfUnconfigured(t *testing.T) {
	t.Run("no delegation issuer", func(t *testing.T) {
		f := newFixture(t)
		p := newPlatform(t, f)
		library := librarypb.NewLibraryServiceClient(p.dial(t, p.librarySocket))
		_, err := library.GetBook(authentication.OnBehalfOf(p.as(t, "worker"), alice, "agents/1"), getBookRequest)
		require.True(t, status.HasCode(err, codes.Internal), "%v", err)
		require.ErrorContains(t, err, "names no delegation_issuer")
	})
	t.Run("no TokenService", func(t *testing.T) {
		f := newFixture(t)
		withExchange(f)
		f.configuration.DelegationIssuer = "agent"
		p := newPlatform(t, f)
		library := librarypb.NewLibraryServiceClient(p.dial(t, p.librarySocket))
		_, err := library.GetBook(authentication.OnBehalfOf(p.as(t, "worker"), alice, "agents/1"), getBookRequest)
		require.True(t, status.HasCode(err, codes.Internal), "%v", err)
		require.ErrorContains(t, err, "no TokenService")
	})
	for name, issuer := range map[string]string{"an issuer not exchanged for": "test", "an unknown issuer": "ghost"} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			withExchange(f)
			f.configuration.DelegationIssuer = issuer
			_, err := f.build(t)
			require.ErrorContains(t, err, "the delegation issuer must name an issuer with an exchange_lifetime")
		})
	}
}
