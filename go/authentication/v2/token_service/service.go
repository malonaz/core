// Package token_service serves TokenService.ExchangeToken (lores/authentication/overview, Exchange) for a host whose
// subjects are a static list: tokens of its configured issuers, signed with symmetric keys, for the listed subjects
// alone, with no claims of their own: each issuer's grants_cel says what its tokens grant.
package token_service

import (
	"context"
	"fmt"
	"slices"

	"google.golang.org/grpc/codes"

	authentication "github.com/malonaz/core/go/authentication/v2"
	"github.com/malonaz/core/go/grpc/status"
)

type Opts struct {
	AuthenticationConfig string            `long:"authentication-config" env:"AUTHENTICATION_CONFIG" required:"true" description:"The authentication configuration, naming the issuers exchanged for"`
	SymmetricKeys        map[string]string `long:"symmetric-key" env:"SYMMETRIC_KEYS" env-delim:"," key-value-delimiter:"=" description:"The secret signing an exchanged issuer's tokens (HS256), as issuer=secret. Repeatable: one per issuer with an exchange_lifetime"`
	Subjects             []string          `long:"subject" env:"SUBJECTS" env-delim:"," required:"true" description:"The subjects tokens are exchanged for: any other is NOT_FOUND. Repeatable"`
}

type runtime struct {
	*authentication.TokenService
}

func newRuntime(opts *Opts) (*runtime, error) {
	return &runtime{}, nil
}

func (s *Service) start(ctx context.Context) (func(), error) {
	configuration, err := authentication.LoadConfiguration(s.opts.AuthenticationConfig)
	if err != nil {
		return nil, err
	}
	issuerIDToKey := make(map[string]string, len(s.opts.SymmetricKeys))
	for issuerID, secret := range s.opts.SymmetricKeys {
		if issuerIDToKey[issuerID], err = authentication.SymmetricKey(secret); err != nil {
			return nil, fmt.Errorf("wrapping the key of issuer %q: %w", issuerID, err)
		}
	}
	if s.TokenService, err = authentication.NewTokenService(ctx, configuration, s, issuerIDToKey); err != nil {
		return nil, fmt.Errorf("instantiating token service: %w", err)
	}
	return func() {}, nil
}

// Claims are none, for a listed subject: the issuer's mapping reads its `sub` alone.
func (s *Service) Claims(_ context.Context, _, subject string) (map[string]any, error) {
	if !slices.Contains(s.opts.Subjects, subject) {
		return nil, status.Errorf(codes.NotFound, "%s is no subject of this token service", subject).Err()
	}
	return map[string]any{}, nil
}
