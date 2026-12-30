// Package revocation_service serves the revocations go/authentication/v2's interceptor reads
// (lores/authentication/overview, Revocation).
package revocation_service

import (
	"context"

	authentication "github.com/malonaz/core/go/authentication/v2"
)

type Opts struct {
	AuthenticationConfig string `long:"authentication-config" env:"AUTHENTICATION_CONFIG" required:"true" description:"The authentication configuration, naming the issuers whose tokens may be revoked"`
	MaxSubjects          int64  `long:"max-subjects" env:"MAX_SUBJECTS" default:"1000000" description:"The most subjects the revocations in force name together: every server holds them in memory, about 160 MB a million"`
}

type runtime struct {
	issuerIDSet map[string]struct{}
}

func newRuntime(opts *Opts) (*runtime, error) {
	configuration, err := authentication.LoadConfiguration(opts.AuthenticationConfig)
	if err != nil {
		return nil, err
	}
	issuerIDSet := map[string]struct{}{}
	for _, issuer := range configuration.GetIssuers() {
		issuerIDSet[issuer.GetId()] = struct{}{}
	}
	return &runtime{issuerIDSet: issuerIDSet}, nil
}

func (s *Service) start(context.Context) (func(), error) { return func() {}, nil }
