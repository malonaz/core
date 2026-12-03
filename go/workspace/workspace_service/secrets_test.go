package workspace_service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestSetSecrets(t *testing.T) {
	service, err := New(&Opts{Directory: t.TempDir()})
	require.NoError(t, err)

	setSecretsRequest := &pb.SetSecretsRequest{Secrets: []*pb.Secret{
		{EnvVar: "GH_TOKEN", Value: []byte("it's $HOME")},
		{EnvVar: "OTHER", Value: []byte("other")},
	}}
	_, err = service.SetSecrets(context.Background(), setSecretsRequest)
	require.NoError(t, err)

	// Every command gets them as env vars, unexpanded.
	runCommandRequest := &pb.RunCommandRequest{Command: `printf '%s|%s' "$GH_TOKEN" "$OTHER"`}
	runCommandResponse, err := service.RunCommand(context.Background(), runCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.RunCommandResponse{Output: "it's $HOME|other"}, runCommandResponse)

	// A replacement drops the secrets it leaves out.
	setSecretsRequest = &pb.SetSecretsRequest{Secrets: []*pb.Secret{{EnvVar: "OTHER", Value: []byte("new")}}}
	_, err = service.SetSecrets(context.Background(), setSecretsRequest)
	require.NoError(t, err)
	runCommandResponse, err = service.RunCommand(context.Background(), runCommandRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.RunCommandResponse{Output: "|new"}, runCommandResponse)
}

func TestSetSecretsInvalid(t *testing.T) {
	service, err := New(&Opts{Directory: t.TempDir()})
	require.NoError(t, err)
	for name, secrets := range map[string][]*pb.Secret{
		"duplicate env var": {{EnvVar: "A"}, {EnvVar: "A"}},
		"NUL in value":      {{EnvVar: "A", Value: []byte{'x', 0}}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := service.SetSecrets(context.Background(), &pb.SetSecretsRequest{Secrets: secrets})
			grpcrequire.Error(t, codes.InvalidArgument, err)
		})
	}
}
