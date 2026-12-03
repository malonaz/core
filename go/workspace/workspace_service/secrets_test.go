package workspace_service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

// updateSecrets is a request replacing the environment's secrets.
func updateSecrets(secrets ...*pb.Secret) *pb.UpdateEnvironmentRequest {
	return &pb.UpdateEnvironmentRequest{
		Environment: &pb.Environment{Name: "environment", Secrets: secrets},
		UpdateMask:  &fieldmaskpb.FieldMask{Paths: []string{"secrets"}},
	}
}

func TestUpdateEnvironment(t *testing.T) {
	service, err := New(&Opts{Directory: t.TempDir()})
	require.NoError(t, err)

	// The pod starts with no secrets.
	getEnvironmentRequest := &pb.GetEnvironmentRequest{Name: "environment"}
	environment, err := service.GetEnvironment(context.Background(), getEnvironmentRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.Environment{Name: "environment"}, environment)

	// The update returns, and a get reads, the env vars without their values.
	updateEnvironmentRequest := updateSecrets(
		&pb.Secret{EnvVar: "GH_TOKEN", Value: []byte("it's $HOME")},
		&pb.Secret{EnvVar: "OTHER", Value: []byte("other")},
	)
	expected := &pb.Environment{Name: "environment", Secrets: []*pb.Secret{{EnvVar: "GH_TOKEN"}, {EnvVar: "OTHER"}}}
	environment, err = service.UpdateEnvironment(context.Background(), updateEnvironmentRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, expected, environment)
	environment, err = service.GetEnvironment(context.Background(), getEnvironmentRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, expected, environment)

	// Every command gets them as env vars, unexpanded.
	command := &pb.Command{Command: `printf '%s|%s' "$GH_TOKEN" "$OTHER"`}
	createCommandRequest := &pb.CreateCommandRequest{Command: command}
	exited, err := service.CreateCommand(context.Background(), createCommandRequest)
	require.NoError(t, err)
	require.Equal(t, "it's $HOME|other", exited.GetOutput())

	// A replacement drops the secrets it leaves out.
	_, err = service.UpdateEnvironment(context.Background(), updateSecrets(&pb.Secret{EnvVar: "OTHER", Value: []byte("new")}))
	require.NoError(t, err)
	exited, err = service.CreateCommand(context.Background(), createCommandRequest)
	require.NoError(t, err)
	require.Equal(t, "|new", exited.GetOutput())
}

func TestUpdateEnvironmentInvalid(t *testing.T) {
	service, err := New(&Opts{Directory: t.TempDir()})
	require.NoError(t, err)
	otherName := updateSecrets()
	otherName.Environment.Name = "environments/other"
	otherPath := updateSecrets()
	otherPath.UpdateMask.Paths = []string{"name"}
	for name, testCase := range map[string]struct {
		request *pb.UpdateEnvironmentRequest
		code    codes.Code
	}{
		"duplicate env var": {request: updateSecrets(&pb.Secret{EnvVar: "A"}, &pb.Secret{EnvVar: "A"}), code: codes.InvalidArgument},
		"NUL in value":      {request: updateSecrets(&pb.Secret{EnvVar: "A", Value: []byte{'x', 0}}), code: codes.InvalidArgument},
		"other path":        {request: otherPath, code: codes.InvalidArgument},
		"other name":        {request: otherName, code: codes.NotFound},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := service.UpdateEnvironment(context.Background(), testCase.request)
			grpcrequire.Error(t, testCase.code, err)
		})
	}
}
