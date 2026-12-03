package workspace_service

import (
	"bytes"
	"context"
	"os"

	"google.golang.org/grpc/codes"

	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// environmentName is the name of the pod's one environment.
const environmentName = "environment"

// GetEnvironment implements the interface: the env vars its secrets set, never their values.
func (s *Service) GetEnvironment(ctx context.Context, request *pb.GetEnvironmentRequest) (*pb.Environment, error) {
	if request.GetName() != environmentName {
		return nil, status.Errorf(codes.NotFound, "environment %s does not exist", request.GetName()).Err()
	}
	return s.environment(), nil
}

// UpdateEnvironment implements the interface: the secrets stay in memory, never on disk.
func (s *Service) UpdateEnvironment(ctx context.Context, request *pb.UpdateEnvironmentRequest) (*pb.Environment, error) {
	if name := request.GetEnvironment().GetName(); name != environmentName {
		return nil, status.Errorf(codes.NotFound, "environment %s does not exist", name).Err()
	}
	paths := request.GetUpdateMask().GetPaths()
	if len(paths) != 1 || (paths[0] != "secrets" && paths[0] != "*") {
		return nil, status.Errorf(codes.InvalidArgument, "update_mask must be secrets or *, got %v", paths).Err()
	}
	envVarSet := map[string]bool{}
	envVars := make([]string, 0, len(request.GetEnvironment().GetSecrets()))
	env := make([]string, 0, len(request.GetEnvironment().GetSecrets()))
	for _, secret := range request.GetEnvironment().GetSecrets() {
		if envVarSet[secret.GetEnvVar()] {
			return nil, status.Errorf(codes.InvalidArgument, "duplicate env var %s", secret.GetEnvVar()).Err()
		}
		envVarSet[secret.GetEnvVar()] = true
		if bytes.IndexByte(secret.GetValue(), 0) >= 0 {
			return nil, status.Errorf(codes.InvalidArgument, "secret %s holds a NUL byte", secret.GetEnvVar()).Err()
		}
		envVars = append(envVars, secret.GetEnvVar())
		env = append(env, secret.GetEnvVar()+"="+string(secret.GetValue()))
	}
	s.secretsMutex.Lock()
	s.secretEnvVars, s.secretEnv = envVars, env
	s.secretsMutex.Unlock()
	return s.environment(), nil
}

// environment returns the pod's environment, its secrets without their values.
func (s *Service) environment() *pb.Environment {
	s.secretsMutex.RLock()
	defer s.secretsMutex.RUnlock()
	environment := &pb.Environment{Name: environmentName}
	for _, envVar := range s.secretEnvVars {
		environment.Secrets = append(environment.Secrets, &pb.Secret{EnvVar: envVar})
	}
	return environment
}

// commandEnv returns the env of a command: the server's, then the secrets.
func (s *Service) commandEnv() []string {
	s.secretsMutex.RLock()
	defer s.secretsMutex.RUnlock()
	return append(os.Environ(), s.secretEnv...)
}
