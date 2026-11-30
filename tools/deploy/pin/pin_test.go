package pin

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

const testdata = "tools/deploy/testdata/"

func TestPin(t *testing.T) {
	manifests, err := os.ReadFile(testdata + "services.yaml")
	require.NoError(t, err)
	images := []Image{
		{Name: "server", Reference: "repo@sha256:server"},
		{Name: "frontend", Reference: "repo@sha256:frontend"},
	}
	envs := []Env{
		{Kind: "Deployment", Namespace: "app", Name: "server", Container: "server", Env: "SENTRY_RELEASE", Value: "server@abc"},
		{Kind: "Deployment", Namespace: "app", Name: "frontend", Container: "frontend", Env: "SANDBOX_IMAGE", Value: "repo@sha256:sandbox"},
	}
	pinned, err := Pin(manifests, images, envs)
	require.NoError(t, err)

	golden := testdata + "services_pinned.yaml"
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(golden, pinned, 0o644))
	}
	expected, err := os.ReadFile(golden)
	require.NoError(t, err)
	require.Equal(t, string(expected), string(pinned))
}

func TestPinRejectsUnmatched(t *testing.T) {
	manifests, err := os.ReadFile(testdata + "services.yaml")
	require.NoError(t, err)

	_, err = Pin(manifests, []Image{{Name: "missing", Reference: "repo@sha256:missing"}}, nil)
	require.EqualError(t, err, "no container runs image missing")

	_, err = Pin(manifests, nil, []Env{{Kind: "Deployment", Namespace: "app", Name: "server", Container: "sidecar", Env: "X", Value: "y"}})
	require.EqualError(t, err, "Deployment app/server: no container sidecar")

	_, err = Pin(manifests, nil, []Env{{Kind: "Deployment", Namespace: "other", Name: "server", Container: "server", Env: "X", Value: "y"}})
	require.EqualError(t, err, "no Deployment other/server")
}

func TestImageName(t *testing.T) {
	for reference, name := range map[string]string{
		"server":                              "server",
		"server:latest":                       "server",
		"server@sha256:abc":                   "server",
		"registry.example.com:5000/sidecar":   "registry.example.com:5000/sidecar",
		"registry.example.com:5000/sidecar:1": "registry.example.com:5000/sidecar",
	} {
		require.Equal(t, name, imageName(reference), reference)
	}
}
