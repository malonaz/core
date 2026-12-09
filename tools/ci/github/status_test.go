package github_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/tools/ci/github"
)

func TestAttestationFormatAndParse(t *testing.T) {
	attestation := github.Attestation{
		Fingerprint: "abcdef0123456789",
		TreeSHA:     "1111222233334444",
		BaseSHA:     "5555666677778888",
		ConfigHash:  "9999aaaabbbbcccc",
	}
	description := attestation.FormatDescription()
	require.LessOrEqual(t, len(description), 140)

	parsed, ok := github.ParseDescription(description)
	require.True(t, ok)
	require.Equal(t, github.Attestation{
		Fingerprint: "abcdef012345",
		TreeSHA:     "111122223333",
		BaseSHA:     "555566667777",
		ConfigHash:  "9999aaaabbbb",
	}, parsed)
	require.True(t, parsed.Matches(attestation, true))
	require.False(t, parsed.Matches(github.Attestation{
		Fingerprint: attestation.Fingerprint,
		TreeSHA:     "deadbeef0000",
		BaseSHA:     attestation.BaseSHA,
		ConfigHash:  attestation.ConfigHash,
	}, true))
}

func TestHTTPClientPostAndFindAttestation(t *testing.T) {
	ctx := context.Background()
	expected := github.Attestation{
		Fingerprint: "abcdef0123456789",
		TreeSHA:     "1111222233334444",
		BaseSHA:     "5555666677778888",
		ConfigHash:  "9999aaaabbbbcccc",
	}

	type postedPayload struct {
		State       string `json:"state"`
		Context     string `json:"context"`
		Description string `json:"description"`
	}
	var received postedPayload

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		require.Equal(t, "Bearer test-token", request.Header.Get("Authorization"))
		switch request.URL.Path {
		case "/repos/shogun-hearth/onikisu/statuses/headsha123":
			require.Equal(t, http.MethodPost, request.Method)
			require.NoError(t, json.NewDecoder(request.Body).Decode(&received))
			writer.WriteHeader(http.StatusCreated)
		case "/repos/shogun-hearth/onikisu/commits/headsha123/statuses":
			writer.Header().Set("Content-Type", "application/json")
			_, _ = writer.Write([]byte(`[{"state":"success","context":"tools-ci/workspace/ci","description":"` + expected.FormatDescription() + `","creator":{"login":"jackscott"}}]`))
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client := github.NewHTTPClient("test-token", server.URL)
	require.NoError(t, client.PostAttestation(ctx, "shogun-hearth", "onikisu", "headsha123", "ci", expected))
	require.Equal(t, postedPayload{
		State:       "success",
		Context:     "tools-ci/workspace/ci",
		Description: expected.FormatDescription(),
	}, received)

	match, ok, err := client.FindAttestation(ctx, "shogun-hearth", "onikisu", []string{"headsha123"}, "ci", expected, true, nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, &github.AttestationMatch{
		SHA:         "headsha123",
		Creator:     "jackscott",
		Description: expected.FormatDescription(),
	}, match)

	// Disallowed actor returns no match.
	disallowedSet := map[string]struct{}{"otheruser": {}}
	_, ok, err = client.FindAttestation(ctx, "shogun-hearth", "onikisu", []string{"headsha123"}, "ci", expected, true, disallowedSet)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestHTTPClientErrorPaths(t *testing.T) {
	ctx := context.Background()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusInternalServerError)
		_, _ = writer.Write([]byte("boom"))
	}))
	defer server.Close()

	client := github.NewHTTPClient("test-token", server.URL)
	err := client.PostAttestation(ctx, "o", "r", "sha", "ci", github.Attestation{})
	require.Error(t, err)

	_, _, err = client.FindAttestation(ctx, "o", "r", []string{"sha"}, "ci", github.Attestation{}, true, nil)
	require.Error(t, err)

	noTokenClient := github.NewHTTPClient("", server.URL)
	require.Error(t, noTokenClient.PostAttestation(ctx, "o", "r", "sha", "ci", github.Attestation{}))
}
