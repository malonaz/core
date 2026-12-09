// Package github reads and writes workspace CI attestations via GitHub Commit Statuses.
package github

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

const (
	// StatusContextPrefix namespaces all workspace CI attestations in GitHub Commit Statuses.
	StatusContextPrefix = "tools-ci/workspace/"
	defaultBaseURL      = "https://api.github.com"
)

// Attestation holds the deterministic fingerprint fields encoded in a GitHub Commit Status.
type Attestation struct {
	Fingerprint string
	TreeSHA     string
	BaseSHA     string
	ConfigHash  string
}

// StatusContext returns the GitHub Commit Status context for a suite.
func StatusContext(suite string) string {
	return StatusContextPrefix + suite
}

// FormatDescription encodes an Attestation within GitHub's 140-character description limit.
func (attestation Attestation) FormatDescription() string {
	return fmt.Sprintf(
		"v1 fp=%s tree=%s base=%s cfg=%s",
		truncateHash(attestation.Fingerprint),
		truncateHash(attestation.TreeSHA),
		truncateHash(attestation.BaseSHA),
		truncateHash(attestation.ConfigHash),
	)
}

// ParseDescription decodes an Attestation from a GitHub Commit Status description.
func ParseDescription(description string) (Attestation, bool) {
	fields := strings.Fields(description)
	if len(fields) < 5 || fields[0] != "v1" {
		return Attestation{}, false
	}
	keyToValue := make(map[string]string, len(fields)-1)
	for _, field := range fields[1:] {
		key, value, ok := strings.Cut(field, "=")
		if !ok || key == "" {
			return Attestation{}, false
		}
		keyToValue[key] = value
	}
	attestation := Attestation{
		Fingerprint: keyToValue["fp"],
		TreeSHA:     keyToValue["tree"],
		BaseSHA:     keyToValue["base"],
		ConfigHash:  keyToValue["cfg"],
	}
	if attestation.Fingerprint == "" || attestation.TreeSHA == "" || attestation.ConfigHash == "" {
		return Attestation{}, false
	}
	return attestation, true
}

// Matches checks whether this attestation matches expected (checking BaseSHA only when baseSensitive is true).
func (attestation Attestation) Matches(expected Attestation, baseSensitive bool) bool {
	if truncateHash(attestation.TreeSHA) != truncateHash(expected.TreeSHA) {
		return false
	}
	if truncateHash(attestation.ConfigHash) != truncateHash(expected.ConfigHash) {
		return false
	}
	if baseSensitive && truncateHash(attestation.BaseSHA) != truncateHash(expected.BaseSHA) {
		return false
	}
	return truncateHash(attestation.Fingerprint) == truncateHash(expected.Fingerprint)
}

func truncateHash(hash string) string {
	if len(hash) > 12 {
		return hash[:12]
	}
	return hash
}

// AttestationMatch describes a verified workspace attestation found on GitHub.
type AttestationMatch struct {
	SHA         string
	Creator     string
	Description string
}

// StatusClient reads and writes GitHub Commit Statuses for workspace attestation.
type StatusClient interface {
	PostAttestation(ctx context.Context, owner string, repo string, sha string, suite string, attestation Attestation) error
	FindAttestation(ctx context.Context, owner string, repo string, candidateSHAs []string, suite string, expected Attestation, baseSensitive bool, allowedActorSet map[string]struct{}) (*AttestationMatch, bool, error)
}

// HTTPClient implements StatusClient against the GitHub REST API.
type HTTPClient struct {
	baseURL    string
	token      string
	httpClient *http.Client
}

// NewHTTPClient creates a GitHub REST client authenticated with token.
func NewHTTPClient(token string, baseURL string) *HTTPClient {
	if baseURL == "" {
		baseURL = defaultBaseURL
	}
	return &HTTPClient{
		baseURL:    strings.TrimSuffix(baseURL, "/"),
		token:      token,
		httpClient: &http.Client{},
	}
}

type createStatusRequest struct {
	State       string `json:"state"`
	Context     string `json:"context"`
	Description string `json:"description"`
}

type commitStatus struct {
	State       string `json:"state"`
	Context     string `json:"context"`
	Description string `json:"description"`
	Creator     struct {
		Login string `json:"login"`
	} `json:"creator"`
}

// PostAttestation creates a passing GitHub Commit Status on sha for suite.
func (client *HTTPClient) PostAttestation(ctx context.Context, owner string, repo string, sha string, suite string, attestation Attestation) error {
	if client.token == "" {
		return fmt.Errorf("GITHUB_TOKEN is required to post commit status")
	}
	payload := createStatusRequest{
		State:       "success",
		Context:     StatusContext(suite),
		Description: attestation.FormatDescription(),
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshaling status request: %w", err)
	}

	url := fmt.Sprintf("%s/repos/%s/%s/statuses/%s", client.baseURL, owner, repo, sha)
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("creating status request: %w", err)
	}
	client.setHeaders(httpRequest)

	httpResponse, err := client.httpClient.Do(httpRequest)
	if err != nil {
		return fmt.Errorf("posting commit status: %w", err)
	}
	defer httpResponse.Body.Close()

	if httpResponse.StatusCode < 200 || httpResponse.StatusCode >= 300 {
		responseBody, _ := io.ReadAll(io.LimitReader(httpResponse.Body, 4096))
		return fmt.Errorf("github status API returned %d: %s", httpResponse.StatusCode, strings.TrimSpace(string(responseBody)))
	}
	return nil
}

// FindAttestation checks candidateSHAs in order for a passing workspace attestation matching expected.
func (client *HTTPClient) FindAttestation(
	ctx context.Context,
	owner string,
	repo string,
	candidateSHAs []string,
	suite string,
	expected Attestation,
	baseSensitive bool,
	allowedActorSet map[string]struct{},
) (*AttestationMatch, bool, error) {
	if client.token == "" {
		return nil, false, fmt.Errorf("GITHUB_TOKEN is required to query commit statuses")
	}
	targetContext := StatusContext(suite)
	for _, sha := range candidateSHAs {
		if sha == "" {
			continue
		}
		statuses, err := client.listStatuses(ctx, owner, repo, sha)
		if err != nil {
			return nil, false, err
		}
		for _, status := range statuses {
			if status.Context != targetContext || status.State != "success" {
				continue
			}
			if status.Creator.Login == "" {
				continue
			}
			if len(allowedActorSet) > 0 {
				if _, ok := allowedActorSet[status.Creator.Login]; !ok {
					continue
				}
			}
			parsed, ok := ParseDescription(status.Description)
			if !ok {
				continue
			}
			if parsed.Matches(expected, baseSensitive) {
				return &AttestationMatch{
					SHA:         sha,
					Creator:     status.Creator.Login,
					Description: status.Description,
				}, true, nil
			}
		}
	}
	return nil, false, nil
}

func (client *HTTPClient) listStatuses(ctx context.Context, owner string, repo string, sha string) ([]commitStatus, error) {
	url := fmt.Sprintf("%s/repos/%s/%s/commits/%s/statuses?per_page=100", client.baseURL, owner, repo, sha)
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("creating list statuses request: %w", err)
	}
	client.setHeaders(httpRequest)

	httpResponse, err := client.httpClient.Do(httpRequest)
	if err != nil {
		return nil, fmt.Errorf("listing commit statuses: %w", err)
	}
	defer httpResponse.Body.Close()

	if httpResponse.StatusCode < 200 || httpResponse.StatusCode >= 300 {
		responseBody, _ := io.ReadAll(io.LimitReader(httpResponse.Body, 4096))
		return nil, fmt.Errorf("github list statuses returned %d: %s", httpResponse.StatusCode, strings.TrimSpace(string(responseBody)))
	}
	var statuses []commitStatus
	if err := json.NewDecoder(httpResponse.Body).Decode(&statuses); err != nil {
		return nil, fmt.Errorf("decoding commit statuses: %w", err)
	}
	return statuses, nil
}

func (client *HTTPClient) setHeaders(httpRequest *http.Request) {
	httpRequest.Header.Set("Authorization", "Bearer "+client.token)
	httpRequest.Header.Set("Accept", "application/vnd.github+json")
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("X-GitHub-Api-Version", "2022-11-28")
}
