package diff_service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
)

var githubPRURLPattern = regexp.MustCompile(`/pull/([0-9]+)(?:[/?#]|$)`)

// PostMergeEvent describes a diff that was successfully landed onto its target branch.
type PostMergeEvent struct {
	Diff         *diffpb.Diff
	MergedSHA    string
	TargetBranch string
	MergeMethod  pb.MergeMethod
}

// PostMergeHook is invoked after the target branch has been fast-forwarded and the diff closed.
// Errors returned by a hook are logged and never fail LandDiff.
type PostMergeHook func(ctx context.Context, event *PostMergeEvent) error

// GitHubPostMergeHookOpts configures NewGitHubPostMergeHook.
type GitHubPostMergeHookOpts struct {
	TokenProvider TokenProvider
	APIBaseURL    string
	HTTPClient    *http.Client
}

type githubPullRequest struct {
	Number int    `json:"number"`
	State  string `json:"state"`
}

type githubIssueCommentRequest struct {
	Body string `json:"body"`
}

type githubUpdatePullRequest struct {
	State string `json:"state"`
}

// NewGitHubPostMergeHook returns a PostMergeHook that resolves the open GitHub pull request
// from the diff's external_url or (repository, branch), posts a comment with merged_sha,
// and closes the pull request while keeping the source branch intact.
func NewGitHubPostMergeHook(opts *GitHubPostMergeHookOpts) PostMergeHook {
	apiBaseURL := defaultGitHubAPIBaseURL
	var tokenProvider TokenProvider
	var httpClient *http.Client
	if opts != nil {
		if trimmed := strings.TrimRight(opts.APIBaseURL, "/"); trimmed != "" {
			apiBaseURL = trimmed
		}
		tokenProvider = opts.TokenProvider
		httpClient = opts.HTTPClient
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}

	return func(ctx context.Context, event *PostMergeEvent) error {
		if event == nil || event.Diff == nil || event.Diff.GetRepository() == "" {
			return nil
		}
		repository := event.Diff.GetRepository()
		var token string
		if tokenProvider != nil {
			resolved, err := tokenProvider(ctx)
			if err != nil {
				return fmt.Errorf("resolving github token: %w", err)
			}
			token = resolved
		}

		prNumber, found, err := resolveGitHubPRNumber(ctx, httpClient, apiBaseURL, token, repository, event.Diff.GetExternalUrl(), event.Diff.GetBranch())
		if err != nil {
			return err
		}
		if !found {
			return nil
		}

		commentBody := fmt.Sprintf("Landed in %s on `%s` via merge queue.", event.MergedSHA, event.TargetBranch)
		commentEndpoint := fmt.Sprintf("%s/repos/%s/issues/%d/comments", apiBaseURL, repository, prNumber)
		if err := doGitHubJSON(ctx, httpClient, http.MethodPost, commentEndpoint, token, &githubIssueCommentRequest{Body: commentBody}, nil); err != nil {
			return fmt.Errorf("commenting on PR #%d: %w", prNumber, err)
		}

		closeEndpoint := fmt.Sprintf("%s/repos/%s/pulls/%d", apiBaseURL, repository, prNumber)
		if err := doGitHubJSON(ctx, httpClient, http.MethodPatch, closeEndpoint, token, &githubUpdatePullRequest{State: "closed"}, nil); err != nil {
			return fmt.Errorf("closing PR #%d: %w", prNumber, err)
		}
		return nil
	}
}

func resolveGitHubPRNumber(
	ctx context.Context,
	httpClient *http.Client,
	apiBaseURL, token, repository, externalURL, branch string,
) (int, bool, error) {
	if matches := githubPRURLPattern.FindStringSubmatch(externalURL); len(matches) == 2 {
		if number, err := strconv.Atoi(matches[1]); err == nil && number > 0 {
			return number, true, nil
		}
	}
	if branch == "" {
		return 0, false, nil
	}
	owner, _, ok := strings.Cut(repository, "/")
	if !ok || owner == "" {
		return 0, false, nil
	}
	endpoint := fmt.Sprintf(
		"%s/repos/%s/pulls?state=open&head=%s",
		apiBaseURL,
		repository,
		url.QueryEscape(owner+":"+branch),
	)
	var pulls []githubPullRequest
	if err := doGitHubJSON(ctx, httpClient, http.MethodGet, endpoint, token, nil, &pulls); err != nil {
		return 0, false, fmt.Errorf("looking up open PR for %s:%s: %w", repository, branch, err)
	}
	if len(pulls) == 0 {
		return 0, false, nil
	}
	return pulls[0].Number, true, nil
}

func doGitHubJSON(
	ctx context.Context,
	httpClient *http.Client,
	method, endpoint, token string,
	requestBody any,
	responseBody any,
) error {
	var bodyReader io.Reader
	if requestBody != nil {
		encoded, err := json.Marshal(requestBody)
		if err != nil {
			return fmt.Errorf("encoding request body: %w", err)
		}
		bodyReader = bytes.NewReader(encoded)
	}
	httpRequest, err := http.NewRequestWithContext(ctx, method, endpoint, bodyReader)
	if err != nil {
		return fmt.Errorf("creating request: %w", err)
	}
	httpRequest.Header.Set("Accept", "application/vnd.github+json")
	if requestBody != nil {
		httpRequest.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		httpRequest.Header.Set("Authorization", "Bearer "+token)
	}
	httpResponse, err := httpClient.Do(httpRequest)
	if err != nil {
		return err
	}
	defer httpResponse.Body.Close()

	rawBody, err := io.ReadAll(io.LimitReader(httpResponse.Body, 4<<20))
	if err != nil {
		return err
	}
	if httpResponse.StatusCode < 200 || httpResponse.StatusCode >= 300 {
		return fmt.Errorf("github API %s %s returned %d: %s", method, endpoint, httpResponse.StatusCode, strings.TrimSpace(string(rawBody)))
	}
	if responseBody != nil && len(rawBody) > 0 {
		if err := json.Unmarshal(rawBody, responseBody); err != nil {
			return fmt.Errorf("decoding response: %w", err)
		}
	}
	return nil
}
