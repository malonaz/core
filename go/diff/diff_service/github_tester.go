package diff_service

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/go/grpc/status"
)

const defaultGitHubAPIBaseURL = "https://api.github.com"

// GitHubCITesterOpts configures a GitHubCITester.
type GitHubCITesterOpts struct {
	GitCache       *GitCache
	TokenProvider  TokenProvider
	APIBaseURL     string
	RequiredChecks []string
	HTTPClient     *http.Client
}

// GitHubCITester verifies candidate commits by pushing `refs/heads/merge-queue/<job-id>`
// and polling GitHub's commit check-runs API for RequiredChecks.
type GitHubCITester struct {
	gitCache       *GitCache
	tokenProvider  TokenProvider
	apiBaseURL     string
	requiredChecks []string
	httpClient     *http.Client
}

// NewGitHubCITester constructs a GitHubCITester.
func NewGitHubCITester(opts *GitHubCITesterOpts) (*GitHubCITester, error) {
	if opts == nil || opts.GitCache == nil {
		return nil, fmt.Errorf("git cache is required for GitHubCITester")
	}
	apiBaseURL := strings.TrimRight(opts.APIBaseURL, "/")
	if apiBaseURL == "" {
		apiBaseURL = defaultGitHubAPIBaseURL
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	requiredChecks := make([]string, len(opts.RequiredChecks))
	copy(requiredChecks, opts.RequiredChecks)
	return &GitHubCITester{
		gitCache:       opts.GitCache,
		tokenProvider:  opts.TokenProvider,
		apiBaseURL:     apiBaseURL,
		requiredChecks: requiredChecks,
		httpClient:     httpClient,
	}, nil
}

type githubCheckRunsResponse struct {
	TotalCount int              `json:"total_count"`
	CheckRuns  []githubCheckRun `json:"check_runs"`
}

type githubCheckRun struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url"`
}

func (t *GitHubCITester) resolveToken(ctx context.Context) (string, error) {
	provider := t.tokenProvider
	if provider == nil {
		provider = t.gitCache.TokenProvider()
	}
	if provider == nil {
		return "", nil
	}
	return provider(ctx)
}

// HasPassed queries GitHub check-runs for commitSHA and evaluates RequiredChecks.
func (t *GitHubCITester) HasPassed(ctx context.Context, repository, commitSHA string) (TestResult, error) {
	if len(t.requiredChecks) == 0 {
		return TestResult{
			Status:  TestStatusPassed,
			Summary: "no required checks configured",
		}, nil
	}

	checkRuns, err := t.listCheckRuns(ctx, repository, commitSHA)
	if err != nil {
		return TestResult{}, err
	}
	return evaluateRequiredCheckRuns(t.requiredChecks, checkRuns), nil
}

// Start pushes request.TestSHA to `refs/heads/merge-queue/<job-id>` on upstream.
func (t *GitHubCITester) Start(ctx context.Context, request *TestRequest) (*TestRun, error) {
	ref := "refs/heads/merge-queue/" + request.JobID
	if err := t.gitCache.PushRef(ctx, request.Repository, request.RepoDir, request.TestSHA, ref, true); err != nil {
		return nil, status.Errorf(codes.Unavailable, "pushing merge-queue ref %s: %v", ref, err).Err()
	}
	return &TestRun{Ref: ref}, nil
}

// Poll evaluates GitHub check-runs on request.TestSHA.
func (t *GitHubCITester) Poll(ctx context.Context, _ *TestRun, request *TestRequest) (TestResult, error) {
	return t.HasPassed(ctx, request.Repository, request.TestSHA)
}

// Cancel deletes the temporary `refs/heads/merge-queue/<job-id>` ref from upstream.
func (t *GitHubCITester) Cancel(ctx context.Context, run *TestRun, request *TestRequest) error {
	if run == nil || run.Ref == "" {
		return nil
	}
	return t.gitCache.DeleteRemoteRef(ctx, request.Repository, request.RepoDir, run.Ref)
}

func (t *GitHubCITester) listCheckRuns(ctx context.Context, repository, commitSHA string) ([]githubCheckRun, error) {
	endpoint := fmt.Sprintf("%s/repos/%s/commits/%s/check-runs?per_page=100", t.apiBaseURL, repository, commitSHA)
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "building github check-runs request: %v", err).Err()
	}
	httpRequest.Header.Set("Accept", "application/vnd.github+json")
	token, err := t.resolveToken(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "resolving github token: %v", err).Err()
	}
	if token != "" {
		httpRequest.Header.Set("Authorization", "Bearer "+token)
	}

	httpResponse, err := t.httpClient.Do(httpRequest)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "calling github check-runs API: %v", err).Err()
	}
	defer httpResponse.Body.Close()

	body, err := io.ReadAll(io.LimitReader(httpResponse.Body, 4<<20))
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "reading github check-runs response: %v", err).Err()
	}
	if httpResponse.StatusCode >= 500 || httpResponse.StatusCode == http.StatusTooManyRequests {
		return nil, status.Errorf(codes.Unavailable, "github check-runs API returned %d: %s", httpResponse.StatusCode, strings.TrimSpace(string(body))).Err()
	}
	if httpResponse.StatusCode < 200 || httpResponse.StatusCode >= 300 {
		return nil, status.Errorf(codes.Internal, "github check-runs API returned %d: %s", httpResponse.StatusCode, strings.TrimSpace(string(body))).Err()
	}

	var parsed githubCheckRunsResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, status.Errorf(codes.Internal, "decoding github check-runs response: %v", err).Err()
	}
	return parsed.CheckRuns, nil
}

func evaluateRequiredCheckRuns(requiredChecks []string, checkRuns []githubCheckRun) TestResult {
	nameToLatestRun := make(map[string]githubCheckRun, len(checkRuns))
	for _, run := range checkRuns {
		existing, ok := nameToLatestRun[run.Name]
		if !ok || run.ID > existing.ID {
			nameToLatestRun[run.Name] = run
		}
	}

	var passed []string
	var pending []string
	var failed []string
	var failedDetails []string

	for _, name := range requiredChecks {
		run, ok := nameToLatestRun[name]
		if !ok || run.Status != "completed" {
			pending = append(pending, name)
			continue
		}
		switch run.Conclusion {
		case "success", "skipped", "neutral":
			passed = append(passed, name)
		default:
			failed = append(failed, name)
			detail := fmt.Sprintf("%s (%s)", name, run.Conclusion)
			if run.HTMLURL != "" {
				detail += " " + run.HTMLURL
			}
			failedDetails = append(failedDetails, detail)
		}
	}

	total := len(requiredChecks)
	if len(failed) > 0 {
		return TestResult{
			Status:  TestStatusFailed,
			Summary: fmt.Sprintf("%d/%d passed; failed: %s", len(passed), total, strings.Join(failed, ", ")),
			Detail:  strings.Join(failedDetails, "; "),
		}
	}
	if len(pending) > 0 {
		return TestResult{
			Status:  TestStatusPending,
			Summary: fmt.Sprintf("%d/%d passed; pending: %s", len(passed), total, strings.Join(pending, ", ")),
		}
	}
	return TestResult{
		Status:  TestStatusPassed,
		Summary: fmt.Sprintf("%d/%d passed (%s)", len(passed), total, strings.Join(passed, ", ")),
	}
}
