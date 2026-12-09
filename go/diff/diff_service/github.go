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

	"google.golang.org/grpc/codes"

	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const defaultGitHubAPIBaseURL = "https://api.github.com"

var githubPRURLPattern = regexp.MustCompile(`/pull/([0-9]+)(?:[/?#]|$)`)

type githubLandClient struct {
	gitCache       *GitCache
	apiBaseURL     string
	requiredChecks []string
	httpClient     *http.Client
}

func newGitHubLandClient(gitCache *GitCache, apiBaseURL string, requiredChecks []string, httpClient *http.Client) *githubLandClient {
	baseURL := strings.TrimRight(apiBaseURL, "/")
	if baseURL == "" {
		baseURL = defaultGitHubAPIBaseURL
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	checks := make([]string, len(requiredChecks))
	copy(checks, requiredChecks)
	return &githubLandClient{
		gitCache:       gitCache,
		apiBaseURL:     baseURL,
		requiredChecks: checks,
		httpClient:     httpClient,
	}
}

func (c *githubLandClient) CheckStatus(ctx context.Context, repository, commitSHA string) (CheckResult, error) {
	if len(c.requiredChecks) == 0 {
		return CheckResult{Status: CheckPassed, Summary: "no required checks configured"}, nil
	}
	var response struct {
		CheckRuns []githubCheckRun `json:"check_runs"`
	}
	endpoint := fmt.Sprintf("%s/repos/%s/commits/%s/check-runs?per_page=100", c.apiBaseURL, repository, commitSHA)
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, &response); err != nil {
		return CheckResult{}, status.Errorf(codes.Unavailable, "listing github check runs for %s@%s: %v", repository, commitSHA, err).Err()
	}
	return evaluateRequiredCheckRuns(c.requiredChecks, response.CheckRuns), nil
}

func (c *githubLandClient) Start(ctx context.Context, repository, repoDir, testSHA, jobID string) (string, error) {
	ref := "refs/heads/merge-queue/" + jobID
	if err := c.gitCache.PushRef(ctx, repository, repoDir, testSHA, ref, true); err != nil {
		return "", status.Errorf(codes.Unavailable, "pushing merge-queue ref %s: %v", ref, err).Err()
	}
	return ref, nil
}

func (c *githubLandClient) Cancel(ctx context.Context, repository, repoDir, ref string) error {
	if ref == "" {
		return nil
	}
	return c.gitCache.DeleteRemoteRef(ctx, repository, repoDir, ref)
}

func (c *githubLandClient) ClosePR(ctx context.Context, diff *diffpb.Diff, mergedSHA, targetBranch string) error {
	if diff == nil || diff.GetRepository() == "" {
		return nil
	}
	repository := diff.GetRepository()
	prNumber, found, err := c.resolvePRNumber(ctx, repository, diff.GetExternalUrl(), diff.GetBranch())
	if err != nil || !found {
		return err
	}

	commentEndpoint := fmt.Sprintf("%s/repos/%s/issues/%d/comments", c.apiBaseURL, repository, prNumber)
	commentBody := map[string]string{"body": fmt.Sprintf("Landed in %s on `%s` via merge queue.", mergedSHA, targetBranch)}
	if err := c.doJSON(ctx, http.MethodPost, commentEndpoint, commentBody, nil); err != nil {
		return fmt.Errorf("commenting on PR #%d: %w", prNumber, err)
	}
	closeEndpoint := fmt.Sprintf("%s/repos/%s/pulls/%d", c.apiBaseURL, repository, prNumber)
	if err := c.doJSON(ctx, http.MethodPatch, closeEndpoint, map[string]string{"state": "closed"}, nil); err != nil {
		return fmt.Errorf("closing PR #%d: %w", prNumber, err)
	}
	return nil
}

func (c *githubLandClient) resolvePRNumber(ctx context.Context, repository, externalURL, branch string) (int, bool, error) {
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
	var prs []struct {
		Number int `json:"number"`
	}
	endpoint := fmt.Sprintf("%s/repos/%s/pulls?state=open&head=%s&per_page=1", c.apiBaseURL, repository, url.QueryEscape(owner+":"+branch))
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, &prs); err != nil {
		return 0, false, fmt.Errorf("looking up open PR for %s:%s: %w", repository, branch, err)
	}
	if len(prs) == 0 || prs[0].Number <= 0 {
		return 0, false, nil
	}
	return prs[0].Number, true, nil
}

func (c *githubLandClient) doJSON(ctx context.Context, method, endpoint string, body any, out any) error {
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("marshaling request: %w", err)
		}
		reader = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
	if err != nil {
		return fmt.Errorf("building request: %w", err)
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	req.Header.Set("User-Agent", "malonaz-diff-service")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if provider := c.gitCache.TokenProvider(); provider != nil {
		token, err := provider(ctx)
		if err != nil {
			return fmt.Errorf("resolving github token: %w", err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return fmt.Errorf("reading response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("github %s %s returned %d: %s", method, endpoint, resp.StatusCode, strings.TrimSpace(string(respBytes)))
	}
	if out != nil && len(respBytes) > 0 {
		if err := json.Unmarshal(respBytes, out); err != nil {
			return fmt.Errorf("decoding response: %w", err)
		}
	}
	return nil
}

type githubCheckRun struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url"`
}

func evaluateRequiredCheckRuns(required []string, runs []githubCheckRun) CheckResult {
	latestByName := make(map[string]githubCheckRun, len(runs))
	for _, run := range runs {
		if existing, ok := latestByName[run.Name]; !ok || run.ID > existing.ID {
			latestByName[run.Name] = run
		}
	}

	var passed, pending, failed, failedDetails []string
	for _, name := range required {
		run, ok := latestByName[name]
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

	summary := fmt.Sprintf("%d/%d checks passed", len(passed), len(required))
	if len(failed) > 0 {
		return CheckResult{
			Status:  CheckFailed,
			Summary: fmt.Sprintf("%s; failed: %s", summary, strings.Join(failed, ", ")),
			Detail:  strings.Join(failedDetails, "; "),
		}
	}
	if len(pending) > 0 {
		return CheckResult{
			Status:  CheckPending,
			Summary: fmt.Sprintf("%s; pending: %s", summary, strings.Join(pending, ", ")),
		}
	}
	return CheckResult{Status: CheckPassed, Summary: summary}
}
