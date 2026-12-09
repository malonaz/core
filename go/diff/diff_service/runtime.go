package diff_service

import (
	"context"
	"fmt"
	"time"
)

const defaultLandPollInterval = 15 * time.Second

// Opts configures DiffService's optional stateless bare git cache and merge queue.
type Opts struct {
	GitCacheDir          string        `long:"git-cache-dir" env:"GIT_CACHE_DIR" description:"Directory holding stateless bare git repository caches"`
	GitUpstreamBaseURL   string        `long:"git-upstream-base-url" env:"GIT_UPSTREAM_BASE_URL" description:"Base URL of the authoritative upstream git host (e.g. https://github.com)"`
	GitUpstreamToken     string        `long:"git-upstream-token" env:"GIT_UPSTREAM_TOKEN" description:"Static access token for upstream git fetches"`
	LandPollInterval     time.Duration `long:"land-poll-interval" env:"LAND_POLL_INTERVAL" default:"15s" description:"Interval between CI check status polls while landing a diff"`
	LandRequiredChecks   []string      `long:"land-required-checks" env:"LAND_REQUIRED_CHECKS" env-delim:"," description:"GitHub check-run names required before landing a diff"`
	LandGitHubAPIBaseURL string        `long:"land-github-api-base-url" env:"LAND_GITHUB_API_BASE_URL" default:"https://api.github.com" description:"GitHub REST API base URL for merge queue checks and PR closing"`
	LandCloseGitHubPR    bool          `long:"land-close-github-pr" env:"LAND_CLOSE_GITHUB_PR" description:"Comment with merged SHA and close the associated GitHub PR after landing"`
}

type runtime struct {
	gitCache         *GitCache
	landPollInterval time.Duration
	tester           Tester
	postMergeHook    PostMergeHook
}

func newRuntime(opts *Opts) (*runtime, error) {
	pollInterval := defaultLandPollInterval
	if opts != nil && opts.LandPollInterval > 0 {
		pollInterval = opts.LandPollInterval
	}
	rt := &runtime{landPollInterval: pollInterval}
	if opts == nil || opts.GitCacheDir == "" {
		return rt, nil
	}
	var tokenProvider TokenProvider
	if opts.GitUpstreamToken != "" {
		token := opts.GitUpstreamToken
		tokenProvider = func(context.Context) (string, error) { return token, nil }
	}
	cache, err := NewGitCache(opts.GitCacheDir, opts.GitUpstreamBaseURL, tokenProvider)
	if err != nil {
		return nil, fmt.Errorf("initializing git cache: %w", err)
	}
	rt.gitCache = cache

	ghClient := newGitHubLandClient(cache, opts.LandGitHubAPIBaseURL, opts.LandRequiredChecks, nil)
	rt.tester = ghClient
	if opts.LandCloseGitHubPR {
		rt.postMergeHook = ghClient.ClosePR
	}
	return rt, nil
}

func (s *Service) start(context.Context) (func(), error) { return func() {}, nil }

// GitCache returns the service's bare git repository cache, or nil if disabled.
func (s *Service) GitCache() *GitCache { return s.gitCache }

// SetTester replaces the CI tester used by DiffService.LandDiff.
func (s *Service) SetTester(tester Tester) { s.tester = tester }

// SetPostMergeHook replaces the hook invoked after DiffService.LandDiff lands a diff.
func (s *Service) SetPostMergeHook(hook PostMergeHook) { s.postMergeHook = hook }
