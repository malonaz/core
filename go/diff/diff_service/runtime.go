package diff_service

import (
	"context"
	"fmt"
)

// Opts configures DiffService's optional stateless bare git cache.
type Opts struct {
	GitCacheDir        string `long:"git-cache-dir" env:"GIT_CACHE_DIR" description:"Directory holding stateless bare git repository caches"`
	GitUpstreamBaseURL string `long:"git-upstream-base-url" env:"GIT_UPSTREAM_BASE_URL" description:"Base URL of the authoritative upstream git host (e.g. https://github.com)"`
	GitUpstreamToken   string `long:"git-upstream-token" env:"GIT_UPSTREAM_TOKEN" description:"Static access token for upstream git fetches"`
}

type runtime struct {
	gitCache *GitCache
}

func newRuntime(opts *Opts) (*runtime, error) {
	if opts == nil || opts.GitCacheDir == "" {
		return &runtime{}, nil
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
	return &runtime{gitCache: cache}, nil
}

func (s *Service) start(context.Context) (func(), error) { return func() {}, nil }

// GitCache returns the service's bare git repository cache, or nil if disabled.
func (s *Service) GitCache() *GitCache {
	return s.gitCache
}
