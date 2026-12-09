package diff_service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	"github.com/malonaz/core/gengo/diff/diff_service/rpc"
	"github.com/malonaz/core/gengo/diff/model"
	"github.com/malonaz/core/gengo/diff/store"
	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	"github.com/malonaz/core/go/grpc/status"
)

type fakeDiffStore struct {
	store.Store
	mu        sync.Mutex
	diffs     map[string]*model.Diff
	revisions map[string]*model.Revision
}

func newFakeDiffStore() *fakeDiffStore {
	return &fakeDiffStore{
		diffs:     make(map[string]*model.Diff),
		revisions: make(map[string]*model.Revision),
	}
}

func (f *fakeDiffStore) GetDiff(_ context.Context, organizationID, diffID string) (*model.Diff, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.diffs[organizationID+"/"+diffID]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "diff not found").Err()
	}
	cp := *d
	return &cp, nil
}

func (f *fakeDiffStore) UpdateDiff(_ context.Context, diff *model.Diff, _ string, _ []string, _ string) (*model.Diff, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := diff.OrganizationID + "/" + diff.DiffID
	existing, ok := f.diffs[key]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "diff not found").Err()
	}
	updated := *existing
	updated.State = diff.State
	f.diffs[key] = &updated
	cp := updated
	return &cp, nil
}

func (f *fakeDiffStore) GetRevision(_ context.Context, organizationID, diffID, revisionID string) (*model.Revision, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.revisions[organizationID+"/"+diffID+"/"+revisionID]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "revision not found").Err()
	}
	cp := *r
	return &cp, nil
}

type fakeSchedulerClient struct {
	schedulerservicepb.SchedulerServiceClient
	mu             sync.Mutex
	cancelOnReport int
	reportCount    int
	progressPhases []pb.LandPhase
}

func (f *fakeSchedulerClient) ReportJobProgress(_ context.Context, _ *schedulerservicepb.ReportJobProgressRequest, _ ...grpc.CallOption) (*schedulerpb.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reportCount++
	if f.cancelOnReport > 0 && f.reportCount >= f.cancelOnReport {
		return nil, status.Errorf(codes.FailedPrecondition, "job cancelled").Err()
	}
	return &schedulerpb.Job{}, nil
}

type fakeTester struct {
	mu          sync.Mutex
	fastPathRes CheckResult
	pollResults []CheckResult
	startErr    error
	startCalls  int
	pollCalls   int
	cancelCalls int
	onPoll      func(callIndex int, sha string)
}

func (f *fakeTester) CheckStatus(_ context.Context, _, sha string) (CheckResult, error) {
	f.mu.Lock()
	if f.startCalls == 0 {
		res := f.fastPathRes
		f.mu.Unlock()
		return res, nil
	}
	idx := f.pollCalls
	f.pollCalls++
	onPoll := f.onPoll
	var res CheckResult
	switch {
	case len(f.pollResults) == 0:
		res = CheckResult{Status: CheckPassed, Summary: "2/2 checks passed"}
	case idx < len(f.pollResults):
		res = f.pollResults[idx]
	default:
		res = f.pollResults[len(f.pollResults)-1]
	}
	f.mu.Unlock()
	if onPoll != nil {
		onPoll(idx, sha)
	}
	return res, nil
}

func (f *fakeTester) Start(_ context.Context, _, _, _, jobID string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.startCalls++
	if f.startErr != nil {
		return "", f.startErr
	}
	return "refs/heads/merge-queue/" + jobID, nil
}

func (f *fakeTester) Cancel(_ context.Context, _, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelCalls++
	return nil
}

type landTestEnv struct {
	t            *testing.T
	repository   string
	upstreamRepo string
	workDir      string
	gitCache     *GitCache
	store        *fakeDiffStore
	scheduler    *fakeSchedulerClient
	tester       *fakeTester
	service      *Service
}

func newLandTestEnv(t *testing.T) *landTestEnv {
	t.Helper()
	root := t.TempDir()
	repository := "acme/repo"
	upstreamRoot := filepath.Join(root, "upstream")
	upstreamRepo := filepath.Join(upstreamRoot, "acme", "repo.git")
	require.NoError(t, os.MkdirAll(filepath.Dir(upstreamRepo), 0o755))
	mustGit(t, "", "init", "--bare", "--initial-branch=master", upstreamRepo)

	workDir := filepath.Join(root, "work")
	mustGit(t, "", "clone", upstreamRepo, workDir)
	mustGit(t, workDir, "config", "user.name", "Test User")
	mustGit(t, workDir, "config", "user.email", "test@example.com")
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "README.md"), []byte("initial\n"), 0o644))
	mustGit(t, workDir, "add", ".")
	mustGit(t, workDir, "commit", "-m", "initial commit")
	mustGit(t, workDir, "push", "-u", "origin", "master")

	cache, err := NewGitCache(filepath.Join(root, "cache"), "file://"+upstreamRoot, nil)
	require.NoError(t, err)

	fakeStore := newFakeDiffStore()
	fakeSched := &fakeSchedulerClient{}
	tester := &fakeTester{}

	svc := &Service{
		log:                    slog.New(slog.NewTextHandler(io.Discard, nil)),
		schedulerServiceClient: fakeSched,
		runtime: &runtime{
			gitCache:         cache,
			landPollInterval: 5 * time.Millisecond,
			tester:           tester,
		},
	}
	svc.DiffServiceServer = rpc.NewDiffServiceServer(fakeStore, fakeSched, svc)

	return &landTestEnv{
		t:            t,
		repository:   repository,
		upstreamRepo: upstreamRepo,
		workDir:      workDir,
		gitCache:     cache,
		store:        fakeStore,
		scheduler:    fakeSched,
		tester:       tester,
		service:      svc,
	}
}

func (e *landTestEnv) upstreamTip(branch string) string {
	return mustGit(e.t, e.upstreamRepo, "rev-parse", "refs/heads/"+branch)
}

func (e *landTestEnv) commitAndPush(branch, file, content, msg string, author ...string) string {
	e.t.Helper()
	if branch != "" {
		mustGit(e.t, e.workDir, "checkout", "-B", branch)
	}
	require.NoError(e.t, os.WriteFile(filepath.Join(e.workDir, file), []byte(content), 0o644))
	mustGit(e.t, e.workDir, "add", ".")
	args := []string{}
	if len(author) == 2 {
		args = append(args, "-c", "user.name="+author[0], "-c", "user.email="+author[1])
	}
	args = append(args, "commit", "-m", msg)
	mustGit(e.t, e.workDir, args...)
	sha := mustGit(e.t, e.workDir, "rev-parse", "HEAD")
	if branch != "" {
		mustGit(e.t, e.workDir, "push", "-f", "origin", branch)
	}
	return sha
}

func (e *landTestEnv) seedDiff(diffID, branch, baseSHA, headSHA string) string {
	diffName := "organizations/hearth/diffs/" + diffID
	revName := diffName + "/revisions/1"
	e.store.diffs["hearth/"+diffID] = &model.Diff{
		OrganizationID: "hearth",
		DiffID:         diffID,
		Title:          "Diff " + diffID,
		Repository:     e.repository,
		Branch:         branch,
		BaseRef:        "origin/master",
		State:          int16(diffpb.DiffState_DIFF_STATE_OPEN),
		LatestRevision: &revName,
	}
	e.store.revisions["hearth/"+diffID+"/1"] = &model.Revision{
		OrganizationID:   "hearth",
		DiffID:           diffID,
		RevisionID:       "1",
		Number:           1,
		BaseRef:          "origin/master",
		BaseSha:          baseSHA,
		HeadRef:          branch,
		HeadSha:          headSHA,
		Files:            []byte("[]"),
		IncrementalFiles: []byte("[]"),
	}
	return diffName
}

func (e *landTestEnv) runCtx(jobID string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-scheduler-job", "organizations/hearth/jobs/"+jobID))
}

func mustGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	fullArgs := args
	if dir != "" {
		fullArgs = append([]string{"-C", dir}, args...)
	}
	cmd := exec.Command("git", fullArgs...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %v failed: %s", args, string(out))
	return strings.TrimSpace(string(out))
}

func TestRunLandDiff_FastPath(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")
	headSHA := env.commitAndPush("feat-fast", "feature.txt", "hello\n", "add feature")
	diffName := env.seedDiff("d-fast", "feat-fast", baseSHA, headSHA)
	env.tester.fastPathRes = CheckResult{Status: CheckPassed, Summary: "2/2 checks passed"}

	resp, err := env.service.RunLandDiff(env.runCtx("job-fast"), &pb.LandDiffRequest{
		Name:        diffName,
		MergeMethod: pb.MergeMethod_MERGE_METHOD_SQUASH,
	})
	require.NoError(t, err)
	require.Equal(t, headSHA, resp.GetMergedSha())
	require.Equal(t, headSHA, env.upstreamTip("master"))
	require.Equal(t, diffpb.DiffState_DIFF_STATE_CLOSED, resp.GetDiff().GetState())
	require.Equal(t, 0, env.tester.startCalls)
}

func TestRunLandDiff_SquashRebaseAndCI(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")
	headSHA := env.commitAndPush("feat-sq", "a.txt", "a\n", "add a")
	mustGit(t, env.workDir, "checkout", "master")
	masterTip := env.commitAndPush("master", "b.txt", "b\n", "advance master")

	diffName := env.seedDiff("d-sq", "feat-sq", baseSHA, headSHA)
	env.tester.pollResults = []CheckResult{
		{Status: CheckPending, Summary: "1/2 checks passed; pending: lint"},
		{Status: CheckPassed, Summary: "2/2 checks passed"},
	}

	resp, err := env.service.RunLandDiff(env.runCtx("job-sq"), &pb.LandDiffRequest{
		Name:          diffName,
		MergeMethod:   pb.MergeMethod_MERGE_METHOD_SQUASH,
		CommitMessage: "land feature a",
	})
	require.NoError(t, err)
	require.Equal(t, env.upstreamTip("master"), resp.GetMergedSha())
	require.Equal(t, masterTip, mustGit(t, env.upstreamRepo, "rev-parse", resp.GetMergedSha()+"^"))
	require.Equal(t, "land feature a", mustGit(t, env.upstreamRepo, "log", "-1", "--format=%s", resp.GetMergedSha()))
	require.Equal(t, 1, env.tester.startCalls)
	require.Equal(t, 1, env.tester.cancelCalls)
}

func TestRunLandDiff_ConflictAndCheckFailureEjection(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")
	headSHA := env.commitAndPush("feat-conflict", "README.md", "branch\n", "branch edit")
	mustGit(t, env.workDir, "checkout", "master")
	masterTip := env.commitAndPush("master", "README.md", "master\n", "master edit")

	diffName := env.seedDiff("d-conflict", "feat-conflict", baseSHA, headSHA)
	_, err := env.service.RunLandDiff(env.runCtx("job-conflict"), &pb.LandDiffRequest{Name: diffName})
	require.True(t, status.HasCode(err, codes.FailedPrecondition))
	require.Contains(t, err.Error(), "README.md")
	require.Equal(t, masterTip, env.upstreamTip("master"))

	// Check failure ejection cleans up temp ref and leaves master untouched.
	cleanHead := env.commitAndPush("feat-fail", "clean.txt", "clean\n", "clean edit")
	failDiff := env.seedDiff("d-fail", "feat-fail", masterTip, cleanHead)
	env.tester.fastPathRes = CheckResult{Status: CheckPending}
	env.tester.pollResults = []CheckResult{{Status: CheckFailed, Detail: "ci (failure)"}}

	_, err = env.service.RunLandDiff(env.runCtx("job-fail"), &pb.LandDiffRequest{Name: failDiff})
	require.True(t, status.HasCode(err, codes.FailedPrecondition))
	require.Contains(t, err.Error(), "ci (failure)")
	require.Equal(t, masterTip, env.upstreamTip("master"))
	require.Equal(t, 1, env.tester.cancelCalls)
}

func TestRunLandDiff_CancellationCleansUpRef(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")
	headSHA := env.commitAndPush("feat-cancel", "c.txt", "c\n", "c")
	diffName := env.seedDiff("d-cancel", "feat-cancel", baseSHA, headSHA)
	env.tester.fastPathRes = CheckResult{Status: CheckPending}
	env.tester.pollResults = []CheckResult{{Status: CheckPending, Summary: "pending"}}
	env.scheduler.cancelOnReport = 2

	_, err := env.service.RunLandDiff(env.runCtx("job-cancel"), &pb.LandDiffRequest{
		Name:        diffName,
		MergeMethod: pb.MergeMethod_MERGE_METHOD_REBASE,
	})
	require.True(t, status.HasCode(err, codes.FailedPrecondition))
	require.Equal(t, baseSHA, env.upstreamTip("master"))
	require.Equal(t, 1, env.tester.cancelCalls)
}

func TestRunLandDiff_OutOfBandMasterMoveReRebases(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")
	headSHA := env.commitAndPush("feat-oob", "feat.txt", "feat\n", "feat")
	diffName := env.seedDiff("d-oob", "feat-oob", baseSHA, headSHA)
	env.tester.fastPathRes = CheckResult{Status: CheckPending}

	var oobMasterSHA string
	env.tester.onPoll = func(callIndex int, _ string) {
		if callIndex != 0 {
			return
		}
		mustGit(t, env.workDir, "checkout", "master")
		oobMasterSHA = env.commitAndPush("master", "oob.txt", "oob\n", "oob")
	}

	resp, err := env.service.RunLandDiff(env.runCtx("job-oob"), &pb.LandDiffRequest{
		Name:        diffName,
		MergeMethod: pb.MergeMethod_MERGE_METHOD_REBASE,
	})
	require.NoError(t, err)
	isAnc, err := env.gitCache.IsAncestor(context.Background(), env.upstreamRepo, oobMasterSHA, resp.GetMergedSha())
	require.NoError(t, err)
	require.True(t, isAnc)
	require.Equal(t, 2, env.tester.startCalls)
	require.Equal(t, 2, env.tester.cancelCalls)
}

func TestRunLandDiff_PostMergeHookFailureResilience(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")
	headSHA := env.commitAndPush("feat-hook", "hook.txt", "hook\n", "hook")
	diffName := env.seedDiff("d-hook", "feat-hook", baseSHA, headSHA)
	env.tester.fastPathRes = CheckResult{Status: CheckPassed}

	hookCalled := false
	env.service.SetPostMergeHook(func(_ context.Context, _ *diffpb.Diff, _, _ string) error {
		hookCalled = true
		return errors.New("github 502")
	})

	resp, err := env.service.RunLandDiff(env.runCtx("job-hook"), &pb.LandDiffRequest{Name: diffName})
	require.NoError(t, err)
	require.True(t, hookCalled)
	require.Equal(t, headSHA, resp.GetMergedSha())
	require.Equal(t, diffpb.DiffState_DIFF_STATE_CLOSED, resp.GetDiff().GetState())
}

func TestRebaseOrSquash_PreservesCommitAuthors(t *testing.T) {
	env := newLandTestEnv(t)
	mustGit(t, env.workDir, "checkout", "-b", "feat-authors")
	env.commitAndPush("", "alice.txt", "alice\n", "alice commit", "Alice", "alice@example.com")
	headSHA := env.commitAndPush("feat-authors", "bob.txt", "bob\n", "bob commit", "Bob", "bob@example.com")

	mustGit(t, env.workDir, "checkout", "master")
	env.commitAndPush("master", "other.txt", "other\n", "advance master")

	repoDir, targetTipSHA, err := env.gitCache.FetchForLand(context.Background(), env.repository, "master", headSHA)
	require.NoError(t, err)

	rebasedSHA, conflicts, err := env.gitCache.RebaseOrSquash(context.Background(), env.repository, repoDir, targetTipSHA, headSHA, pb.MergeMethod_MERGE_METHOD_REBASE, "")
	require.NoError(t, err)
	require.Empty(t, conflicts)
	require.Equal(t, []string{
		"Bob <bob@example.com> | Merge Queue <merge-queue@malonaz.com>",
		"Alice <alice@example.com> | Merge Queue <merge-queue@malonaz.com>",
	}, strings.Split(mustGit(t, repoDir, "log", "--format=%an <%ae> | %cn <%ce>", targetTipSHA+".."+rebasedSHA), "\n"))

	squashedSHA, conflicts, err := env.gitCache.RebaseOrSquash(context.Background(), env.repository, repoDir, targetTipSHA, headSHA, pb.MergeMethod_MERGE_METHOD_SQUASH, "squash both")
	require.NoError(t, err)
	require.Empty(t, conflicts)
	require.Equal(t, "Bob <bob@example.com> | Merge Queue <merge-queue@malonaz.com>", mustGit(t, repoDir, "log", "-1", "--format=%an <%ae> | %cn <%ce>", squashedSHA))
}

func TestGitHubLandClient_ChecksAndClosePR(t *testing.T) {
	env := newLandTestEnv(t)
	env.gitCache.SetTokenProvider(func(context.Context) (string, error) { return "test-token", nil })
	headSHA := env.upstreamTip("master")

	var mu sync.Mutex
	var runs []githubCheckRun
	var commentedBody, closedState string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "Bearer test-token", r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/check-runs"):
			mu.Lock()
			current := runs
			mu.Unlock()
			require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"check_runs": current}))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/pulls"):
			require.NoError(t, json.NewEncoder(w).Encode([]map[string]any{{"number": 42}}))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/issues/42/comments"):
			var body map[string]string
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			commentedBody = body["body"]
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/pulls/42"):
			var body map[string]string
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			closedState = body["state"]
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client := newGitHubLandClient(env.gitCache, server.URL, []string{"ci", "lint"}, nil)

	// Start pushes merge-queue/<job-id> and Cancel deletes it.
	repoDir, _, err := env.gitCache.FetchForLand(context.Background(), env.repository, "master", headSHA)
	require.NoError(t, err)
	ref, err := client.Start(context.Background(), env.repository, repoDir, headSHA, "job-gh")
	require.NoError(t, err)
	require.Equal(t, "refs/heads/merge-queue/job-gh", ref)
	require.Equal(t, headSHA, mustGit(t, env.upstreamRepo, "rev-parse", ref))
	require.NoError(t, client.Cancel(context.Background(), env.repository, repoDir, ref))

	// Pending -> Passed -> Failed evaluation.
	res, err := client.CheckStatus(context.Background(), env.repository, headSHA)
	require.NoError(t, err)
	require.Equal(t, CheckPending, res.Status)

	mu.Lock()
	runs = []githubCheckRun{
		{ID: 1, Name: "ci", Status: "completed", Conclusion: "success"},
		{ID: 2, Name: "lint", Status: "completed", Conclusion: "success"},
	}
	mu.Unlock()
	res, err = client.CheckStatus(context.Background(), env.repository, headSHA)
	require.NoError(t, err)
	require.Equal(t, CheckPassed, res.Status)

	mu.Lock()
	runs = append(runs, githubCheckRun{ID: 3, Name: "lint", Status: "completed", Conclusion: "failure", HTMLURL: "https://gh/3"})
	mu.Unlock()
	res, err = client.CheckStatus(context.Background(), env.repository, headSHA)
	require.NoError(t, err)
	require.Equal(t, CheckFailed, res.Status)
	require.Contains(t, res.Detail, "lint (failure)")

	// ClosePR resolves PR by branch, comments with SHA, and closes it.
	err = client.ClosePR(context.Background(), &diffpb.Diff{Repository: env.repository, Branch: "feat-42"}, headSHA, "master")
	require.NoError(t, err)
	require.Contains(t, commentedBody, headSHA)
	require.Equal(t, "closed", closedState)
}
