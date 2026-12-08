package diff_service

import (
	"context"
	"encoding/json"
	"errors"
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
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/diff/diff_service/rpc"
	"github.com/malonaz/core/gengo/diff/model"
	"github.com/malonaz/core/gengo/diff/store"
	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/scheduler"
)

type fakeDiffStore struct {
	*store.Store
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

func (f *fakeDiffStore) putDiff(t *testing.T, diff *diffpb.Diff) {
	t.Helper()
	now := timestamppb.Now()
	if diff.GetCreateTime() == nil {
		diff.CreateTime = now
	}
	if diff.GetUpdateTime() == nil {
		diff.UpdateTime = now
	}
	row, err := model.DiffFromPb(diff)
	require.NoError(t, err)
	if diff.GetLatestRevision() != "" {
		latest := diff.GetLatestRevision()
		row.LatestRevision = &latest
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.diffs[row.OrganizationID+"/"+row.DiffID] = row
}

func (f *fakeDiffStore) putRevision(t *testing.T, revision *diffpb.Revision) {
	t.Helper()
	if revision.GetCreateTime() == nil {
		revision.CreateTime = timestamppb.Now()
	}
	row, err := model.RevisionFromPb(revision)
	require.NoError(t, err)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revisions[row.OrganizationID+"/"+row.DiffID+"/"+row.RevisionID] = row
}

func (f *fakeDiffStore) GetDiff(_ context.Context, organizationID, diffID string) (*model.Diff, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	row, ok := f.diffs[organizationID+"/"+diffID]
	if !ok {
		return nil, model.ErrDiffNotExist
	}
	copied := *row
	return &copied, nil
}

func (f *fakeDiffStore) UpdateDiff(_ context.Context, diff *model.Diff, _ string, _ []string, _ string) (*model.Diff, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := diff.OrganizationID + "/" + diff.DiffID
	existing, ok := f.diffs[key]
	if !ok {
		return nil, model.ErrDiffNotExist
	}
	existing.State = diff.State
	copied := *existing
	return &copied, nil
}

func (f *fakeDiffStore) GetRevision(_ context.Context, organizationID, diffID, revisionID string) (*model.Revision, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	row, ok := f.revisions[organizationID+"/"+diffID+"/"+revisionID]
	if !ok {
		return nil, model.ErrRevisionNotExist
	}
	copied := *row
	return &copied, nil
}

type fakeSchedulerClient struct {
	schedulerservicepb.SchedulerServiceClient
	mu              sync.Mutex
	createdJobs     []*schedulerservicepb.CreateJobRequest
	progressReports []*pb.LandDiffMetadata
	createErr       error
	onProgress      func(metadata *pb.LandDiffMetadata) error
}

func (f *fakeSchedulerClient) CreateJob(_ context.Context, request *schedulerservicepb.CreateJobRequest, _ ...grpc.CallOption) (*schedulerpb.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createdJobs = append(f.createdJobs, request)
	if f.createErr != nil {
		return nil, f.createErr
	}
	return &schedulerpb.Job{
		Name: request.GetParent() + "/jobs/job-1",
	}, nil
}

func (f *fakeSchedulerClient) ReportJobProgress(_ context.Context, request *schedulerservicepb.ReportJobProgressRequest, _ ...grpc.CallOption) (*schedulerpb.Job, error) {
	metadata := &pb.LandDiffMetadata{}
	if request.GetProgress() != nil {
		if err := request.GetProgress().UnmarshalTo(metadata); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	f.progressReports = append(f.progressReports, metadata)
	callback := f.onProgress
	f.mu.Unlock()
	if callback != nil {
		if err := callback(metadata); err != nil {
			return nil, err
		}
	}
	return &schedulerpb.Job{Name: request.GetName()}, nil
}

type fakeTester struct {
	mu           sync.Mutex
	hasPassedRes TestResult
	hasPassedErr error
	startErr     error
	pollResults  []TestResult
	pollErr      error
	cancelErr    error
	onPoll       func(callIndex int, request *TestRequest)

	hasPassedCalls int
	startCalls     int
	pollCalls      int
	cancelCalls    int
	startedRefs    []string
	canceledRefs   []string
}

func (f *fakeTester) HasPassed(_ context.Context, _, _ string) (TestResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hasPassedCalls++
	if f.hasPassedErr != nil {
		return TestResult{}, f.hasPassedErr
	}
	return f.hasPassedRes, nil
}

func (f *fakeTester) Start(_ context.Context, request *TestRequest) (*TestRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.startCalls++
	if f.startErr != nil {
		return nil, f.startErr
	}
	ref := "refs/heads/merge-queue/" + request.JobID
	f.startedRefs = append(f.startedRefs, ref)
	return &TestRun{Ref: ref}, nil
}

func (f *fakeTester) Poll(_ context.Context, _ *TestRun, request *TestRequest) (TestResult, error) {
	f.mu.Lock()
	callIndex := f.pollCalls
	f.pollCalls++
	onPoll := f.onPoll
	pollErr := f.pollErr
	var result TestResult
	if callIndex < len(f.pollResults) {
		result = f.pollResults[callIndex]
	} else if len(f.pollResults) > 0 {
		result = f.pollResults[len(f.pollResults)-1]
	} else {
		result = TestResult{Status: TestStatusPassed, Summary: "all checks passed"}
	}
	f.mu.Unlock()

	if onPoll != nil {
		onPoll(callIndex, request)
	}
	if pollErr != nil {
		return TestResult{}, pollErr
	}
	return result, nil
}

func (f *fakeTester) Cancel(_ context.Context, run *TestRun, _ *TestRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelCalls++
	if run != nil {
		f.canceledRefs = append(f.canceledRefs, run.Ref)
	}
	return f.cancelErr
}

type landTestEnv struct {
	t            *testing.T
	upstreamRoot string
	upstreamRepo string
	workDir      string
	repository   string
	gitCache     *GitCache
	store        *fakeDiffStore
	scheduler    *fakeSchedulerClient
	tester       *fakeTester
	service      *Service
}

func newLandTestEnv(t *testing.T) *landTestEnv {
	t.Helper()
	upstreamRoot := t.TempDir()
	repository := "hearth/demo"
	upstreamRepo := filepath.Join(upstreamRoot, filepath.FromSlash(repository)+".git")
	require.NoError(t, os.MkdirAll(filepath.Dir(upstreamRepo), 0o755))
	mustGit(t, "", "init", "--bare", upstreamRepo)

	workDir := t.TempDir()
	mustGit(t, workDir, "init")
	mustGit(t, workDir, "config", "user.email", "dev@example.com")
	mustGit(t, workDir, "config", "user.name", "Dev")
	mustGit(t, workDir, "checkout", "-b", "master")
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "README.md"), []byte("line 1\nline 2\n"), 0o644))
	mustGit(t, workDir, "add", ".")
	mustGit(t, workDir, "commit", "-m", "initial commit")
	mustGit(t, workDir, "remote", "add", "origin", upstreamRepo)
	mustGit(t, workDir, "push", "origin", "master")

	cacheDir := t.TempDir()
	gitCache, err := NewGitCache(cacheDir, "file://"+upstreamRoot, nil)
	require.NoError(t, err)

	fakeStore := newFakeDiffStore()
	fakeSched := &fakeSchedulerClient{}
	tester := &fakeTester{}

	svc := &Service{
		runtime: &runtime{
			gitCache:         gitCache,
			landPollInterval: 5 * time.Millisecond,
			tester:           tester,
		},
		log:                    slog.Default(),
		opts:                   &Opts{LandPollInterval: 5 * time.Millisecond},
		schedulerServiceClient: fakeSched,
	}
	svc.DiffServiceServer = rpc.NewDiffServiceServer(fakeStore, fakeSched, svc)

	return &landTestEnv{
		t:            t,
		upstreamRoot: upstreamRoot,
		upstreamRepo: upstreamRepo,
		workDir:      workDir,
		repository:   repository,
		gitCache:     gitCache,
		store:        fakeStore,
		scheduler:    fakeSched,
		tester:       tester,
		service:      svc,
	}
}

func (e *landTestEnv) seedDiff(diffID, branch, baseSHA, headSHA string) string {
	e.t.Helper()
	diffName := "organizations/org1/diffs/" + diffID
	revName := diffName + "/revisions/1"
	e.store.putDiff(e.t, &diffpb.Diff{
		Name:           diffName,
		Title:          "Add feature",
		Description:    "Detailed description",
		Repository:     e.repository,
		Branch:         branch,
		BaseRef:        "origin/master",
		State:          diffpb.DiffState_DIFF_STATE_OPEN,
		LatestRevision: revName,
	})
	e.store.putRevision(e.t, &diffpb.Revision{
		Name:    revName,
		Number:  1,
		BaseRef: "origin/master",
		BaseSha: baseSHA,
		HeadRef: branch,
		HeadSha: headSHA,
	})
	return diffName
}

func (e *landTestEnv) upstreamTip(branch string) string {
	e.t.Helper()
	return mustGit(e.t, e.upstreamRepo, "rev-parse", "refs/heads/"+branch)
}

func (e *landTestEnv) runCtx(jobID string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs(scheduler.JobMetadataKey, "organizations/org1/jobs/"+jobID))
}

func mustGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %v failed: %s", args, string(out))
	return strings.TrimSpace(string(out))
}

func TestLandDiff_EnqueueDeduplication(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")
	diffName := env.seedDiff("d1", "feat-1", baseSHA, baseSHA)

	landRequest := &pb.LandDiffRequest{
		Name:        diffName,
		MergeMethod: pb.MergeMethod_MERGE_METHOD_SQUASH,
	}
	operation, err := env.service.LandDiff(context.Background(), landRequest)
	require.NoError(t, err)
	require.Equal(t, "organizations/org1/operations/job-1", operation.GetName())
	require.Len(t, env.scheduler.createdJobs, 1)
	require.Equal(t, "land_diff/"+diffName, env.scheduler.createdJobs[0].GetJob().GetUniqueKey())

	// Closed diff is rejected before enqueueing.
	env.store.putDiff(t, &diffpb.Diff{
		Name:           "organizations/org1/diffs/closed",
		Title:          "Closed",
		Repository:     env.repository,
		State:          diffpb.DiffState_DIFF_STATE_CLOSED,
		LatestRevision: "organizations/org1/diffs/closed/revisions/1",
	})
	closedRequest := &pb.LandDiffRequest{Name: "organizations/org1/diffs/closed"}
	_, err = env.service.LandDiff(context.Background(), closedRequest)
	require.True(t, status.HasCode(err, codes.FailedPrecondition), "expected FailedPrecondition, got %v", err)

	// Scheduler failure propagates.
	env.scheduler.createErr = status.Errorf(codes.Unavailable, "scheduler down").Err()
	_, err = env.service.LandDiff(context.Background(), landRequest)
	require.True(t, status.HasCode(err, codes.Unavailable), "expected Unavailable, got %v", err)
}

func TestRunLandDiff_FastPath(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")

	mustGit(t, env.workDir, "checkout", "-b", "feat-fast")
	require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "fast.txt"), []byte("fast\n"), 0o644))
	mustGit(t, env.workDir, "add", ".")
	mustGit(t, env.workDir, "commit", "-m", "single commit")
	headSHA := mustGit(t, env.workDir, "rev-parse", "HEAD")
	mustGit(t, env.workDir, "push", "origin", "feat-fast")

	diffName := env.seedDiff("d-fast", "feat-fast", baseSHA, headSHA)
	env.tester.hasPassedRes = TestResult{Status: TestStatusPassed, Summary: "2/2 passed (ci, lint)"}

	var hookEvent *PostMergeEvent
	env.service.SetPostMergeHook(func(_ context.Context, event *PostMergeEvent) error {
		hookEvent = event
		return nil
	})

	response, err := env.service.RunLandDiff(env.runCtx("job-fast"), &pb.LandDiffRequest{
		Name:        diffName,
		MergeMethod: pb.MergeMethod_MERGE_METHOD_SQUASH,
	})
	require.NoError(t, err)
	require.Equal(t, headSHA, response.GetMergedSha())
	require.Equal(t, diffpb.DiffState_DIFF_STATE_CLOSED, response.GetDiff().GetState())
	require.Equal(t, headSHA, env.upstreamTip("master"))
	require.Equal(t, headSHA, env.upstreamTip("feat-fast"), "source branch must remain intact")
	require.Equal(t, 1, env.tester.hasPassedCalls)
	require.Equal(t, 0, env.tester.startCalls, "fast-path must skip CI run")
	require.Equal(t, 0, env.tester.pollCalls)
	require.NotNil(t, hookEvent)
	require.Equal(t, headSHA, hookEvent.MergedSHA)
	require.Equal(t, "master", hookEvent.TargetBranch)
}

func TestRunLandDiff_SquashRebaseAndTest(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")

	// Feature branch with 2 commits.
	mustGit(t, env.workDir, "checkout", "-b", "feat-squash")
	require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "a.txt"), []byte("a\n"), 0o644))
	mustGit(t, env.workDir, "add", ".")
	mustGit(t, env.workDir, "commit", "-m", "commit 1")
	require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "b.txt"), []byte("b\n"), 0o644))
	mustGit(t, env.workDir, "add", ".")
	mustGit(t, env.workDir, "commit", "-m", "commit 2")
	headSHA := mustGit(t, env.workDir, "rev-parse", "HEAD")
	mustGit(t, env.workDir, "push", "origin", "feat-squash")

	// Advance master with a non-conflicting commit.
	mustGit(t, env.workDir, "checkout", "master")
	require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "other.txt"), []byte("other\n"), 0o644))
	mustGit(t, env.workDir, "add", ".")
	mustGit(t, env.workDir, "commit", "-m", "master moved")
	newMasterSHA := mustGit(t, env.workDir, "rev-parse", "HEAD")
	mustGit(t, env.workDir, "push", "origin", "master")

	diffName := env.seedDiff("d-squash", "feat-squash", baseSHA, headSHA)
	env.tester.pollResults = []TestResult{
		{Status: TestStatusPending, Summary: "1/2 passed; pending: lint"},
		{Status: TestStatusPassed, Summary: "2/2 passed (ci, lint)"},
	}

	response, err := env.service.RunLandDiff(env.runCtx("job-sq"), &pb.LandDiffRequest{
		Name:        diffName,
		MergeMethod: pb.MergeMethod_MERGE_METHOD_SQUASH,
	})
	require.NoError(t, err)
	require.Equal(t, env.upstreamTip("master"), response.GetMergedSha())
	require.Equal(t, diffpb.DiffState_DIFF_STATE_CLOSED, response.GetDiff().GetState())
	require.Equal(t, "1", mustGit(t, env.upstreamRepo, "rev-list", "--count", newMasterSHA+".."+response.GetMergedSha()))
	require.Equal(t, 1, env.tester.startCalls)
	require.Equal(t, 2, env.tester.pollCalls)
	require.Equal(t, 1, env.tester.cancelCalls)
	require.Equal(t, []string{"refs/heads/merge-queue/job-sq"}, env.tester.canceledRefs)
}

func TestRunLandDiff_RebaseConflictEjection(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")

	// Feature branch edits README.md.
	mustGit(t, env.workDir, "checkout", "-b", "feat-conflict")
	require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "README.md"), []byte("feature edit\nline 2\n"), 0o644))
	mustGit(t, env.workDir, "add", ".")
	mustGit(t, env.workDir, "commit", "-m", "edit readme on feature")
	headSHA := mustGit(t, env.workDir, "rev-parse", "HEAD")
	mustGit(t, env.workDir, "push", "origin", "feat-conflict")

	// Master edits the same line in README.md.
	mustGit(t, env.workDir, "checkout", "master")
	require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "README.md"), []byte("master edit\nline 2\n"), 0o644))
	mustGit(t, env.workDir, "add", ".")
	mustGit(t, env.workDir, "commit", "-m", "edit readme on master")
	masterTip := mustGit(t, env.workDir, "rev-parse", "HEAD")
	mustGit(t, env.workDir, "push", "origin", "master")

	diffName := env.seedDiff("d-conflict", "feat-conflict", baseSHA, headSHA)

	_, err := env.service.RunLandDiff(env.runCtx("job-conflict"), &pb.LandDiffRequest{
		Name:        diffName,
		MergeMethod: pb.MergeMethod_MERGE_METHOD_SQUASH,
	})
	require.True(t, status.HasCode(err, codes.FailedPrecondition), "expected FailedPrecondition, got %v", err)
	require.Contains(t, err.Error(), "README.md")
	require.Equal(t, masterTip, env.upstreamTip("master"))
	require.Equal(t, 0, env.tester.startCalls)
}

func TestRunLandDiff_CheckFailureEjection(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")

	mustGit(t, env.workDir, "checkout", "-b", "feat-fail")
	require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "fail.txt"), []byte("fail\n"), 0o644))
	mustGit(t, env.workDir, "add", ".")
	mustGit(t, env.workDir, "commit", "-m", "fail commit")
	headSHA := mustGit(t, env.workDir, "rev-parse", "HEAD")
	mustGit(t, env.workDir, "push", "origin", "feat-fail")

	diffName := env.seedDiff("d-fail", "feat-fail", baseSHA, headSHA)
	env.tester.hasPassedRes = TestResult{Status: TestStatusPending, Summary: "0/2 passed"}
	env.tester.pollResults = []TestResult{
		{Status: TestStatusFailed, Summary: "1/2 passed; failed: lint", Detail: "lint (failure)"},
	}

	_, err := env.service.RunLandDiff(env.runCtx("job-fail"), &pb.LandDiffRequest{
		Name:        diffName,
		MergeMethod: pb.MergeMethod_MERGE_METHOD_SQUASH,
	})
	require.True(t, status.HasCode(err, codes.FailedPrecondition), "expected FailedPrecondition, got %v", err)
	require.Contains(t, err.Error(), "lint (failure)")
	require.Equal(t, baseSHA, env.upstreamTip("master"))
	require.Equal(t, 1, env.tester.cancelCalls, "temp ref must be cleaned up on check failure")
}

func TestRunLandDiff_CancellationDetectedViaReportProgress(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")

	mustGit(t, env.workDir, "checkout", "-b", "feat-cancel")
	require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "cancel.txt"), []byte("cancel\n"), 0o644))
	mustGit(t, env.workDir, "add", ".")
	mustGit(t, env.workDir, "commit", "-m", "cancel commit")
	headSHA := mustGit(t, env.workDir, "rev-parse", "HEAD")
	mustGit(t, env.workDir, "push", "origin", "feat-cancel")

	diffName := env.seedDiff("d-cancel", "feat-cancel", baseSHA, headSHA)
	env.tester.hasPassedRes = TestResult{Status: TestStatusPending}
	env.tester.pollResults = []TestResult{
		{Status: TestStatusPending, Summary: "0/2 passed"},
	}
	env.scheduler.onProgress = func(metadata *pb.LandDiffMetadata) error {
		if metadata.GetPhase() == pb.LandPhase_LAND_PHASE_TESTING {
			return status.Errorf(codes.FailedPrecondition, "job canceled").Err()
		}
		return nil
	}

	_, err := env.service.RunLandDiff(env.runCtx("job-cancel"), &pb.LandDiffRequest{
		Name:        diffName,
		MergeMethod: pb.MergeMethod_MERGE_METHOD_SQUASH,
	})
	require.True(t, status.HasCode(err, codes.FailedPrecondition), "expected FailedPrecondition, got %v", err)
	require.Equal(t, baseSHA, env.upstreamTip("master"))
	require.Equal(t, 1, env.tester.cancelCalls, "temp ref must be cleaned up on cancellation")
}

func TestRunLandDiff_OutOfBandMasterMoveReRebases(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")

	mustGit(t, env.workDir, "checkout", "-b", "feat-oob")
	require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "feat.txt"), []byte("feat\n"), 0o644))
	mustGit(t, env.workDir, "add", ".")
	mustGit(t, env.workDir, "commit", "-m", "feat commit")
	headSHA := mustGit(t, env.workDir, "rev-parse", "HEAD")
	mustGit(t, env.workDir, "push", "origin", "feat-oob")

	diffName := env.seedDiff("d-oob", "feat-oob", baseSHA, headSHA)
	env.tester.hasPassedRes = TestResult{Status: TestStatusPending}

	// On the first poll, simulate an out-of-band push directly to upstream master.
	var oobMasterSHA string
	env.tester.onPoll = func(callIndex int, _ *TestRequest) {
		if callIndex != 0 {
			return
		}
		mustGit(t, env.workDir, "checkout", "master")
		require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "oob.txt"), []byte("oob\n"), 0o644))
		mustGit(t, env.workDir, "add", ".")
		mustGit(t, env.workDir, "commit", "-m", "out-of-band commit")
		oobMasterSHA = mustGit(t, env.workDir, "rev-parse", "HEAD")
		mustGit(t, env.workDir, "push", "origin", "master")
	}

	response, err := env.service.RunLandDiff(env.runCtx("job-oob"), &pb.LandDiffRequest{
		Name:        diffName,
		MergeMethod: pb.MergeMethod_MERGE_METHOD_REBASE,
	})
	require.NoError(t, err)
	require.NotEmpty(t, oobMasterSHA)
	require.Equal(t, env.upstreamTip("master"), response.GetMergedSha())
	// The landed commit must be a direct descendant of oobMasterSHA.
	isAnc, err := env.gitCache.IsAncestor(context.Background(), env.upstreamRepo, oobMasterSHA, response.GetMergedSha())
	require.NoError(t, err)
	require.True(t, isAnc)
	require.Equal(t, 2, env.tester.startCalls, "should test once before CAS conflict and once after re-rebase")
	require.Equal(t, 2, env.tester.cancelCalls)
}

func TestRunLandDiff_PostMergeHookFailureResilience(t *testing.T) {
	env := newLandTestEnv(t)
	baseSHA := env.upstreamTip("master")

	mustGit(t, env.workDir, "checkout", "-b", "feat-hook")
	require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "hook.txt"), []byte("hook\n"), 0o644))
	mustGit(t, env.workDir, "add", ".")
	mustGit(t, env.workDir, "commit", "-m", "hook commit")
	headSHA := mustGit(t, env.workDir, "rev-parse", "HEAD")
	mustGit(t, env.workDir, "push", "origin", "feat-hook")

	diffName := env.seedDiff("d-hook", "feat-hook", baseSHA, headSHA)
	env.tester.hasPassedRes = TestResult{Status: TestStatusPassed, Summary: "passed"}

	hookCalled := false
	env.service.SetPostMergeHook(func(_ context.Context, _ *PostMergeEvent) error {
		hookCalled = true
		return errors.New("github 502")
	})

	response, err := env.service.RunLandDiff(env.runCtx("job-hook"), &pb.LandDiffRequest{
		Name:        diffName,
		MergeMethod: pb.MergeMethod_MERGE_METHOD_SQUASH,
	})
	require.NoError(t, err)
	require.True(t, hookCalled)
	require.Equal(t, headSHA, response.GetMergedSha())
	require.Equal(t, diffpb.DiffState_DIFF_STATE_CLOSED, response.GetDiff().GetState())
}

func TestRebaseOrSquash_PreservesCommitAuthors(t *testing.T) {
	env := newLandTestEnv(t)

	// Create a two-commit branch with distinct authors.
	mustGit(t, env.workDir, "checkout", "-b", "feat-authors")
	require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "alice.txt"), []byte("alice\n"), 0o644))
	mustGit(t, env.workDir, "add", ".")
	mustGit(t, env.workDir, "-c", "user.name=Alice", "-c", "user.email=alice@example.com", "commit", "-m", "alice commit")

	require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "bob.txt"), []byte("bob\n"), 0o644))
	mustGit(t, env.workDir, "add", ".")
	mustGit(t, env.workDir, "-c", "user.name=Bob", "-c", "user.email=bob@example.com", "commit", "-m", "bob commit")
	headSHA := mustGit(t, env.workDir, "rev-parse", "HEAD")
	mustGit(t, env.workDir, "push", "origin", "feat-authors")

	// Advance master so rebase/squash actually replays commits.
	mustGit(t, env.workDir, "checkout", "master")
	require.NoError(t, os.WriteFile(filepath.Join(env.workDir, "other.txt"), []byte("other\n"), 0o644))
	mustGit(t, env.workDir, "add", ".")
	mustGit(t, env.workDir, "commit", "-m", "advance master")
	mustGit(t, env.workDir, "push", "origin", "master")

	repoDir, targetTipSHA, err := env.gitCache.FetchForLand(context.Background(), env.repository, "master", headSHA)
	require.NoError(t, err)

	// REBASE must preserve each individual commit's author.
	rebasedSHA, conflicts, err := env.gitCache.RebaseOrSquash(
		context.Background(), env.repository, repoDir, targetTipSHA, headSHA,
		pb.MergeMethod_MERGE_METHOD_REBASE, "",
	)
	require.NoError(t, err)
	require.Empty(t, conflicts)
	gotRebaseAuthors := strings.Split(mustGit(t, repoDir, "log", "--format=%an <%ae> | %cn <%ce>", targetTipSHA+".."+rebasedSHA), "\n")
	require.Equal(t, []string{
		"Bob <bob@example.com> | Merge Queue <merge-queue@malonaz.com>",
		"Alice <alice@example.com> | Merge Queue <merge-queue@malonaz.com>",
	}, gotRebaseAuthors)

	// SQUASH preserves headSHA's author and sets Merge Queue as committer.
	squashedSHA, conflicts, err := env.gitCache.RebaseOrSquash(
		context.Background(), env.repository, repoDir, targetTipSHA, headSHA,
		pb.MergeMethod_MERGE_METHOD_SQUASH, "squash both commits",
	)
	require.NoError(t, err)
	require.Empty(t, conflicts)
	gotSquashAuthor := mustGit(t, repoDir, "log", "-1", "--format=%an <%ae> | %cn <%ce>", squashedSHA)
	require.Equal(t, "Bob <bob@example.com> | Merge Queue <merge-queue@malonaz.com>", gotSquashAuthor)
}

func TestGitHubCITester(t *testing.T) {
	env := newLandTestEnv(t)
	headSHA := env.upstreamTip("master")

	var mu sync.Mutex
	var currentStatusCode = http.StatusOK
	var currentRuns []githubCheckRun
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		code := currentStatusCode
		runs := currentRuns
		mu.Unlock()
		if code != http.StatusOK {
			w.WriteHeader(code)
			_, _ = w.Write([]byte("upstream error"))
			return
		}
		require.Equal(t, "Bearer test-token", r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		require.NoError(t, json.NewEncoder(w).Encode(githubCheckRunsResponse{
			TotalCount: len(runs),
			CheckRuns:  runs,
		}))
	}))
	defer server.Close()

	tester, err := NewGitHubCITester(&GitHubCITesterOpts{
		GitCache:       env.gitCache,
		TokenProvider:  func(context.Context) (string, error) { return "test-token", nil },
		APIBaseURL:     server.URL,
		RequiredChecks: []string{"ci", "lint"},
	})
	require.NoError(t, err)

	// Start pushes merge-queue/<job-id> and Cancel deletes it.
	repoDir, _, err := env.gitCache.FetchForLand(context.Background(), env.repository, "master", headSHA)
	require.NoError(t, err)
	testReq := &TestRequest{
		Repository:   env.repository,
		RepoDir:      repoDir,
		TargetBranch: "master",
		TestSHA:      headSHA,
		JobID:        "job-gh-1",
	}
	run, err := tester.Start(context.Background(), testReq)
	require.NoError(t, err)
	require.Equal(t, "refs/heads/merge-queue/job-gh-1", run.Ref)
	require.Equal(t, headSHA, mustGit(t, env.upstreamRepo, "rev-parse", "refs/heads/merge-queue/job-gh-1"))

	// Pending while lint is missing.
	mu.Lock()
	currentRuns = []githubCheckRun{
		{ID: 1, Name: "ci", Status: "completed", Conclusion: "success"},
	}
	mu.Unlock()
	res, err := tester.Poll(context.Background(), run, testReq)
	require.NoError(t, err)
	require.Equal(t, TestResult{Status: TestStatusPending, Summary: "1/2 passed; pending: lint"}, res)

	// Latest run by ID wins (old failure superseded by newer success).
	mu.Lock()
	currentRuns = []githubCheckRun{
		{ID: 1, Name: "ci", Status: "completed", Conclusion: "failure"},
		{ID: 2, Name: "ci", Status: "completed", Conclusion: "success"},
		{ID: 3, Name: "lint", Status: "completed", Conclusion: "success"},
	}
	mu.Unlock()
	res, err = tester.Poll(context.Background(), run, testReq)
	require.NoError(t, err)
	require.Equal(t, TestResult{Status: TestStatusPassed, Summary: "2/2 passed (ci, lint)"}, res)

	// Failed check reports detail.
	mu.Lock()
	currentRuns = []githubCheckRun{
		{ID: 2, Name: "ci", Status: "completed", Conclusion: "success"},
		{ID: 4, Name: "lint", Status: "completed", Conclusion: "failure", HTMLURL: "https://github.com/run/4"},
	}
	mu.Unlock()
	res, err = tester.Poll(context.Background(), run, testReq)
	require.NoError(t, err)
	require.Equal(t, TestResult{
		Status:  TestStatusFailed,
		Summary: "1/2 passed; failed: lint",
		Detail:  "lint (failure) https://github.com/run/4",
	}, res)

	// 500 error maps to Unavailable.
	mu.Lock()
	currentStatusCode = http.StatusInternalServerError
	mu.Unlock()
	_, err = tester.Poll(context.Background(), run, testReq)
	require.True(t, status.HasCode(err, codes.Unavailable))

	// Cancel deletes the temp ref and is idempotent.
	require.NoError(t, tester.Cancel(context.Background(), run, testReq))
	require.NoError(t, tester.Cancel(context.Background(), run, testReq))
	cmd := exec.Command("git", "-C", env.upstreamRepo, "rev-parse", "--verify", "refs/heads/merge-queue/job-gh-1")
	require.Error(t, cmd.Run())
}

func TestGitHubPostMergeHook(t *testing.T) {
	type recordedCall struct {
		Method string
		Path   string
		Body   string
	}
	var mu sync.Mutex
	var calls []recordedCall
	var failClose bool

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var bodyStr string
		if r.Body != nil {
			var decoded map[string]any
			_ = json.NewDecoder(r.Body).Decode(&decoded)
			if len(decoded) > 0 {
				encoded, _ := json.Marshal(decoded)
				bodyStr = string(encoded)
			}
		}
		mu.Lock()
		calls = append(calls, recordedCall{Method: r.Method, Path: r.URL.RequestURI(), Body: bodyStr})
		shouldFail := failClose && r.Method == http.MethodPatch
		mu.Unlock()

		if shouldFail {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/pulls") {
			if strings.Contains(r.URL.RawQuery, "branch-with-pr") {
				require.NoError(t, json.NewEncoder(w).Encode([]githubPullRequest{{Number: 42, State: "open"}}))
			} else {
				require.NoError(t, json.NewEncoder(w).Encode([]githubPullRequest{}))
			}
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()

	hook := NewGitHubPostMergeHook(&GitHubPostMergeHookOpts{
		TokenProvider: func(context.Context) (string, error) { return "tok", nil },
		APIBaseURL:    server.URL,
	})

	// 1. Resolves PR from external_url.
	err := hook(context.Background(), &PostMergeEvent{
		Diff: &diffpb.Diff{
			Repository:  "shogun-hearth/onikisu",
			Branch:      "feat-1",
			ExternalUrl: "https://github.com/shogun-hearth/onikisu/pull/99",
		},
		MergedSHA:    "abcdef1234567890",
		TargetBranch: "master",
	})
	require.NoError(t, err)
	expectedComment, _ := json.Marshal(githubIssueCommentRequest{Body: "Landed in abcdef1234567890 on `master` via merge queue."})
	expectedClose, _ := json.Marshal(githubUpdatePullRequest{State: "closed"})
	require.Equal(t, []recordedCall{
		{Method: http.MethodPost, Path: "/repos/shogun-hearth/onikisu/issues/99/comments", Body: string(expectedComment)},
		{Method: http.MethodPatch, Path: "/repos/shogun-hearth/onikisu/pulls/99", Body: string(expectedClose)},
	}, calls)

	// 2. Resolves PR from (repository, branch) lookup when external_url is empty.
	calls = nil
	err = hook(context.Background(), &PostMergeEvent{
		Diff: &diffpb.Diff{
			Repository: "shogun-hearth/onikisu",
			Branch:     "branch-with-pr",
		},
		MergedSHA:    "1111111111111111",
		TargetBranch: "master",
	})
	require.NoError(t, err)
	expectedComment2, _ := json.Marshal(githubIssueCommentRequest{Body: "Landed in 1111111111111111 on `master` via merge queue."})
	require.Equal(t, []recordedCall{
		{Method: http.MethodGet, Path: "/repos/shogun-hearth/onikisu/pulls?state=open&head=shogun-hearth%3Abranch-with-pr"},
		{Method: http.MethodPost, Path: "/repos/shogun-hearth/onikisu/issues/42/comments", Body: string(expectedComment2)},
		{Method: http.MethodPatch, Path: "/repos/shogun-hearth/onikisu/pulls/42", Body: string(expectedClose)},
	}, calls)

	// 3. No open PR -> clean no-op.
	calls = nil
	err = hook(context.Background(), &PostMergeEvent{
		Diff: &diffpb.Diff{
			Repository: "shogun-hearth/onikisu",
			Branch:     "branch-without-pr",
		},
		MergedSHA:    "2222222222222222",
		TargetBranch: "master",
	})
	require.NoError(t, err)
	require.Len(t, calls, 1)

	// 4. Failure path on PR close propagates error.
	mu.Lock()
	failClose = true
	mu.Unlock()
	err = hook(context.Background(), &PostMergeEvent{
		Diff: &diffpb.Diff{
			Repository:  "shogun-hearth/onikisu",
			ExternalUrl: "https://github.com/shogun-hearth/onikisu/pull/99",
		},
		MergedSHA:    "3333333333333333",
		TargetBranch: "master",
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "closing PR #99")
}
