package diff_service

import (
	"context"
	"errors"
	"path"
	"strings"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"go.einride.tech/aip/resourcename"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/scheduler/longrunning"
	"github.com/malonaz/core/go/uuid"
)

const maxTargetBranchMoveRetries = 5

// LandDiff enqueues a diff onto the serial merge queue (deduplicated per diff via unique_key),
// or runs the land operation when invoked by the scheduler dispatcher.
func (s *Service) LandDiff(ctx context.Context, request *pb.LandDiffRequest) (*longrunningpb.Operation, error) {
	if longrunning.IsRun(ctx) {
		return s.DiffServiceServer.LandDiff(ctx, request)
	}

	if resourcename.ContainsWildcard(request.GetName()) {
		return nil, status.Errorf(codes.InvalidArgument, "name cannot contain wildcard").Err()
	}
	if _, err := diffpb.ParseDiffRn(request.GetName()); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing name: %v", err).Err()
	}
	if s.schedulerServiceClient == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "scheduler client is not configured").Err()
	}

	getDiffRequest := &pb.GetDiffRequest{Name: request.GetName()}
	diff, err := s.GetDiff(ctx, getDiffRequest)
	if err != nil {
		return nil, err
	}
	if diff.GetState() != diffpb.DiffState_DIFF_STATE_OPEN {
		return nil, status.Errorf(codes.FailedPrecondition, "diff %q is not open (state=%s)", diff.GetName(), diff.GetState().String()).Err()
	}
	if diff.GetRepository() == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "diff %q has no repository configured", diff.GetName()).Err()
	}
	if diff.GetLatestRevision() == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "diff %q has no pushed revisions", diff.GetName()).Err()
	}

	startRequest := &longrunning.StartRequest{
		Resource:  request.GetName(),
		Request:   request,
		RequestID: request.GetRequestId(),
	}
	return longrunning.Start(
		ctx,
		s.schedulerServiceClient,
		startRequest,
		scheduler.WithUniqueKey("land_diff/"+request.GetName()),
	)
}

// RunLandDiff executes one merge-queue land attempt for a diff:
//  1. Fetch origin/<target_branch> and the diff's latest revision head_sha via GitCache.
//  2. Fast-path (0s CI) if head_sha is already directly on top of target_branch and required checks passed.
//  3. Otherwise rebase/squash onto target_branch in a temporary worktree (conflict -> FAILED_PRECONDITION).
//  4. Run and poll the configured Tester, reporting progress via longrunning.ReportProgress and detecting cancellation.
//  5. Compare-and-swap fast-forward push; if target_branch moved out-of-band, re-rebase onto the new tip and re-test.
//  6. Close the diff (DIFF_STATE_CLOSED) and invoke the optional PostMergeHook.
func (s *Service) RunLandDiff(ctx context.Context, request *pb.LandDiffRequest) (*pb.LandDiffResponse, error) {
	if s.gitCache == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "git cache is not configured").Err()
	}
	tester := s.getTester()
	if tester == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "merge queue tester is not configured").Err()
	}

	getDiffRequest := &pb.GetDiffRequest{Name: request.GetName()}
	diff, err := s.GetDiff(ctx, getDiffRequest)
	if err != nil {
		return nil, err
	}
	if diff.GetState() != diffpb.DiffState_DIFF_STATE_OPEN {
		return nil, status.Errorf(codes.FailedPrecondition, "diff %q is not open (state=%s)", diff.GetName(), diff.GetState().String()).Err()
	}
	repository := diff.GetRepository()
	if repository == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "diff %q has no repository configured", diff.GetName()).Err()
	}
	if diff.GetLatestRevision() == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "diff %q has no pushed revisions", diff.GetName()).Err()
	}

	getRevisionRequest := &pb.GetRevisionRequest{Name: diff.GetLatestRevision()}
	revision, err := s.GetRevision(ctx, getRevisionRequest)
	if err != nil {
		return nil, err
	}
	headSHA := revision.GetHeadSha()
	if headSHA == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "latest revision %q has no head_sha", revision.GetName()).Err()
	}

	targetBranch := normalizeTargetBranch(diff.GetBaseRef(), revision.GetBaseRef())
	mergeMethod := request.GetMergeMethod()
	if mergeMethod == pb.MergeMethod_MERGE_METHOD_UNSPECIFIED {
		mergeMethod = pb.MergeMethod_MERGE_METHOD_SQUASH
	}
	commitMessage := buildSquashCommitMessage(request.GetCommitMessage(), diff)
	jobID := extractJobID(ctx)

	report := func(phase pb.LandPhase, baseSHA, testSHA, testRef, checksSummary string) error {
		if s.schedulerServiceClient == nil || !longrunning.IsRun(ctx) {
			return nil
		}
		metadata := &pb.LandDiffMetadata{
			Diff:          diff.GetName(),
			Repository:    repository,
			Branch:        diff.GetBranch(),
			TargetBranch:  targetBranch,
			Phase:         phase,
			BaseSha:       baseSHA,
			TestSha:       testSHA,
			TestRef:       testRef,
			ChecksSummary: checksSummary,
		}
		if err := longrunning.ReportProgress(ctx, s.schedulerServiceClient, metadata); err != nil {
			if status.HasCode(err, codes.FailedPrecondition) {
				return err
			}
			// Transient progress reporting errors should not abort a healthy land run.
			s.log.WarnContext(ctx, "reporting land progress", "diff", diff.GetName(), "phase", phase.String(), "error", err)
		}
		return nil
	}

	var mergedSHA string
	for attempt := 0; attempt < maxTargetBranchMoveRetries; attempt++ {
		if err := report(pb.LandPhase_LAND_PHASE_REBASING, "", "", "", ""); err != nil {
			return nil, err
		}

		repoDir, targetTipSHA, err := s.gitCache.FetchForLand(ctx, repository, targetBranch, headSHA)
		if err != nil {
			if errors.Is(err, ErrGitObjectNotFound) {
				return nil, status.Errorf(codes.FailedPrecondition, "fetching diff commit: %v", err).Err()
			}
			return nil, status.Errorf(codes.Unavailable, "fetching git refs: %v", err).Err()
		}

		if headSHA == targetTipSHA {
			return nil, status.Errorf(codes.FailedPrecondition, "diff %q is already on target branch %s", diff.GetName(), targetBranch).Err()
		}

		// Step 2: Fast-path (0s CI) when headSHA is already directly on top of targetTipSHA
		// and required checks have already passed on headSHA.
		fastPathEligible, err := s.isFastPathEligible(ctx, repoDir, targetTipSHA, headSHA, mergeMethod, request.GetCommitMessage())
		if err != nil {
			return nil, status.Errorf(codes.Internal, "checking fast-path eligibility: %v", err).Err()
		}

		var testSHA string
		var checksSummary string
		var fastPathed bool
		if fastPathEligible {
			result, err := tester.HasPassed(ctx, repository, headSHA)
			if err != nil {
				s.log.WarnContext(ctx, "fast-path check lookup failed, falling back to full test", "diff", diff.GetName(), "sha", headSHA, "error", err)
			} else if result.Status == TestStatusPassed {
				testSHA = headSHA
				checksSummary = result.Summary
				fastPathed = true
			}
		}

		// Step 3 & 4: Rebase/squash and run Tester if not fast-pathed.
		var testRun *TestRun
		var testRequest *TestRequest
		cleanupTestRun := func() {
			if testRun == nil || testRequest == nil {
				return
			}
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if cancelErr := tester.Cancel(cleanupCtx, testRun, testRequest); cancelErr != nil {
				s.log.WarnContext(ctx, "cleaning up merge-queue test run", "diff", diff.GetName(), "ref", testRun.Ref, "error", cancelErr)
			}
			testRun = nil
		}

		if !fastPathed {
			rebasedSHA, conflicts, err := s.gitCache.RebaseOrSquash(ctx, repository, repoDir, targetTipSHA, headSHA, mergeMethod, commitMessage)
			if err != nil {
				if errors.Is(err, ErrNoChanges) {
					return nil, status.Errorf(codes.FailedPrecondition, "diff %q has no changes relative to %s", diff.GetName(), targetBranch).Err()
				}
				return nil, status.Errorf(codes.Internal, "rebasing diff onto %s: %v", targetBranch, err).Err()
			}
			if len(conflicts) > 0 {
				return nil, status.Errorf(
					codes.FailedPrecondition,
					"merge conflict rebasing onto %s in files: %s",
					targetBranch,
					strings.Join(conflicts, ", "),
				).Err()
			}
			testSHA = rebasedSHA

			testRequest = &TestRequest{
				Repository:   repository,
				RepoDir:      repoDir,
				TargetBranch: targetBranch,
				TestSHA:      testSHA,
				JobID:        jobID,
			}
			startedRun, err := tester.Start(ctx, testRequest)
			if err != nil {
				return nil, err
			}
			testRun = startedRun

			passedSummary, testErr := s.waitForChecks(ctx, tester, testRun, testRequest, func(summary string) error {
				return report(pb.LandPhase_LAND_PHASE_TESTING, targetTipSHA, testSHA, testRun.Ref, summary)
			})
			if testErr != nil {
				cleanupTestRun()
				return nil, testErr
			}
			checksSummary = passedSummary
		}

		// Step 5: Compare-and-swap fast-forward push.
		if err := report(pb.LandPhase_LAND_PHASE_LANDING, targetTipSHA, testSHA, testRefOf(testRun), checksSummary); err != nil {
			cleanupTestRun()
			return nil, err
		}

		moved, pushErr := s.gitCache.PushFastForwardCAS(ctx, repository, repoDir, targetBranch, targetTipSHA, testSHA)
		cleanupTestRun()
		if pushErr != nil {
			return nil, status.Errorf(codes.Unavailable, "fast-forwarding %s: %v", targetBranch, pushErr).Err()
		}
		if moved {
			s.log.InfoContext(ctx, "target branch moved out-of-band, re-rebasing", "diff", diff.GetName(), "target_branch", targetBranch, "attempt", attempt+1)
			continue
		}

		mergedSHA = testSHA
		break
	}

	if mergedSHA == "" {
		return nil, status.Errorf(
			codes.Aborted,
			"target branch %s moved %d times while landing %s",
			targetBranch,
			maxTargetBranchMoveRetries,
			diff.GetName(),
		).Err()
	}

	// Step 6: Close the diff and invoke PostMergeHook.
	updateDiffRequest := &pb.UpdateDiffRequest{
		Diff: &diffpb.Diff{
			Name:  diff.GetName(),
			State: diffpb.DiffState_DIFF_STATE_CLOSED,
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}},
	}
	closedDiff, err := s.UpdateDiff(ctx, updateDiffRequest)
	if err != nil {
		return nil, status.FromError(err, "closing landed diff").Err()
	}

	if hook := s.getPostMergeHook(); hook != nil {
		event := &PostMergeEvent{
			Diff:         closedDiff,
			MergedSHA:    mergedSHA,
			TargetBranch: targetBranch,
			MergeMethod:  mergeMethod,
		}
		if hookErr := hook(ctx, event); hookErr != nil {
			s.log.WarnContext(ctx, "post-merge hook failed after landing diff", "diff", diff.GetName(), "merged_sha", mergedSHA, "error", hookErr)
		}
	}

	return &pb.LandDiffResponse{
		MergedSha: mergedSHA,
		Diff:      closedDiff,
	}, nil
}

func (s *Service) isFastPathEligible(
	ctx context.Context,
	repoDir, targetTipSHA, headSHA string,
	mergeMethod pb.MergeMethod,
	commitMessageOverride string,
) (bool, error) {
	isAncestor, err := s.gitCache.IsAncestor(ctx, repoDir, targetTipSHA, headSHA)
	if err != nil || !isAncestor {
		return false, err
	}
	count, err := s.gitCache.CommitCount(ctx, repoDir, targetTipSHA, headSHA)
	if err != nil || count == 0 {
		return false, err
	}
	if mergeMethod == pb.MergeMethod_MERGE_METHOD_REBASE {
		return true, nil
	}
	// For SQUASH, fast-path only when headSHA is already a single commit on top of targetTipSHA
	// and no custom commit message override was requested.
	return count == 1 && strings.TrimSpace(commitMessageOverride) == "", nil
}

func (s *Service) waitForChecks(
	ctx context.Context,
	tester Tester,
	run *TestRun,
	request *TestRequest,
	reportSummary func(summary string) error,
) (string, error) {
	if err := reportSummary("waiting for checks"); err != nil {
		return "", err
	}
	for {
		if err := ctx.Err(); err != nil {
			return "", status.FromError(err, "waiting for checks").Err()
		}

		result, err := tester.Poll(ctx, run, request)
		if err != nil {
			return "", err
		}
		if err := reportSummary(result.Summary); err != nil {
			return "", err
		}

		switch result.Status {
		case TestStatusPassed:
			return result.Summary, nil
		case TestStatusFailed:
			detail := result.Detail
			if detail == "" {
				detail = result.Summary
			}
			return "", status.Errorf(codes.FailedPrecondition, "required checks failed: %s", detail).Err()
		case TestStatusPending:
			timer := time.NewTimer(s.landPollInterval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return "", status.FromError(ctx.Err(), "waiting for checks").Err()
			case <-timer.C:
			}
		}
	}
}

func normalizeTargetBranch(diffBaseRef, revisionBaseRef string) string {
	ref := strings.TrimSpace(diffBaseRef)
	if ref == "" {
		ref = strings.TrimSpace(revisionBaseRef)
	}
	ref = strings.TrimPrefix(ref, "refs/remotes/origin/")
	ref = strings.TrimPrefix(ref, "refs/heads/")
	ref = strings.TrimPrefix(ref, "origin/")
	if ref == "" {
		return "master"
	}
	return ref
}

func buildSquashCommitMessage(override string, diff *diffpb.Diff) string {
	if trimmed := strings.TrimSpace(override); trimmed != "" {
		return trimmed
	}
	title := strings.TrimSpace(diff.GetTitle())
	description := strings.TrimSpace(diff.GetDescription())
	if description == "" {
		return title
	}
	if title == "" {
		return description
	}
	return title + "\n\n" + description
}

func extractJobID(ctx context.Context) string {
	if jobName, ok := scheduler.JobFromIncomingContext(ctx); ok && jobName != "" {
		if id := path.Base(jobName); id != "" && id != "." && id != "/" {
			return id
		}
	}
	return uuid.MustNewV7().String()
}

func testRefOf(run *TestRun) string {
	if run == nil {
		return ""
	}
	return run.Ref
}
