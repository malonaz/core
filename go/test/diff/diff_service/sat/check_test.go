package sat

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	diffservicepb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/aip"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestCheck_ReportUpsertAndRollups(t *testing.T) {
	t.Parallel()
	organization := newOrganization()
	diff := createDiff(t, organization, &diffpb.Diff{Title: "Check rollups"})
	rev := createRevision(t, diff.GetName(), &diffpb.Revision{}, samplePatchRev1, "")

	startTime := timestamppb.New(time.Now().UTC().Truncate(time.Millisecond))

	// First ReportCheck creates the check in QUEUED state.
	lintCheck, err := diffServiceClient.ReportCheck(ctx, &diffservicepb.ReportCheckRequest{
		Parent:  rev.GetName(),
		CheckId: "lint",
		Check: &diffpb.Check{
			DisplayName: "CI / lint",
			State:       diffpb.CheckState_CHECK_STATE_QUEUED,
			Required:    true,
			ExternalId:  "github:check_run:101",
			Labels:      map[string]string{"provider": "github"},
		},
	})
	require.NoError(t, err)
	require.Equal(t, rev.GetName()+"/checks/lint", lintCheck.GetName())
	require.Equal(t, diffpb.CheckState_CHECK_STATE_QUEUED, lintCheck.GetState())

	// Second check in RUNNING state, third in FAILED, fourth in SKIPPED.
	_, err = diffServiceClient.ReportCheck(ctx, &diffservicepb.ReportCheckRequest{
		Parent:  rev.GetName(),
		CheckId: "ci-test",
		Check: &diffpb.Check{
			DisplayName: "CI / test",
			State:       diffpb.CheckState_CHECK_STATE_RUNNING,
			Required:    true,
			StartTime:   startTime,
			LogRef:      "s3://ci-logs/run-42/test.log",
			Labels:      map[string]string{"provider": "ci"},
		},
	})
	require.NoError(t, err)

	_, err = diffServiceClient.CreateCheck(ctx, &diffservicepb.CreateCheckRequest{
		Parent:  rev.GetName(),
		CheckId: "sat",
		Check: &diffpb.Check{
			DisplayName: "CI / sat",
			State:       diffpb.CheckState_CHECK_STATE_FAILED,
			Summary:     "1 test failed",
			Url:         "https://github.com/malonaz/core/actions/runs/555",
			Required:    true,
		},
	})
	require.NoError(t, err)

	_, err = diffServiceClient.CreateCheck(ctx, &diffservicepb.CreateCheckRequest{
		Parent:  rev.GetName(),
		CheckId: "deploy-preview",
		Check: &diffpb.Check{
			DisplayName: "Preview",
			State:       diffpb.CheckState_CHECK_STATE_SKIPPED,
		},
	})
	require.NoError(t, err)

	// Verify Revision aggregate check counts: 4 total, 0 passed, 1 failed, 2 running (queued + running).
	gotRev := getRevision(t, rev.GetName())
	require.EqualValues(t, 4, gotRev.GetCheckCount())
	require.EqualValues(t, 0, gotRev.GetPassedCheckCount())
	require.EqualValues(t, 1, gotRev.GetFailedCheckCount())
	require.EqualValues(t, 2, gotRev.GetRunningCheckCount())

	// Re-report lint as PASSED with partial update_mask — preserves display_name, required, external_id, labels.
	endTime := timestamppb.New(startTime.AsTime().Add(30 * time.Second))
	updatedLint, err := diffServiceClient.ReportCheck(ctx, &diffservicepb.ReportCheckRequest{
		Parent:  rev.GetName(),
		CheckId: "lint",
		Check: &diffpb.Check{
			State:       diffpb.CheckState_CHECK_STATE_PASSED,
			Summary:     "All linters passed",
			Url:         "https://github.com/malonaz/core/actions/runs/556",
			StartTime:   startTime,
			EndTime:     endTime,
			Annotations: map[string]string{"github.onikisu.com/run-id": "556"},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state", "summary", "url", "start_time", "end_time", "annotations"}},
	})
	require.NoError(t, err)
	require.Equal(t, lintCheck.GetName(), updatedLint.GetName())
	require.Equal(t, "CI / lint", updatedLint.GetDisplayName())
	require.True(t, updatedLint.GetRequired())
	require.Equal(t, "github:check_run:101", updatedLint.GetExternalId())
	require.Equal(t, map[string]string{"provider": "github"}, updatedLint.GetLabels())
	require.Equal(t, diffpb.CheckState_CHECK_STATE_PASSED, updatedLint.GetState())
	require.Equal(t, "All linters passed", updatedLint.GetSummary())
	require.NotNil(t, updatedLint.GetEndTime())

	// Creating a new check via ReportCheck still validates required fields (display_name, state).
	_, err = diffServiceClient.ReportCheck(ctx, &diffservicepb.ReportCheckRequest{
		Parent:  rev.GetName(),
		CheckId: "invalid-new-check",
		Check:   &diffpb.Check{State: diffpb.CheckState_CHECK_STATE_RUNNING},
	})
	grpcrequire.Error(t, codes.InvalidArgument, err)

	// Standard UpdateCheck also works.
	updatedSat, err := diffServiceClient.UpdateCheck(ctx, &diffservicepb.UpdateCheckRequest{
		Check: &diffpb.Check{
			Name:  rev.GetName() + "/checks/sat",
			State: diffpb.CheckState_CHECK_STATE_PASSED,
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}},
	})
	require.NoError(t, err)
	require.Equal(t, diffpb.CheckState_CHECK_STATE_PASSED, updatedSat.GetState())

	// Rollups now: 4 total, 2 passed, 0 failed, 1 running.
	gotRev = getRevision(t, rev.GetName())
	require.EqualValues(t, 4, gotRev.GetCheckCount())
	require.EqualValues(t, 2, gotRev.GetPassedCheckCount())
	require.EqualValues(t, 0, gotRev.GetFailedCheckCount())
	require.EqualValues(t, 1, gotRev.GetRunningCheckCount())

	// BatchGetChecks and wildcard ListChecks.
	batchGet, err := diffServiceClient.BatchGetChecks(ctx, &diffservicepb.BatchGetChecksRequest{
		Parent: rev.GetName(),
		Names:  []string{lintCheck.GetName(), updatedSat.GetName()},
	})
	require.NoError(t, err)
	require.Len(t, batchGet.GetChecks(), 2)

	listChecks, err := diffServiceClient.ListChecks(ctx, &diffservicepb.ListChecksRequest{
		Parent: organization + "/diffs/-/revisions/-",
		Filter: `state = CHECK_STATE_PASSED`,
	})
	require.NoError(t, err)
	require.Len(t, listChecks.GetChecks(), 2)

	// DeleteCheck removes check and updates rollup.
	_, err = diffServiceClient.DeleteCheck(ctx, &diffservicepb.DeleteCheckRequest{
		Name: rev.GetName() + "/checks/deploy-preview",
	})
	require.NoError(t, err)
	require.EqualValues(t, 3, getRevision(t, rev.GetName()).GetCheckCount())

	_, err = diffServiceClient.GetCheck(ctx, &diffservicepb.GetCheckRequest{
		Name: rev.GetName() + "/checks/deploy-preview",
	})
	grpcrequire.Error(t, codes.NotFound, err)

	// Verify NATS outbox event on check updated to PASSED.
	revRn, err := diffpb.ParseRevisionRn(rev.GetName())
	require.NoError(t, err)
	subject := diffpb.GetCheckStream().GetUpdatedSubject().
		WithOrganization(revRn.Organization).
		WithDiff(revRn.Diff).
		WithRevision(revRn.Revision).
		WithState(diffpb.CheckState_CHECK_STATE_PASSED).
		MustGet().
		Name()
	event := satEnvironment.NatsStore.Require(t, subject)
	published, err := aip.ParseEventResource[*diffpb.Check](event)
	require.NoError(t, err)
	require.Equal(t, diffpb.CheckState_CHECK_STATE_PASSED, published.GetState())
}
