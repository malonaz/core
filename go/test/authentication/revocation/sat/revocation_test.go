package sat

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/type/interval"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	revocationservicepb "github.com/malonaz/core/genproto/authentication/revocation/revocation_service/v1"
	revocationpb "github.com/malonaz/core/genproto/authentication/revocation/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

var staffRn = &agentpb.UserRn{Organization: "ops", User: "staff"}

// call makes any call, returning its code: whether the context's token is taken.
func call(ctx context.Context) codes.Code {
	_, err := revocationServiceClient.ListRevocations(ctx, &revocationservicepb.ListRevocationsRequest{PageSize: 1})
	return status.Code(err)
}

func staffCtx(t *testing.T) context.Context { return as(t, staffRn.String(), time.Now(), nil) }

// A revocation ends the subject's tokens in the server that stored it, and no one else's; a preview ends none.
func TestRevocation(t *testing.T) {
	t.Parallel()
	alice, bob := newSubject(), newSubject()
	oldCtx, bobCtx := as(t, alice, time.Now().Add(-time.Minute), nil), as(t, bob, time.Now().Add(-time.Minute), nil)
	require.Equal(t, codes.OK, call(oldCtx))

	expireTime := timestamppb.New(time.Now().Add(time.Hour).Truncate(time.Microsecond))
	createRevocationRequest := func(validateOnly bool) *revocationservicepb.CreateRevocationRequest {
		return &revocationservicepb.CreateRevocationRequest{
			RequestId:    uuid.MustNewV7().String(),
			ValidateOnly: validateOnly,
			Revocation: &revocationpb.Revocation{
				Creator: "someone else", Reason: "stolen phone", Issuer: "test", Subjects: []string{alice},
				ExpireTime: expireTime, Annotations: map[string]string{"test/count": "1"},
			},
		}
	}
	preview, err := revocationServiceClient.CreateRevocation(staffCtx(t), createRevocationRequest(true))
	require.NoError(t, err)
	_, err = revocationServiceClient.GetRevocation(staffCtx(t), &revocationservicepb.GetRevocationRequest{Name: preview.GetName()})
	grpcrequire.Error(t, codes.NotFound, err)

	request := createRevocationRequest(false)
	before := time.Now()
	revocation, err := revocationServiceClient.CreateRevocation(staffCtx(t), request)
	require.NoError(t, err)
	require.WithinRange(t, revocation.GetCutoffTime().AsTime(), before.Add(-time.Second), time.Now().Add(time.Second))
	grpcrequire.Equal(t, &revocationpb.Revocation{
		Name: revocation.GetName(), CreateTime: revocation.GetCreateTime(), CutoffTime: revocation.GetCutoffTime(),
		Creator: staffRn.String(), Reason: "stolen phone", Issuer: "test", Subjects: []string{alice},
		ExpireTime: expireTime, Annotations: map[string]string{"test/count": "1"},
	}, revocation)
	got, err := revocationServiceClient.GetRevocation(staffCtx(t), &revocationservicepb.GetRevocationRequest{Name: revocation.GetName()})
	require.NoError(t, err)
	grpcrequire.Equal(t, revocation, got)
	replayed, err := revocationServiceClient.CreateRevocation(staffCtx(t), request)
	require.NoError(t, err)
	require.Equal(t, revocation.GetName(), replayed.GetName())

	require.Eventually(t, func() bool { return call(oldCtx) == codes.Unauthenticated }, 10*time.Second, 50*time.Millisecond)
	require.Equal(t, codes.OK, call(as(t, alice, time.Now().Add(time.Second), nil)), "issued since")
	require.Equal(t, codes.OK, call(bobCtx))
}

// A creation window ends the tokens naming what was created in it, but those left out, through storage and back.
func TestRevocationCreationWindow(t *testing.T) {
	t.Parallel()
	start := time.Now().Add(-time.Millisecond)
	// Users named by when they were made: no other test's are.
	newUser := func() string {
		return (&agentpb.UserRn{Organization: "windows", User: uuid.MustNewV7().String()}).String()
	}
	covered, spared := newUser(), newUser()
	issueTime := time.Now().Add(-time.Minute)
	createRevocationRequest := &revocationservicepb.CreateRevocationRequest{Revocation: &revocationpb.Revocation{
		Reason: "leaked", Issuer: "test", ExcludedSubjects: []string{spared},
		CreationWindow: &revocationpb.CreationWindow{Collection: "users", Interval: &interval.Interval{
			StartTime: timestamppb.New(start), EndTime: timestamppb.New(time.Now().Add(time.Second)),
		}},
	}}
	_, err := revocationServiceClient.CreateRevocation(staffCtx(t), createRevocationRequest)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return call(as(t, covered, issueTime, nil)) == codes.Unauthenticated }, 10*time.Second, 50*time.Millisecond)
	require.Equal(t, codes.OK, call(as(t, spared, issueTime, nil)))
}

// The one acting is the creator, not whom they act for.
func TestRevocationCreatorIsTheActor(t *testing.T) {
	t.Parallel()
	agent := staffRn.AgentRn("1").String()
	actingCtx := as(t, staffRn.String(), time.Now(), map[string]any{"act": map[string]any{"sub": agent}})
	createRevocationRequest := &revocationservicepb.CreateRevocationRequest{
		ValidateOnly: true, Revocation: &revocationpb.Revocation{Reason: "test", Issuer: "test", Subjects: []string{newSubject()}},
	}
	revocation, err := revocationServiceClient.CreateRevocation(actingCtx, createRevocationRequest)
	require.NoError(t, err)
	require.Equal(t, agent, revocation.GetCreator())
}

// What would end no token, or tokens not yet issued, is refused.
func TestCreateRevocationRefusals(t *testing.T) {
	t.Parallel()
	past, future := timestamppb.New(time.Now().Add(-time.Hour)), timestamppb.New(time.Now().Add(time.Hour))
	for name, revocation := range map[string]*revocationpb.Revocation{
		"no reason":                       {Issuer: "test", Subjects: []string{"users/1"}},
		"an issuer not configured":        {Reason: "r", Issuer: "tset", Subjects: []string{"users/1"}},
		"no subject":                      {Reason: "r", Issuer: "test"},
		"a wildcard inside a name":        {Reason: "r", Issuer: "test", Subjects: []string{"organizations/-/users/1"}},
		"a star inside a name":            {Reason: "r", Issuer: "test", Subjects: []string{"organizations/*"}},
		"a name ending in a slash":        {Reason: "r", Issuer: "test", Subjects: []string{"users/1/"}},
		"everyone left out":               {Reason: "r", Issuer: "test", Subjects: []string{"*"}, ExcludedSubjects: []string{"*"}},
		"a cut-off to come":               {Reason: "r", Issuer: "test", Subjects: []string{"users/1"}, CutoffTime: future},
		"already expired":                 {Reason: "r", Issuer: "test", Subjects: []string{"users/1"}, ExpireTime: past},
		"a window that ends as it starts": {Reason: "r", Issuer: "test", CreationWindow: &revocationpb.CreationWindow{Collection: "books", Interval: &interval.Interval{StartTime: past, EndTime: past}}},
	} {
		createRevocationRequest := &revocationservicepb.CreateRevocationRequest{Revocation: revocation}
		_, err := revocationServiceClient.CreateRevocation(staffCtx(t), createRevocationRequest)
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%s: %v", name, err)
	}
	_, err := revocationServiceClient.CreateRevocation(ctx, &revocationservicepb.CreateRevocationRequest{
		Revocation: &revocationpb.Revocation{Reason: "r", Issuer: "test", Subjects: []string{"users/1"}},
	})
	grpcrequire.Error(t, codes.Unauthenticated, err)
}

// Those in force name so many subjects at most. One naming few is taken however many they name, whoever it leaves out, a
// repeated request is answered as it was, and those that expired count no more. Not parallel: it fills what the others share.
func TestCreateRevocationSubjectLimit(t *testing.T) {
	users := func(count int) []string {
		organizationRn := &agentpb.OrganizationRn{Organization: uuid.MustNewV7().String()}
		names := make([]string, count)
		for index := range names {
			names[index] = organizationRn.UserRn(strconv.Itoa(index)).String()
		}
		return names
	}
	expireTime := time.Now().Add(4 * time.Second)
	newRequest := func(subjects, excludedSubjects []string, expireTime time.Time) *revocationservicepb.CreateRevocationRequest {
		return &revocationservicepb.CreateRevocationRequest{RequestId: uuid.MustNewV7().String(), Revocation: &revocationpb.Revocation{
			Reason: "test", Issuer: "test", Subjects: subjects, ExcludedSubjects: excludedSubjects, ExpireTime: timestamppb.New(expireTime),
		}}
	}
	create := func(request *revocationservicepb.CreateRevocationRequest) codes.Code {
		_, err := revocationServiceClient.CreateRevocation(staffCtx(t), request)
		return status.Code(err)
	}
	filling := newRequest(users(maxSubjects-10), nil, expireTime)
	require.Equal(t, codes.OK, create(filling))
	require.Equal(t, codes.FailedPrecondition, create(newRequest(users(101), nil, expireTime)))
	require.Equal(t, codes.OK, create(filling), "the same request again")
	require.Equal(t, codes.OK, create(newRequest(users(100), users(200), expireTime)))
	time.Sleep(time.Until(expireTime) + time.Second)
	require.Equal(t, codes.OK, create(newRequest(users(101), nil, time.Now().Add(time.Minute))))
}
