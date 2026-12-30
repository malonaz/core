package authentication_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lestrrat-go/jwx/v2/jwa"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/type/interval"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	revocationservicepb "github.com/malonaz/core/genproto/authentication/revocation/revocation_service/v1"
	revocationpb "github.com/malonaz/core/genproto/authentication/revocation/v1"
	"github.com/malonaz/core/go/aip"
	authentication "github.com/malonaz/core/go/authentication/v2"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

// fakeRevocationService lists the revocations it holds, one a page, as the filters Refresh writes ask. It can fail.
type fakeRevocationService struct {
	revocationservicepb.RevocationServiceClient
	mutex       sync.Mutex
	revocations []*revocationpb.Revocation
	err         error
	// failPage is the page token refused.
	failPage string
	// filters are those of each read's first page; sent counts the revocations sent, over every page.
	filters []string
	sent    int
	// delay is how long a page takes.
	delay time.Duration
}

func newFakeRevocationService(revocations ...*revocationpb.Revocation) *fakeRevocationService {
	f := &fakeRevocationService{}
	f.create(revocations...)
	return f
}

// create names and stamps the revocations, as the service does.
func (f *fakeRevocationService) create(revocations ...*revocationpb.Revocation) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	for _, revocation := range revocations {
		if revocation.GetCreateTime() == nil {
			revocation.CreateTime = timestamppb.Now()
		}
		revocation.Name = fmt.Sprintf("revocations/%d", len(f.revocations))
		f.revocations = append(f.revocations, revocation)
	}
}

func (f *fakeRevocationService) fail(err error, page string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.err, f.failPage = err, page
}

func (f *fakeRevocationService) reads() int {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return len(f.filters)
}

func (f *fakeRevocationService) ListRevocations(ctx context.Context, request *revocationservicepb.ListRevocationsRequest, _ ...grpc.CallOption) (*revocationservicepb.ListRevocationsResponse, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(f.delay):
	}
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if request.GetPageToken() == "" {
		f.filters = append(f.filters, request.GetFilter())
	}
	if f.err != nil && request.GetPageToken() == f.failPage {
		return nil, f.err
	}
	_, quoted, _ := strings.Cut(request.GetFilter(), `"`)
	filterTime, err := time.Parse(time.RFC3339Nano, strings.SplitN(quoted, `"`, 2)[0])
	if err != nil {
		return nil, err
	}
	var listed []*revocationpb.Revocation
	for _, revocation := range f.revocations {
		if strings.HasPrefix(request.GetFilter(), "create_time >= ") {
			if !revocation.GetCreateTime().AsTime().Before(filterTime) {
				listed = append(listed, revocation)
			}
		} else if revocation.GetExpireTime() == nil || revocation.GetExpireTime().AsTime().After(filterTime) {
			listed = append(listed, revocation)
		}
	}
	index := 0
	if token := request.GetPageToken(); token != "" {
		if index, err = strconv.Atoi(token); err != nil {
			return nil, err
		}
	}
	response := &revocationservicepb.ListRevocationsResponse{}
	if index < len(listed) {
		response.Revocations = listed[index : index+1]
		f.sent++
	}
	if index+1 < len(listed) {
		response.NextPageToken = strconv.Itoa(index + 1)
	}
	return response, nil
}

// revoking returns an interceptor reading the revocations, not watching them yet.
func revoking(t *testing.T, f *fixture, host *fakeRevocationService) *authentication.Interceptor {
	t.Helper()
	f.opts.RevocationRefreshInterval = 10 * time.Millisecond
	if f.opts.RevocationStartupTimeout == 0 {
		f.opts.RevocationStartupTimeout = time.Minute
	}
	interceptor := f.interceptor(t)
	require.NoError(t, interceptor.RevokeThrough(host, "worker"))
	return interceptor
}

func watch(t *testing.T, interceptor *authentication.Interceptor) {
	t.Helper()
	stop, err := interceptor.WatchRevocations(context.Background())
	require.NoError(t, err)
	t.Cleanup(stop)
}

// issued signs a token of the test issuer issued to the subject at a time.
func issued(t *testing.T, subject string, issueTime time.Time) string {
	t.Helper()
	return sign(t, issuerSecret, jwa.HS256, map[string]any{
		"iss": "test", "aud": "test", "sub": subject, "iat": issueTime.Unix(), "exp": time.Now().Add(time.Hour).Unix(),
	})
}

func TestRevocationCovers(t *testing.T) {
	cutoffTime := time.Now().Add(-time.Hour).Truncate(time.Second)
	before, since := cutoffTime.Add(-time.Second), cutoffTime
	bookID := aip.NewSystemGeneratedBase32ResourceID()
	createTime, ok := aip.ResourceIDCreateTime(bookID)
	require.True(t, ok)
	window := func(startTime, endTime time.Time) *revocationpb.Revocation {
		return &revocationpb.Revocation{Issuer: "test", CutoffTime: timestamppb.New(cutoffTime), CreationWindow: &revocationpb.CreationWindow{
			Collection: "books", Interval: &interval.Interval{StartTime: timestamppb.New(startTime), EndTime: timestamppb.New(endTime)},
		}}
	}
	named := func(issuer string, cutoffTime time.Time, subjects ...string) *revocationpb.Revocation {
		return &revocationpb.Revocation{Issuer: issuer, CutoffTime: timestamppb.New(cutoffTime), Subjects: subjects}
	}
	sparing := func(excludedSubjects ...string) *revocationpb.Revocation {
		revocation := named("test", cutoffTime, "*")
		revocation.ExcludedSubjects = excludedSubjects
		return revocation
	}
	for _, tc := range []struct {
		name        string
		revocations []*revocationpb.Revocation
		subject     string
		issueTime   time.Time
		want        codes.Code
	}{
		{"none", nil, "shelves/1", before, codes.OK},
		{"the subject, before the cut-off", []*revocationpb.Revocation{named("test", cutoffTime, "shelves/1")}, "shelves/1", before, codes.Unauthenticated},
		{"the subject, at the cut-off", []*revocationpb.Revocation{named("test", cutoffTime, "shelves/1")}, "shelves/1", since, codes.OK},
		{"a subject under it", []*revocationpb.Revocation{named("test", cutoffTime, "shelves/1")}, "shelves/1/books/2", before, codes.Unauthenticated},
		{"a subject above it", []*revocationpb.Revocation{named("test", cutoffTime, "shelves/1/books/2")}, "shelves/1", before, codes.OK},
		{"a subject sharing its characters", []*revocationpb.Revocation{named("test", cutoffTime, "shelves/1")}, "shelves/12", before, codes.OK},
		{"every subject", []*revocationpb.Revocation{named("test", cutoffTime, "*")}, "shelves/12", before, codes.Unauthenticated},
		{"every subject, since", []*revocationpb.Revocation{named("test", cutoffTime, "*")}, "shelves/12", since, codes.OK},
		{"every subject but one", []*revocationpb.Revocation{sparing("shelves/1")}, "shelves/12/books/1", before, codes.Unauthenticated},
		{"every subject but one, since", []*revocationpb.Revocation{sparing("shelves/1")}, "shelves/12/books/1", since, codes.OK},
		{"the one left out", []*revocationpb.Revocation{sparing("shelves/1")}, "shelves/1", before, codes.OK},
		{"under the one left out", []*revocationpb.Revocation{sparing("shelves/1")}, "shelves/1/books/1", before, codes.OK},
		{"left out, covered by another", []*revocationpb.Revocation{sparing("shelves/1"), named("test", cutoffTime, "shelves/1/books/1")}, "shelves/1/books/1", before, codes.Unauthenticated},
		{"another issuer", []*revocationpb.Revocation{named("other", cutoffTime, "*")}, "shelves/1", before, codes.OK},
		{"the latest cut-off, listed first", []*revocationpb.Revocation{named("test", cutoffTime, "shelves/1"), named("test", before.Add(-time.Hour), "shelves/1")}, "shelves/1", before, codes.Unauthenticated},
		{"created in the window", []*revocationpb.Revocation{window(createTime, createTime.Add(time.Millisecond))}, "shelves/1/books/" + bookID + "/pages/3", before, codes.Unauthenticated},
		{"created in the window, issued since", []*revocationpb.Revocation{window(createTime, createTime.Add(time.Millisecond))}, "shelves/1/books/" + bookID, since, codes.OK},
		{"created at the window's end", []*revocationpb.Revocation{window(createTime.Add(-time.Hour), createTime)}, "shelves/1/books/" + bookID, before, codes.OK},
		{"another collection", []*revocationpb.Revocation{window(createTime, createTime.Add(time.Millisecond))}, "shelves/" + bookID, before, codes.OK},
		{"an identifier telling no time", []*revocationpb.Revocation{window(time.Unix(0, 0), time.Now().Add(time.Hour))}, "shelves/1/books/" + aip.NewDeterministicBase32ResourceID(uuid.MustNewV7(), "2"), before, codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := newFakeRevocationService(tc.revocations...)
			interceptor := revoking(t, newFixture(t), host)
			watch(t, interceptor)
			_, err := unary(t, interceptor, getBookMethod, bearer(issued(t, tc.subject, tc.issueTime)), getBookRequest)
			require.Equal(t, tc.want, code(err), "%v", err)
			// A host's own copy answers alike.
			revocations := authentication.NewRevocations(host)
			require.NoError(t, revocations.Refresh(context.Background()))
			require.Equal(t, tc.want, code(revocations.Check("test", tc.subject, tc.issueTime)))
		})
	}
}

// A revoked cookie is no credential, as an expired one: public methods, signing in among them, stay reachable.
func TestRevokedCookie(t *testing.T) {
	host := newFakeRevocationService(&revocationpb.Revocation{Issuer: "test", CutoffTime: timestamppb.Now(), Subjects: []string{"*"}})
	interceptor := revoking(t, newFixture(t), host)
	watch(t, interceptor)
	token := issued(t, "users/alice", time.Now().Add(-time.Minute))
	seen, err := unary(t, interceptor, echoMethod, webCookie(token), nil)
	require.NoError(t, err)
	require.Nil(t, seen.session.GetPrincipal())
	_, err = unary(t, interceptor, getBookMethod, webCookie(token), getBookRequest)
	require.Equal(t, codes.Unauthenticated, code(err), "%v", err)
}

// A token naming no issue time cannot be shown to be newer than a cut-off.
func TestRevokedTokenWithoutIssueTime(t *testing.T) {
	host := newFakeRevocationService(&revocationpb.Revocation{Issuer: "test", CutoffTime: timestamppb.Now(), Subjects: []string{"users/alice"}})
	interceptor := revoking(t, newFixture(t), host)
	watch(t, interceptor)
	token := sign(t, issuerSecret, jwa.HS256, map[string]any{"iss": "test", "aud": "test", "sub": "users/alice", "exp": time.Now().Add(time.Hour).Unix()})
	_, err := unary(t, interceptor, getBookMethod, bearer(token), getBookRequest)
	require.Equal(t, codes.Unauthenticated, code(err), "%v", err)
}

// Until the revocations are first read no token is taken, by bearer or cookie; a call without one is unaffected.
func TestRevocationsUnread(t *testing.T) {
	f := newFixture(t)
	interceptor := revoking(t, f, newFakeRevocationService())
	token := f.token(t, nil)
	_, err := unary(t, interceptor, getBookMethod, bearer(token), getBookRequest)
	require.Equal(t, codes.Unavailable, code(err), "%v", err)
	_, err = unary(t, interceptor, echoMethod, webCookie(token), nil)
	require.Equal(t, codes.Unavailable, code(err), "%v", err)
	_, err = unary(t, interceptor, echoMethod, nil, nil)
	require.NoError(t, err)
	_, err = unary(t, interceptor, getBookMethod, apiKey("key-1"), getBookRequest)
	require.NoError(t, err)
}

// A read failing at startup is tried again before the binary starts.
func TestRevocationsStartupRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		host := newFakeRevocationService()
		interceptor := revoking(t, newFixture(t), host)
		host.fail(errors.New("down"), "")
		revocation := &revocationpb.Revocation{Issuer: "test", CutoffTime: timestamppb.Now(), Subjects: []string{"users/alice"}}
		// Between two attempts, which are 5 seconds apart.
		time.AfterFunc(17*time.Second, func() { host.create(revocation); host.fail(nil, "") })
		start := time.Now()
		watch(t, interceptor)
		require.Equal(t, 20*time.Second, time.Since(start))
		_, err := unary(t, interceptor, getBookMethod, bearer(issued(t, "users/alice", start.Add(-time.Minute))), getBookRequest)
		require.Equal(t, codes.Unauthenticated, code(err), "%v", err)
	})
}

// When no read succeeds in time the binary starts all the same, taking tokens unchecked, and reads on until one does.
func TestRevocationsStartupTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		host := newFakeRevocationService()
		interceptor := revoking(t, newFixture(t), host)
		host.fail(errors.New("down"), "")
		start := time.Now()
		token := issued(t, "users/alice", start.Add(-time.Minute))
		watch(t, interceptor)
		require.Equal(t, time.Minute, time.Since(start))
		_, err := unary(t, interceptor, getBookMethod, bearer(token), getBookRequest)
		require.NoError(t, err)

		host.create(&revocationpb.Revocation{Issuer: "test", CutoffTime: timestamppb.New(start), Subjects: []string{"users/alice"}})
		host.fail(nil, "")
		time.Sleep(2 * 5 * time.Second)
		_, err = unary(t, interceptor, getBookMethod, bearer(token), getBookRequest)
		require.Equal(t, codes.Unauthenticated, code(err), "read once the host answers: %v", err)
	})
}

// A binary stopped while it waits stops waiting.
func TestRevocationsStartupCanceled(t *testing.T) {
	interceptor := revoking(t, newFixture(t), failingRevocationService())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := interceptor.WatchRevocations(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

// A revocation made later is read by itself. A read that fails keeps the copy, and reading goes on until it succeeds.
func TestRevocationsRefresh(t *testing.T) {
	host := newFakeRevocationService()
	interceptor := revoking(t, newFixture(t), host)
	watch(t, interceptor)
	call := func(subject string) codes.Code {
		_, err := unary(t, interceptor, getBookMethod, bearer(issued(t, subject, time.Now().Add(-time.Minute))), getBookRequest)
		return code(err)
	}
	require.Equal(t, codes.OK, call("users/alice"))

	host.create(revokeNow("users/alice"))
	require.Eventually(t, func() bool { return call("users/alice") == codes.Unauthenticated }, 5*time.Second, 5*time.Millisecond)

	reads := host.reads()
	host.fail(errors.New("down"), "")
	host.create(revokeNow("users/bob"))
	require.Eventually(t, func() bool { return host.reads() > reads }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, codes.Unauthenticated, call("users/alice"), "the copy stays in force")
	require.Equal(t, codes.OK, call("users/bob"))

	host.fail(nil, "")
	require.Eventually(t, func() bool { return call("users/bob") == codes.Unauthenticated }, 15*time.Second, 5*time.Millisecond, "reading goes on")
}

// Every revocation is read once, then only those made since, a few minutes over: one committed late is not missed. Each
// hour all are read again, and those that expired are dropped.
func TestRevocationsReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		start := time.Now()
		issueTime := start.Add(-time.Hour)
		expiring := revokeNow("users/expiring")
		expiring.ExpireTime = timestamppb.New(start.Add(30 * time.Minute))
		host := newFakeRevocationService(revokeNow("users/1"), revokeNow("users/2"), expiring)
		revocations := authentication.NewRevocations(host)
		check := func(subject string) codes.Code { return code(revocations.Check("test", subject, issueTime)) }
		require.Equal(t, codes.Unavailable, check("users/1"), "not read yet")
		require.NoError(t, revocations.Refresh(ctx))
		require.Equal(t, 3, host.sent)
		require.Equal(t, []codes.Code{codes.Unauthenticated, codes.Unauthenticated, codes.Unauthenticated}, []codes.Code{check("users/1"), check("users/2"), check("users/expiring")})

		time.Sleep(10 * time.Minute)
		require.NoError(t, revocations.Refresh(ctx))
		time.Sleep(10 * time.Minute)
		require.NoError(t, revocations.Refresh(ctx))
		require.Equal(t, 6, host.sent, "the first read's look back alone sends them again")

		// Stamped before the last read, committed after it.
		late := revokeNow("users/late")
		late.CreateTime = timestamppb.New(time.Now().Add(-4 * time.Minute))
		host.create(late)
		time.Sleep(30 * time.Second)
		require.NoError(t, revocations.Refresh(ctx))
		require.Equal(t, codes.Unauthenticated, check("users/late"))
		require.Equal(t, codes.Unauthenticated, check("users/expiring"), "held until the next full read, though no token it covers is left")

		time.Sleep(time.Hour)
		require.NoError(t, revocations.Refresh(ctx))
		require.Equal(t, []codes.Code{codes.Unauthenticated, codes.Unauthenticated, codes.OK}, []codes.Code{check("users/1"), check("users/late"), check("users/expiring")})
		filter := func(format string, sinceStart time.Duration) string {
			return fmt.Sprintf(format, start.Add(sinceStart).UTC().Format(time.RFC3339Nano))
		}
		const all, since = "expire_time > %q OR NOT expire_time:*", "create_time >= %q"
		require.Equal(t, []string{
			filter(all, 0),
			filter(since, -5*time.Minute),
			filter(since, 5*time.Minute),
			filter(since, 15*time.Minute),
			filter(all, 80*time.Minute+30*time.Second),
		}, host.filters)
	})
}

// A page that fails leaves the copy whole: nothing of the pages before is kept.
func TestRevocationsPageFails(t *testing.T) {
	ctx := context.Background()
	host := newFakeRevocationService(revokeNow("users/1"))
	revocations := authentication.NewRevocations(host)
	require.NoError(t, revocations.Refresh(ctx))
	host.create(revokeNow("users/2"), revokeNow("users/3"))
	host.fail(status.Errorf(codes.Unavailable, "down").Err(), "2")
	require.Equal(t, codes.Unavailable, code(revocations.Refresh(ctx)))
	issueTime := time.Now().Add(-time.Minute)
	check := func(subject string) codes.Code { return code(revocations.Check("test", subject, issueTime)) }
	require.Equal(t, []codes.Code{codes.Unauthenticated, codes.OK, codes.OK}, []codes.Code{check("users/1"), check("users/2"), check("users/3")})
	host.fail(nil, "")
	require.NoError(t, revocations.Refresh(ctx))
	require.Equal(t, []codes.Code{codes.Unauthenticated, codes.Unauthenticated, codes.Unauthenticated}, []codes.Code{check("users/1"), check("users/2"), check("users/3")})
}

// A read outlives a caller that stops waiting, so that one longer than any caller waits still ends; callers asking
// meanwhile share the next, never one begun before they asked.
func TestRevocationsSlowRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		host := newFakeRevocationService(revokeNow("users/1"))
		host.delay = 5 * time.Second
		revocations := authentication.NewRevocations(host)
		issueTime := time.Now().Add(-time.Minute)
		check := func(subject string) codes.Code { return code(revocations.Check("test", subject, issueTime)) }
		hurried := func() codes.Code {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			return code(revocations.Refresh(ctx))
		}
		require.Equal(t, codes.DeadlineExceeded, hurried())
		require.Equal(t, codes.Unavailable, check("users/1"))
		time.Sleep(4 * time.Second)
		require.Equal(t, codes.Unauthenticated, check("users/1"), "the read went on")

		// Two ask while a read begun before is under way: they wait for one more, together.
		reads := host.reads()
		require.Equal(t, codes.DeadlineExceeded, hurried())
		host.create(revokeNow("users/2"))
		start := time.Now()
		var waitGroup sync.WaitGroup
		for range 2 {
			waitGroup.Go(func() { assert.NoError(t, revocations.Refresh(context.Background())) })
		}
		waitGroup.Wait()
		// Two pages each, now: what is left of the read under way, then theirs.
		require.Equal(t, 8*time.Second+10*time.Second, time.Since(start))
		require.Equal(t, codes.Unauthenticated, check("users/2"))
		require.Equal(t, 2, host.reads()-reads)
	})
}

func revokeNow(subject string) *revocationpb.Revocation {
	return &revocationpb.Revocation{Issuer: "test", CutoffTime: timestamppb.Now(), Subjects: []string{subject}}
}

func failingRevocationService() *fakeRevocationService {
	f := newFakeRevocationService()
	f.fail(errors.New("down"), "")
	return f
}
