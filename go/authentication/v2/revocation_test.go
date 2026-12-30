package authentication_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lestrrat-go/jwx/v2/jwa"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/type/interval"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	"github.com/malonaz/core/go/aip"
	authentication "github.com/malonaz/core/go/authentication/v2"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

// revocationHost is the host's RevocationService, which can fail.
type revocationHost struct {
	mutex       sync.Mutex
	revocations []*authenticationpb.Revocation
	version     int
	err         error
	reads       int
	// failPage is the page token refused.
	failPage string
	// sent counts the revocations sent, over every page.
	sent int
}

// ReadRevocations sends a revocation a page.
func (h *revocationHost) ReadRevocations(_ context.Context, request *authenticationpb.ReadRevocationsRequest, _ ...grpc.CallOption) (*authenticationpb.ReadRevocationsResponse, error) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.reads++
	if h.err != nil {
		return nil, h.err
	}
	response := &authenticationpb.ReadRevocationsResponse{Fingerprint: fmt.Sprintf("fingerprint-%d", h.version)}
	if request.GetFingerprint() == response.GetFingerprint() {
		response.Unchanged = true
		return response, nil
	}
	index := 0
	if token := request.GetPageToken(); token != "" {
		if token == h.failPage {
			return nil, status.Errorf(codes.Unavailable, "down").Err()
		}
		var err error
		if index, err = strconv.Atoi(token); err != nil {
			return nil, err
		}
	}
	if index < len(h.revocations) {
		response.Revocations = h.revocations[index : index+1]
		h.sent++
	}
	if index+1 < len(h.revocations) {
		response.NextPageToken = strconv.Itoa(index + 1)
	}
	return response, nil
}

func (h *revocationHost) set(err error, revocations ...*authenticationpb.Revocation) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.revocations, h.err = revocations, err
	h.version++
}

func (h *revocationHost) readCount() int {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return h.reads
}

// revoking returns an interceptor reading the host's revocations, not watching them yet.
func revoking(t *testing.T, f *fixture, host *revocationHost) *authentication.Interceptor {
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
	window := func(startTime, endTime time.Time) *authenticationpb.Revocation {
		return &authenticationpb.Revocation{Issuer: "test", CutoffTime: timestamppb.New(cutoffTime), CreationWindow: &authenticationpb.CreationWindow{
			Collection: "books", Interval: &interval.Interval{StartTime: timestamppb.New(startTime), EndTime: timestamppb.New(endTime)},
		}}
	}
	named := func(issuer string, cutoffTime time.Time, subjects ...string) *authenticationpb.Revocation {
		return &authenticationpb.Revocation{Issuer: issuer, CutoffTime: timestamppb.New(cutoffTime), Subjects: subjects}
	}
	sparing := func(excludedSubjects ...string) *authenticationpb.Revocation {
		revocation := named("test", cutoffTime, "*")
		revocation.ExcludedSubjects = excludedSubjects
		return revocation
	}
	for _, tc := range []struct {
		name        string
		revocations []*authenticationpb.Revocation
		subject     string
		issueTime   time.Time
		want        codes.Code
	}{
		{"none", nil, "shelves/1", before, codes.OK},
		{"the subject, before the cut-off", []*authenticationpb.Revocation{named("test", cutoffTime, "shelves/1")}, "shelves/1", before, codes.Unauthenticated},
		{"the subject, at the cut-off", []*authenticationpb.Revocation{named("test", cutoffTime, "shelves/1")}, "shelves/1", since, codes.OK},
		{"a subject under it", []*authenticationpb.Revocation{named("test", cutoffTime, "shelves/1")}, "shelves/1/books/2", before, codes.Unauthenticated},
		{"a subject above it", []*authenticationpb.Revocation{named("test", cutoffTime, "shelves/1/books/2")}, "shelves/1", before, codes.OK},
		{"a subject sharing its characters", []*authenticationpb.Revocation{named("test", cutoffTime, "shelves/1")}, "shelves/12", before, codes.OK},
		{"every subject", []*authenticationpb.Revocation{named("test", cutoffTime, "*")}, "shelves/12", before, codes.Unauthenticated},
		{"every subject, since", []*authenticationpb.Revocation{named("test", cutoffTime, "*")}, "shelves/12", since, codes.OK},
		{"every subject but one", []*authenticationpb.Revocation{sparing("shelves/1")}, "shelves/12/books/1", before, codes.Unauthenticated},
		{"every subject but one, since", []*authenticationpb.Revocation{sparing("shelves/1")}, "shelves/12/books/1", since, codes.OK},
		{"the one left out", []*authenticationpb.Revocation{sparing("shelves/1")}, "shelves/1", before, codes.OK},
		{"under the one left out", []*authenticationpb.Revocation{sparing("shelves/1")}, "shelves/1/books/1", before, codes.OK},
		{"left out, covered by another", []*authenticationpb.Revocation{sparing("shelves/1"), named("test", cutoffTime, "shelves/1/books/1")}, "shelves/1/books/1", before, codes.Unauthenticated},
		{"another issuer", []*authenticationpb.Revocation{named("other", cutoffTime, "*")}, "shelves/1", before, codes.OK},
		{"the latest cut-off, listed first", []*authenticationpb.Revocation{named("test", cutoffTime, "shelves/1"), named("test", before.Add(-time.Hour), "shelves/1")}, "shelves/1", before, codes.Unauthenticated},
		{"created in the window", []*authenticationpb.Revocation{window(createTime, createTime.Add(time.Millisecond))}, "shelves/1/books/" + bookID + "/pages/3", before, codes.Unauthenticated},
		{"created in the window, issued since", []*authenticationpb.Revocation{window(createTime, createTime.Add(time.Millisecond))}, "shelves/1/books/" + bookID, since, codes.OK},
		{"created at the window's end", []*authenticationpb.Revocation{window(createTime.Add(-time.Hour), createTime)}, "shelves/1/books/" + bookID, before, codes.OK},
		{"another collection", []*authenticationpb.Revocation{window(createTime, createTime.Add(time.Millisecond))}, "shelves/" + bookID, before, codes.OK},
		{"an identifier telling no time", []*authenticationpb.Revocation{window(time.Unix(0, 0), time.Now().Add(time.Hour))}, "shelves/1/books/" + aip.NewDeterministicBase32ResourceID(uuid.MustNewV7(), "2"), before, codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := &revocationHost{revocations: tc.revocations}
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
	host := &revocationHost{revocations: []*authenticationpb.Revocation{{Issuer: "test", CutoffTime: timestamppb.Now(), Subjects: []string{"*"}}}}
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
	host := &revocationHost{revocations: []*authenticationpb.Revocation{{Issuer: "test", CutoffTime: timestamppb.Now(), Subjects: []string{"users/alice"}}}}
	interceptor := revoking(t, newFixture(t), host)
	watch(t, interceptor)
	token := sign(t, issuerSecret, jwa.HS256, map[string]any{"iss": "test", "aud": "test", "sub": "users/alice", "exp": time.Now().Add(time.Hour).Unix()})
	_, err := unary(t, interceptor, getBookMethod, bearer(token), getBookRequest)
	require.Equal(t, codes.Unauthenticated, code(err), "%v", err)
}

// Until the revocations are first read no token is taken, by bearer or cookie; a call without one is unaffected.
func TestRevocationsUnread(t *testing.T) {
	f := newFixture(t)
	interceptor := revoking(t, f, &revocationHost{})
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
		host := &revocationHost{}
		interceptor := revoking(t, newFixture(t), host)
		host.set(errors.New("down"))
		revocation := &authenticationpb.Revocation{Issuer: "test", CutoffTime: timestamppb.Now(), Subjects: []string{"users/alice"}}
		time.AfterFunc(20*time.Second, func() { host.set(nil, revocation) })
		start := time.Now()
		watch(t, interceptor)
		require.Equal(t, 20*time.Second, time.Since(start).Round(5*time.Second))
		_, err := unary(t, interceptor, getBookMethod, bearer(issued(t, "users/alice", start.Add(-time.Minute))), getBookRequest)
		require.Equal(t, codes.Unauthenticated, code(err), "%v", err)
	})
}

// When no read succeeds in time the binary starts all the same, taking tokens unchecked, and reads on until one does.
func TestRevocationsStartupTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		host := &revocationHost{}
		interceptor := revoking(t, newFixture(t), host)
		host.set(errors.New("down"))
		start := time.Now()
		token := issued(t, "users/alice", start.Add(-time.Minute))
		watch(t, interceptor)
		require.Equal(t, time.Minute, time.Since(start))
		_, err := unary(t, interceptor, getBookMethod, bearer(token), getBookRequest)
		require.NoError(t, err)

		host.set(nil, &authenticationpb.Revocation{Issuer: "test", CutoffTime: timestamppb.New(start), Subjects: []string{"users/alice"}})
		time.Sleep(2 * 5 * time.Second)
		_, err = unary(t, interceptor, getBookMethod, bearer(token), getBookRequest)
		require.Equal(t, codes.Unauthenticated, code(err), "read once the host answers: %v", err)
	})
}

// A binary stopped while it waits stops waiting.
func TestRevocationsStartupCanceled(t *testing.T) {
	interceptor := revoking(t, newFixture(t), &revocationHost{err: errors.New("down")})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := interceptor.WatchRevocations(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

// A revocation made later is read by itself. A read that fails keeps the last copy, and reading goes on until
// it succeeds.
func TestRevocationsRefresh(t *testing.T) {
	host := &revocationHost{}
	interceptor := revoking(t, newFixture(t), host)
	watch(t, interceptor)
	call := func(subject string) codes.Code {
		_, err := unary(t, interceptor, getBookMethod, bearer(issued(t, subject, time.Now().Add(-time.Minute))), getBookRequest)
		return code(err)
	}
	revoke := func(subject string) *authenticationpb.Revocation {
		return &authenticationpb.Revocation{Issuer: "test", CutoffTime: timestamppb.Now(), Subjects: []string{subject}}
	}
	require.Equal(t, codes.OK, call("users/alice"))

	host.set(nil, revoke("users/alice"))
	require.Eventually(t, func() bool { return call("users/alice") == codes.Unauthenticated }, 5*time.Second, 5*time.Millisecond)

	reads := host.readCount()
	host.set(errors.New("down"))
	require.Eventually(t, func() bool { return host.readCount() > reads }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, codes.Unauthenticated, call("users/alice"), "the last copy stays in force")
	require.Equal(t, codes.OK, call("users/bob"))

	host.set(nil, revoke("users/alice"), revoke("users/bob"))
	require.Eventually(t, func() bool { return call("users/bob") == codes.Unauthenticated }, 15*time.Second, 5*time.Millisecond, "reading goes on")
}

// The revocations are sent once, over as many pages as the host makes of them, and again only once they change. A page
// that fails leaves the copy whole.
func TestRevocationsPages(t *testing.T) {
	ctx := context.Background()
	revoke := func(subject string) *authenticationpb.Revocation {
		return &authenticationpb.Revocation{Issuer: "test", CutoffTime: timestamppb.Now(), Subjects: []string{subject}}
	}
	issueTime := time.Now().Add(-time.Minute)
	host := &revocationHost{revocations: []*authenticationpb.Revocation{revoke("users/1"), revoke("users/2"), revoke("users/3")}}
	revocations := authentication.NewRevocations(host)
	require.Equal(t, codes.Unavailable, code(revocations.Check("test", "users/1", issueTime)), "not read yet")
	for range 3 {
		require.NoError(t, revocations.Refresh(ctx))
	}
	require.Equal(t, 3, host.sent, "sent once")
	for _, subject := range []string{"users/1", "users/2", "users/3"} {
		require.Equal(t, codes.Unauthenticated, code(revocations.Check("test", subject, issueTime)), subject)
	}

	// The second page fails: the first is not kept either.
	host.set(nil, revoke("users/4"), revoke("users/5"))
	host.failPage = "1"
	require.Equal(t, codes.Unavailable, code(revocations.Refresh(ctx)))
	require.NoError(t, revocations.Check("test", "users/4", issueTime))
	require.Equal(t, codes.Unauthenticated, code(revocations.Check("test", "users/3", issueTime)))

	host.failPage = ""
	host.set(nil, revoke("users/4"))
	require.NoError(t, revocations.Refresh(ctx))
	require.Equal(t, codes.Unauthenticated, code(revocations.Check("test", "users/4", issueTime)))
	require.NoError(t, revocations.Check("test", "users/3", issueTime), "one left out covers no one")
}

// What ends no token though the host asked for it is logged, once per change of the list, and the rest still applies.
func TestIneffectiveRevocations(t *testing.T) {
	var logs bytes.Buffer
	defaultLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError})))
	t.Cleanup(func() { slog.SetDefault(defaultLogger) })

	cutoffTime := timestamppb.Now()
	host := &revocationHost{revocations: []*authenticationpb.Revocation{
		{Issuer: "test", CutoffTime: cutoffTime},
		{Issuer: "tset", CutoffTime: cutoffTime, Subjects: []string{"*"}},
		{Issuer: "test", CutoffTime: cutoffTime, Subjects: []string{"organizations/-/users/bob", "users/alice"}, ExcludedSubjects: []string{"organizations/-"}},
	}}
	interceptor := revoking(t, newFixture(t), host)
	watch(t, interceptor)
	reads := host.readCount()
	require.Eventually(t, func() bool { return host.readCount() > reads+2 }, 5*time.Second, 5*time.Millisecond)
	_, err := unary(t, interceptor, getBookMethod, bearer(issued(t, "users/alice", time.Now().Add(-time.Minute))), getBookRequest)
	require.Equal(t, codes.Unauthenticated, code(err), "the rest applies: %v", err)

	type line struct{ Msg, Issuer, Subject string }
	var got []line
	decoder := json.NewDecoder(&logs)
	for decoder.More() {
		var logged line
		require.NoError(t, decoder.Decode(&logged))
		got = append(got, logged)
	}
	require.Equal(t, []line{
		{Msg: "revocation ends no token: it is invalid", Issuer: "test"},
		{Msg: "revocation ends no token: its issuer is not configured", Issuer: "tset"},
		{Msg: "revocation ends no token of a subject: a wildcard inside a name covers none", Issuer: "test", Subject: "organizations/-/users/bob"},
		{Msg: "revocation leaves no subject out: a wildcard inside a name covers none", Issuer: "test", Subject: "organizations/-"},
	}, got)
}
