package authentication

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"buf.build/go/protovalidate"
	"google.golang.org/grpc/codes"

	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/routine"
)

const (
	// revocationReadTimeout covers every page of a changed list.
	revocationReadTimeout = time.Minute
	// revocationBackOffSeconds is how long a failed read waits before the next.
	revocationBackOffSeconds = 5
)

// Revocations is a copy of the revocations in force, read through a RevocationService. The interceptor holds one; a host
// holds another for the tokens it verifies itself (a sign-in link's), refreshing it before each check.
type Revocations struct {
	revocationServiceClient authenticationpb.RevocationServiceClient
	// issuerIDSet holds the configured issuers, nil in a host's copy, which has no configuration to tell.
	issuerIDSet map[string]struct{}
	// mutex is held while reading, so that concurrent refreshes read the whole once.
	mutex sync.Mutex
	copy  atomic.Pointer[revocationsCopy] // nil until first read
}

type revocationsCopy struct {
	fingerprint       string
	issuerIDToRevoked map[string]*revokedTokens
}

// revocationWatch is how the interceptor keeps its copy.
type revocationWatch struct {
	as              func(context.Context) context.Context
	refreshInterval time.Duration
	startupTimeout  time.Duration
}

// revokedTokens are the revocations of one issuer's tokens.
type revokedTokens struct {
	// subjectToCutoffTime holds the latest cut-off of each subject named, "*" included.
	subjectToCutoffTime map[string]time.Time
	windows             []*revokedWindow
	// excepting are the revocations leaving subjects out, each apart: another may cover what one leaves out.
	excepting []*exceptingRevocation
}

type exceptingRevocation struct {
	revoked     *revokedTokens
	excludedSet map[string]struct{}
}

type revokedWindow struct {
	collection                     string
	startTime, endTime, cutoffTime time.Time
}

// RevokeThrough names the RevocationService whose revocations end tokens early, read as the service account. Call it
// before serving: from then on tokens are UNAVAILABLE until WatchRevocations has read them, or given up waiting.
func (i *Interceptor) RevokeThrough(revocationServiceClient authenticationpb.RevocationServiceClient, account string) error {
	as, err := i.As(account)
	if err != nil {
		return err
	}
	i.tokens.revocations = NewRevocations(revocationServiceClient)
	i.tokens.revocations.issuerIDSet = map[string]struct{}{}
	for _, issuer := range i.tokens.issuers {
		i.tokens.revocations.issuerIDSet[issuer.config.GetId()] = struct{}{}
	}
	i.revocationWatch.as = as
	return nil
}

// WatchRevocations waits for the revocations to be read, then keeps reading them until stopped. A read that fails leaves
// the last copy in force and is tried again. When none succeeds within the startup timeout it returns all the same, and
// revoked tokens are taken until one does: whatever keeps them from being read must not keep every server from starting.
// Call it once the RevocationService is served.
func (i *Interceptor) WatchRevocations(ctx context.Context) (func(), error) {
	if i.tokens.revocations == nil {
		return nil, errors.New("watching revocations: no RevocationService to read them through")
	}
	if i.revocationWatch.refreshInterval <= 0 {
		return nil, fmt.Errorf("watching revocations: refresh interval %s is not positive", i.revocationWatch.refreshInterval)
	}
	refresh := func(ctx context.Context) error { return i.tokens.revocations.Refresh(i.revocationWatch.as(ctx)) }
	if i.revocationWatch.startupTimeout <= 0 {
		return nil, fmt.Errorf("watching revocations: startup timeout %s is not positive", i.revocationWatch.startupTimeout)
	}
	if err := i.awaitRevocations(ctx, refresh); err != nil {
		return nil, err
	}
	refreshRoutine := routine.New("authentication-revocations-refresh", refresh).
		WithTicker(i.revocationWatch.refreshInterval).WithTimeout(revocationReadTimeout).
		WithConstantBackOff(revocationBackOffSeconds).WithMetrics().Start(ctx)
	return refreshRoutine.Close, nil
}

// awaitRevocations reads the revocations, trying again until the startup timeout, then holds none in their place. It fails
// only when ctx is done.
func (i *Interceptor) awaitRevocations(ctx context.Context, refresh func(context.Context) error) error {
	startupCtx, cancel := context.WithTimeout(ctx, i.revocationWatch.startupTimeout)
	defer cancel()
	for {
		err := refresh(startupCtx)
		if err == nil {
			return nil
		}
		slog.WarnContext(ctx, "reading revocations at startup", "error", err)
		select {
		case <-startupCtx.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			slog.ErrorContext(ctx, "starting without the revocations: revoked tokens are taken until they are read", "error", err)
			i.tokens.revocations.copy.Store(&revocationsCopy{})
			return nil
		case <-time.After(revocationBackOffSeconds * time.Second):
		}
	}
}

// NewRevocations returns a copy to refresh before its first check.
func NewRevocations(revocationServiceClient authenticationpb.RevocationServiceClient) *Revocations {
	return &Revocations{revocationServiceClient: revocationServiceClient}
}

// Refresh brings the copy up to date, reading the revocations only if they changed. It replaces the copy whole, or
// leaves it as it is on any error. An invalid revocation is left out, and logged as an error.
func (r *Revocations) Refresh(ctx context.Context) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	readRevocationsRequest := &authenticationpb.ReadRevocationsRequest{}
	held := r.copy.Load()
	if held != nil {
		readRevocationsRequest.Fingerprint = held.fingerprint
	}
	refreshed := &revocationsCopy{issuerIDToRevoked: map[string]*revokedTokens{}}
	for {
		readRevocationsResponse, err := r.revocationServiceClient.ReadRevocations(ctx, readRevocationsRequest)
		if err != nil {
			return status.FromError(err, "reading revocations").Err()
		}
		if readRevocationsResponse.GetFingerprint() == "" {
			return status.Errorf(codes.Internal, "reading revocations: no fingerprint").Err()
		}
		if readRevocationsResponse.GetUnchanged() {
			if readRevocationsRequest.GetFingerprint() == "" || readRevocationsRequest.GetPageToken() != "" {
				return status.Errorf(codes.Internal, "reading revocations: unchanged, from no copy held").Err()
			}
			return nil
		}
		// The first page's: a change landing between two pages is then read again next time.
		if readRevocationsRequest.GetPageToken() == "" {
			refreshed.fingerprint = readRevocationsResponse.GetFingerprint()
		}
		for _, revocation := range readRevocationsResponse.GetRevocations() {
			if err := protovalidate.Validate(revocation); err != nil {
				// Skipped alone: refusing the list would keep every other revocation out.
				slog.ErrorContext(ctx, "revocation ends no token: it is invalid", "issuer", revocation.GetIssuer(), "error", err)
				continue
			}
			r.logIneffective(ctx, revocation)
			refreshed.add(revocation)
		}
		if readRevocationsResponse.GetNextPageToken() == "" {
			break
		}
		readRevocationsRequest.PageToken = readRevocationsResponse.GetNextPageToken()
	}
	r.copy.Store(refreshed)
	return nil
}

// Check refuses a token of the issuer that is revoked, as of the last refresh: UNAUTHENTICATED. Before the first, no one
// can tell: UNAVAILABLE.
func (r *Revocations) Check(issuerID, subject string, issueTime time.Time) error {
	held := r.copy.Load()
	if held == nil {
		return status.Errorf(codes.Unavailable, "revocations are not read yet").Err()
	}
	if revoked, ok := held.issuerIDToRevoked[issuerID]; ok && revoked.covers(subject, issueTime) {
		return status.Errorf(codes.Unauthenticated, "issuer %q: token is revoked", issuerID).Err()
	}
	return nil
}

// logIneffective logs what ends no token though the host asked for it. The rest of the list still applies.
func (r *Revocations) logIneffective(ctx context.Context, revocation *authenticationpb.Revocation) {
	if _, ok := r.issuerIDSet[revocation.GetIssuer()]; !ok && r.issuerIDSet != nil {
		slog.ErrorContext(ctx, "revocation ends no token: its issuer is not configured", "issuer", revocation.GetIssuer(), "cutoff_time", revocation.GetCutoffTime().AsTime())
	}
	for _, subject := range revocation.GetSubjects() {
		if subject != wildcardScope && !validScope(subject) {
			slog.ErrorContext(ctx, "revocation ends no token of a subject: a wildcard inside a name covers none", "issuer", revocation.GetIssuer(), "subject", subject, "cutoff_time", revocation.GetCutoffTime().AsTime())
		}
	}
	for _, subject := range revocation.GetExcludedSubjects() {
		if !validScope(subject) {
			slog.ErrorContext(ctx, "revocation leaves no subject out: a wildcard inside a name covers none", "issuer", revocation.GetIssuer(), "subject", subject, "cutoff_time", revocation.GetCutoffTime().AsTime())
		}
	}
}

func (c *revocationsCopy) add(revocation *authenticationpb.Revocation) {
	revoked, ok := c.issuerIDToRevoked[revocation.GetIssuer()]
	if !ok {
		revoked = newRevokedTokens()
		c.issuerIDToRevoked[revocation.GetIssuer()] = revoked
	}
	if len(revocation.GetExcludedSubjects()) > 0 {
		excepting := &exceptingRevocation{revoked: newRevokedTokens(), excludedSet: map[string]struct{}{}}
		for _, subject := range revocation.GetExcludedSubjects() {
			excepting.excludedSet[subject] = struct{}{}
		}
		revoked.excepting = append(revoked.excepting, excepting)
		revoked = excepting.revoked
	}
	revoked.add(revocation)
}

func newRevokedTokens() *revokedTokens {
	return &revokedTokens{subjectToCutoffTime: map[string]time.Time{}}
}

func (r *revokedTokens) add(revocation *authenticationpb.Revocation) {
	cutoffTime := revocation.GetCutoffTime().AsTime()
	for _, subject := range revocation.GetSubjects() {
		if cutoffTime.After(r.subjectToCutoffTime[subject]) {
			r.subjectToCutoffTime[subject] = cutoffTime
		}
	}
	if window := revocation.GetCreationWindow(); window != nil {
		r.windows = append(r.windows, &revokedWindow{
			collection: window.GetCollection(),
			startTime:  window.GetInterval().GetStartTime().AsTime(),
			endTime:    window.GetInterval().GetEndTime().AsTime(),
			cutoffTime: cutoffTime,
		})
	}
}

// covers reports whether a token issued to the subject at the time is revoked. One saying no issue time has the zero
// time, before every cut-off.
func (r *revokedTokens) covers(subject string, issueTime time.Time) bool {
	if issueTime.Before(r.subjectToCutoffTime[wildcardScope]) {
		return true
	}
	// The subject, then each name above it.
	for name, found := subject, true; found; name, found = parentName(name) {
		if issueTime.Before(r.subjectToCutoffTime[name]) {
			return true
		}
	}
	for _, window := range r.windows {
		if issueTime.Before(window.cutoffTime) && window.covers(subject) {
			return true
		}
	}
	for _, excepting := range r.excepting {
		if !excepting.excludes(subject) && excepting.revoked.covers(subject, issueTime) {
			return true
		}
	}
	return false
}

// excludes reports whether the revocation leaves the subject out, by its name or one above it.
func (e *exceptingRevocation) excludes(subject string) bool {
	for name, found := subject, true; found; name, found = parentName(name) {
		if _, ok := e.excludedSet[name]; ok {
			return true
		}
	}
	return false
}

func parentName(name string) (string, bool) {
	index := strings.LastIndex(name, "/")
	if index < 0 {
		return "", false
	}
	return name[:index], true
}

func (w *revokedWindow) covers(subject string) bool {
	segments := strings.Split(subject, "/")
	for index := 0; index+1 < len(segments); index += 2 {
		if segments[index] != w.collection {
			continue
		}
		createTime, ok := aip.ResourceIDCreateTime(segments[index+1])
		return ok && !createTime.Before(w.startTime) && createTime.Before(w.endTime)
	}
	return false
}
