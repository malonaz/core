package authentication

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"

	revocationservicepb "github.com/malonaz/core/genproto/authentication/revocation/revocation_service/v1"
	revocationpb "github.com/malonaz/core/genproto/authentication/revocation/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/routine"
)

const (
	// revocationReadTimeout covers every page, whoever still waits.
	revocationReadTimeout = time.Minute
	// revocationBackOffSeconds is how long a failed read waits before the next.
	revocationBackOffSeconds = 5
	// revocationReadOverlap is how far before the last read the next one looks: a revocation is stamped before it is
	// committed, by a server whose clock may differ.
	revocationReadOverlap = 5 * time.Minute
	// revocationReloadInterval is how often every revocation is read again: what expired is dropped, and one a read
	// somehow missed is found.
	revocationReloadInterval = time.Hour
)

// Revocations is a copy of the revocations in force, read through a RevocationService. The interceptor holds one; a host
// holds another for the tokens it verifies itself (a sign-in link's), refreshing it before each check.
type Revocations struct {
	revocationServiceClient revocationservicepb.RevocationServiceClient
	// readMutex guards reading, the read under way, if any.
	readMutex sync.Mutex
	reading   *revocationsRead
	// copyMutex guards the copy, nil until first read.
	copyMutex sync.RWMutex
	copy      *revocationsCopy
}

// revocationsRead is a read every refresh asked for before it began shares.
type revocationsRead struct {
	startTime time.Time
	done      chan struct{}
	err       error // set before done is closed
}

type revocationsCopy struct {
	nameSet           map[string]struct{}
	issuerIDToRevoked map[string]*revokedTokens
	// readTime is when the last read began, fullReadTime the last of every revocation.
	readTime, fullReadTime time.Time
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
func (i *Interceptor) RevokeThrough(revocationServiceClient revocationservicepb.RevocationServiceClient, account string) error {
	as, err := i.As(account)
	if err != nil {
		return err
	}
	i.tokens.revocations = NewRevocations(revocationServiceClient)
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
			i.tokens.revocations.replace(newRevocationsCopy(time.Time{}))
			return nil
		case <-time.After(revocationBackOffSeconds * time.Second):
		}
	}
}

// NewRevocations returns a copy to refresh before its first check.
func NewRevocations(revocationServiceClient revocationservicepb.RevocationServiceClient) *Revocations {
	return &Revocations{revocationServiceClient: revocationServiceClient}
}

// Refresh adds the revocations made since the last read to the copy: they never change, so the others stand. Now and
// then it reads them all again, dropping those that expired. On any error the copy stays as it is. A caller that stops
// waiting leaves the read to finish: a long one would never end if each caller gave it up.
func (r *Revocations) Refresh(ctx context.Context) error {
	askTime := time.Now()
	for {
		read := r.joinRead(ctx)
		select {
		case <-ctx.Done():
			return status.FromError(ctx.Err(), "waiting for the revocations").Err()
		case <-read.done:
		}
		// One begun before may have missed what the caller asks to see.
		if !read.startTime.Before(askTime) {
			return read.err
		}
	}
}

// joinRead returns the read under way, beginning one when there is none.
func (r *Revocations) joinRead(ctx context.Context) *revocationsRead {
	r.readMutex.Lock()
	defer r.readMutex.Unlock()
	if r.reading != nil {
		return r.reading
	}
	read := &revocationsRead{startTime: time.Now(), done: make(chan struct{})}
	r.reading = read
	go func() {
		readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), revocationReadTimeout)
		defer cancel()
		read.err = r.read(readCtx, read.startTime)
		r.readMutex.Lock()
		defer r.readMutex.Unlock()
		r.reading = nil
		close(read.done)
	}()
	return read
}

func (r *Revocations) read(ctx context.Context, now time.Time) error {
	// Reads alone write the copy, one at a time, so none changes it meanwhile.
	held := r.copy
	full := held == nil || now.Sub(held.fullReadTime) >= revocationReloadInterval
	listRevocationsRequest := &revocationservicepb.ListRevocationsRequest{OrderBy: "create_time"}
	if full {
		listRevocationsRequest.Filter = fmt.Sprintf("expire_time > %q OR NOT expire_time:*", formatFilterTime(now))
	} else {
		listRevocationsRequest.Filter = fmt.Sprintf("create_time >= %q", formatFilterTime(held.readTime.Add(-revocationReadOverlap)))
	}
	revocations, err := aip.Paginate[*revocationpb.Revocation](ctx, listRevocationsRequest, r.revocationServiceClient.ListRevocations)
	if err != nil {
		return status.FromError(err, "listing revocations").Err()
	}
	if full {
		held = newRevocationsCopy(now)
		for _, revocation := range revocations {
			held.add(revocation)
		}
		r.replace(held)
		return nil
	}
	r.copyMutex.Lock()
	defer r.copyMutex.Unlock()
	for _, revocation := range revocations {
		held.add(revocation)
	}
	held.readTime = now
	return nil
}

func (r *Revocations) replace(copy *revocationsCopy) {
	r.copyMutex.Lock()
	defer r.copyMutex.Unlock()
	r.copy = copy
}

func formatFilterTime(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// Check refuses a token of the issuer that is revoked, as of the last refresh: UNAUTHENTICATED. Before the first, no one
// can tell: UNAVAILABLE.
func (r *Revocations) Check(issuerID, subject string, issueTime time.Time) error {
	r.copyMutex.RLock()
	defer r.copyMutex.RUnlock()
	if r.copy == nil {
		return status.Errorf(codes.Unavailable, "revocations are not read yet").Err()
	}
	if revoked, ok := r.copy.issuerIDToRevoked[issuerID]; ok && revoked.covers(subject, issueTime) {
		return status.Errorf(codes.Unauthenticated, "issuer %q: token is revoked", issuerID).Err()
	}
	return nil
}

func newRevocationsCopy(readTime time.Time) *revocationsCopy {
	return &revocationsCopy{
		nameSet:           map[string]struct{}{},
		issuerIDToRevoked: map[string]*revokedTokens{},
		readTime:          readTime,
		fullReadTime:      readTime,
	}
}

func (c *revocationsCopy) add(revocation *revocationpb.Revocation) {
	if _, ok := c.nameSet[revocation.GetName()]; ok {
		return
	}
	c.nameSet[revocation.GetName()] = struct{}{}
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

func (r *revokedTokens) add(revocation *revocationpb.Revocation) {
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
