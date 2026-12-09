package mockserver

import (
	"slices"
	"strings"

	"github.com/malonaz/core/go/mock"
)

// Matcher decides whether a request belongs to a Scope.
type Matcher func(request *Request) bool

// Scope holds one test's expectations on a server its parallel siblings share. It takes the
// requests its matcher picks out, tries its own expectations before the server-wide ones, and
// records what it took. Its expectations are asserted, and the scope removed, when the test ends.
type Scope struct {
	server             *Server
	match              Matcher
	calls              []*Call
	requests           []*Request
	unexpectedRequests []string
}

// Scope binds a scope to the test. A nil matcher takes every request: a test owning the server
// outright.
//
//	thirdParty.Scope(t, mockserver.Contains(accountID)).Expect().Post("/v1/charges").Return(charge)
func (s *Server) Scope(t mock.TB, match Matcher) *Scope {
	scope := &Scope{server: s, match: match}
	s.mutex.Lock()
	s.scopes = append(s.scopes, scope)
	s.mutex.Unlock()
	t.Cleanup(func() {
		s.mutex.Lock()
		defer s.mutex.Unlock()
		s.scopes = slices.DeleteFunc(s.scopes, func(other *Scope) bool { return other == scope })
		assertExpectations(t, "mock HTTP scope", scope.calls, scope.unexpectedRequests)
	})
	return scope
}

// Expect returns a recorder for declaring the scope's expectations.
func (s *Scope) Expect() *Recorder { return &Recorder{server: s.server, calls: &s.calls} }

// Requests returns a copy of every request the scope took, matched or not.
func (s *Scope) Requests() []*Request {
	s.server.mutex.Lock()
	defer s.server.mutex.Unlock()
	return slices.Clone(s.requests)
}

func (s *Scope) takes(request *Request) bool { return s.match == nil || s.match(request) }

// Contains takes the requests mentioning value in their path, query, headers or body: a test's
// account or merchant id, wherever its client puts it.
func Contains(value string) Matcher {
	contains := func(text string) bool { return strings.Contains(text, value) }
	valuesContain := func(keyToValues map[string][]string) bool {
		for _, values := range keyToValues {
			if slices.ContainsFunc(values, contains) {
				return true
			}
		}
		return false
	}
	return func(request *Request) bool {
		return contains(request.Path) || contains(string(request.Body)) ||
			valuesContain(request.Query) || valuesContain(request.Header)
	}
}
