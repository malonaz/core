package mockserver

import (
	"slices"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/malonaz/core/go/mock"
)

// Matcher decides whether a request belongs to a Scope.
type Matcher func(request *Request) bool

// Scope holds one test's expectations on a server its parallel siblings share. It takes the
// requests its matcher picks out, tries its own expectations before the server-wide ones, and
// records what it took. Its expectations are asserted, and the scope removed, when the test ends.
type Scope struct {
	server       *Server
	match        Matcher
	expectations expectations
}

// Scope binds a scope to the test. A nil matcher takes every request: a test owning the server
// outright, as a unit test does.
//
//	usermock.NewUserServiceMock(collaborators.Scope(t, mockserver.Prefix(organization))).
//		Expect().GetContact().Return(contact).Times(1)
func (s *Server) Scope(t mock.TB, match Matcher) *Scope {
	scope := &Scope{server: s, match: match}
	s.mutex.Lock()
	s.scopes = append(s.scopes, scope)
	s.mutex.Unlock()
	t.Cleanup(func() {
		t.Helper()
		s.mutex.Lock()
		defer s.mutex.Unlock()
		s.scopes = slices.DeleteFunc(s.scopes, func(other *Scope) bool { return other == scope })
		scope.expectations.assert(t, "mock gRPC scope")
	})
	return scope
}

// Expect returns a recorder for declaring the scope's expectations.
func (s *Scope) Expect() *Recorder { return &Recorder{server: s.server, expectations: &s.expectations} }

// Requests returns a copy of every request the scope took, matched or not.
func (s *Scope) Requests() []*Request {
	s.server.mutex.Lock()
	defer s.server.mutex.Unlock()
	return slices.Clone(s.expectations.requests)
}

func (s *Scope) takes(request *Request) bool { return s.match == nil || s.match(request) }

// Prefix takes the requests carrying a string that starts with prefix, in any field at any depth:
// a test's organization takes every request naming one of its resources.
func Prefix(prefix string) Matcher {
	return func(request *Request) bool { return hasPrefix(request.Message.ProtoReflect(), prefix) }
}

func hasPrefix(message protoreflect.Message, prefix string) bool {
	found := false
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch {
		case field.IsList():
			list := value.List()
			for index := 0; index < list.Len() && !found; index++ {
				found = valueHasPrefix(field, list.Get(index), prefix)
			}
		case field.IsMap():
			value.Map().Range(func(_ protoreflect.MapKey, mapValue protoreflect.Value) bool {
				found = valueHasPrefix(field.MapValue(), mapValue, prefix)
				return !found
			})
		default:
			found = valueHasPrefix(field, value, prefix)
		}
		return !found
	})
	return found
}

func valueHasPrefix(field protoreflect.FieldDescriptor, value protoreflect.Value, prefix string) bool {
	switch field.Kind() {
	case protoreflect.StringKind:
		return strings.HasPrefix(value.String(), prefix)
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return hasPrefix(value.Message(), prefix)
	}
	return false
}
