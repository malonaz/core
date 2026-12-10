// Package errorinfo builds and reads an API's refusals (AIP-193): statuses carrying a google.rpc.ErrorInfo whose
// domain names the API and whose reason is the external name ((malonaz.aip.v1.external)) of a value of its
// ErrorReason enum, which clients branch on and word.
package errorinfo

import (
	"fmt"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
)

// Domain is the refusals of one ErrorInfo domain (e.g. "library.example.com") with reasons from E. Several
// enums may share a domain, one Domain each.
type Domain[E aip.Enum] struct {
	name    string
	mapping *aip.EnumMapping[E]
}

// NewDomain returns the refusals of the domain name with reasons from E. It panics when a value of E has no
// external name, as aip.NewEnumMapping does: declare it at package level.
func NewDomain[E aip.Enum](name string) *Domain[E] {
	return &Domain[E]{name: name, mapping: aip.NewEnumMapping[E]()}
}

// Name is the domain's name, the ErrorInfo's `domain`.
func (d *Domain[E]) Name() string { return d.name }

// ErrorInfo is reason's ErrorInfo, for statuses built by hand (e.g. stored on a resource, without the DebugInfo
// status.Errorf attaches). It panics on a reason without an external name (UNSPECIFIED): only code passes one.
func (d *Domain[E]) ErrorInfo(reason E, metadata map[string]string) *errdetails.ErrorInfo {
	external, err := d.mapping.ToExternal(reason)
	if err != nil {
		panic(fmt.Sprintf("error reason %v of domain %s: %v", reason, d.name, err))
	}
	return &errdetails.ErrorInfo{Reason: external, Domain: d.name, Metadata: metadata}
}

// Errorf is a refusal for reason: clients word the reason and its metadata, never the message. It panics as
// ErrorInfo does.
func (d *Domain[E]) Errorf(code codes.Code, reason E, metadata map[string]string, format string, args ...any) *status.Error {
	return status.Errorf(code, format, args...).WithDetails(d.ErrorInfo(reason, metadata))
}

// Reason is the reason of err's first ErrorInfo of this domain naming a value of E, or the zero value when it
// carries none.
func (d *Domain[E]) Reason(err error) E {
	for errorInfo := range status.ErrorDetails[*errdetails.ErrorInfo](err) {
		if errorInfo.GetDomain() != d.name {
			continue
		}
		if reason, mappingErr := d.mapping.FromExternal(errorInfo.GetReason()); mappingErr == nil {
			return reason
		}
	}
	var zero E
	return zero
}

// Is reports whether err is a refusal for reason.
func (d *Domain[E]) Is(err error, reason E) bool {
	external, mappingErr := d.mapping.ToExternal(reason)
	if mappingErr != nil {
		return false
	}
	for errorInfo := range status.ErrorDetails[*errdetails.ErrorInfo](err) {
		if errorInfo.GetDomain() == d.name && errorInfo.GetReason() == external {
			return true
		}
	}
	return false
}
