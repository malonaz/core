package pbreflection

import (
	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/malonaz/core/go/pbutil"
)

// operationFullName is the response type of a long-running method (AIP-151).
const operationFullName = protoreflect.FullName("google.longrunning.Operation")

// OperationResponse returns the message a long-running method's operation resolves to, named by its
// `google.longrunning.operation_info` annotation, relative to the method's package unless qualified.
// It reports false for a method that is not long-running or does not name a response this schema has.
func (s *Schema) OperationResponse(method protoreflect.MethodDescriptor) (protoreflect.MessageDescriptor, bool) {
	if method.Output().FullName() != operationFullName {
		return nil, false
	}
	operationInfo, err := pbutil.GetExtension[*longrunningpb.OperationInfo](method.Options(), longrunningpb.E_OperationInfo)
	if err != nil || operationInfo.GetResponseType() == "" {
		return nil, false
	}
	for _, name := range []protoreflect.FullName{
		method.ParentFile().Package().Append(protoreflect.Name(operationInfo.GetResponseType())),
		protoreflect.FullName(operationInfo.GetResponseType()),
	} {
		if descriptor, err := s.FindDescriptorByName(name); err == nil {
			if message, ok := descriptor.(protoreflect.MessageDescriptor); ok {
				return message, true
			}
		}
	}
	return nil, false
}
