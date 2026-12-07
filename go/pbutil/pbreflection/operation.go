package pbreflection

import (
	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/malonaz/core/go/pbutil"
)

// operationFullName is the response type of a long-running method (AIP-151).
const operationFullName = protoreflect.FullName("google.longrunning.Operation")

// LongRunning reports whether a method is long-running (AIP-151): it returns an operation and declares
// `google.longrunning.operation_info`. The Operations service's own methods return one but declare none.
func LongRunning(method protoreflect.MethodDescriptor) bool {
	return method.Output().FullName() == operationFullName && proto.HasExtension(method.Options(), longrunningpb.E_OperationInfo)
}

// OperationResponse returns the message a long-running method's operation resolves to, named by its
// `google.longrunning.operation_info` annotation, relative to the method's package unless qualified.
// It reports false for a method that is not long-running or does not name a response this schema has.
func (s *Schema) OperationResponse(method protoreflect.MethodDescriptor) (protoreflect.MessageDescriptor, bool) {
	if !LongRunning(method) {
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
