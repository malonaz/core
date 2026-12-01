package pbreflection

import (
	"fmt"
	"slices"
	"sync"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

// Field numbers of descriptor.proto that source paths and the serialized set are made of.
const (
	fileDescriptorSetFile          = 1
	fileDescriptorProtoName        = 1
	fileDescriptorProtoMessageType = 4
	fileDescriptorProtoEnumType    = 5
	fileDescriptorProtoService     = 6
	fileDescriptorProtoExtension   = 7
	fileDescriptorProtoSourceInfo  = 9
	descriptorProtoField           = 2
	descriptorProtoNestedType      = 3
	descriptorProtoEnumType        = 4
	descriptorProtoExtension       = 6
	descriptorProtoOneofDecl       = 8
	enumDescriptorProtoValue       = 2
	serviceDescriptorProtoMethod   = 2
)

// sourceInfo serves the comments of a serialized FileDescriptorSet, parsing a file's source info
// the first time one of its descriptors is looked up.
type sourceInfo struct {
	pathToFile map[string][]byte

	mutex           sync.Mutex
	pathToLocations map[string]map[string]*descriptorpb.SourceCodeInfo_Location
}

func newSourceInfo(fileDescriptorSet []byte) (*sourceInfo, error) {
	pathToFile := map[string][]byte{}
	for b := fileDescriptorSet; len(b) > 0; {
		number, wireType, value, n := consumeField(b)
		if n < 0 {
			return nil, fmt.Errorf("parsing file descriptor set: %w", protowire.ParseError(n))
		}
		b = b[n:]
		if number != fileDescriptorSetFile || wireType != protowire.BytesType {
			continue
		}
		name, err := fieldBytes(value, fileDescriptorProtoName)
		if err != nil {
			return nil, err
		}
		pathToFile[string(name)] = value
	}
	return &sourceInfo{
		pathToFile:      pathToFile,
		pathToLocations: map[string]map[string]*descriptorpb.SourceCodeInfo_Location{},
	}, nil
}

func (s *sourceInfo) location(descriptor protoreflect.Descriptor) protoreflect.SourceLocation {
	location := s.locations(descriptor.ParentFile().Path())[pathKey(sourcePath(descriptor))]
	return protoreflect.SourceLocation{
		LeadingComments:  location.GetLeadingComments(),
		TrailingComments: location.GetTrailingComments(),
	}
}

// locations returns the file's commented locations by path key; none for a file it cannot parse.
func (s *sourceInfo) locations(filePath string) map[string]*descriptorpb.SourceCodeInfo_Location {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if locations, ok := s.pathToLocations[filePath]; ok {
		return locations
	}
	locations := map[string]*descriptorpb.SourceCodeInfo_Location{}
	s.pathToLocations[filePath] = locations
	sourceCodeInfoBytes, err := fieldBytes(s.pathToFile[filePath], fileDescriptorProtoSourceInfo)
	if err != nil {
		return locations
	}
	sourceCodeInfo := &descriptorpb.SourceCodeInfo{}
	if err := proto.Unmarshal(sourceCodeInfoBytes, sourceCodeInfo); err != nil {
		return locations
	}
	for _, location := range sourceCodeInfo.GetLocation() {
		if location.GetLeadingComments() != "" || location.GetTrailingComments() != "" {
			locations[pathKey(location.GetPath())] = location
		}
	}
	return locations
}

// sourcePath returns the descriptor's path in its FileDescriptorProto, as source locations key it.
func sourcePath(descriptor protoreflect.Descriptor) []int32 {
	var path []int32
	for ; descriptor != nil; descriptor = descriptor.Parent() {
		_, inFile := descriptor.Parent().(protoreflect.FileDescriptor)
		var number int32
		switch descriptor := descriptor.(type) {
		case protoreflect.FileDescriptor:
			slices.Reverse(path)
			return path
		case protoreflect.MessageDescriptor:
			number = pick(inFile, fileDescriptorProtoMessageType, descriptorProtoNestedType)
		case protoreflect.EnumDescriptor:
			number = pick(inFile, fileDescriptorProtoEnumType, descriptorProtoEnumType)
		case protoreflect.FieldDescriptor:
			number = descriptorProtoField
			if descriptor.IsExtension() {
				number = pick(inFile, fileDescriptorProtoExtension, descriptorProtoExtension)
			}
		case protoreflect.OneofDescriptor:
			number = descriptorProtoOneofDecl
		case protoreflect.EnumValueDescriptor:
			number = enumDescriptorProtoValue
		case protoreflect.ServiceDescriptor:
			number = fileDescriptorProtoService
		case protoreflect.MethodDescriptor:
			number = serviceDescriptorProtoMethod
		}
		// Built backwards, reversed once the file is reached.
		path = append(path, int32(descriptor.Index()), number)
	}
	return nil
}

func pick(inFile bool, fileNumber, messageNumber int32) int32 {
	if inFile {
		return fileNumber
	}
	return messageNumber
}

func pathKey(path []int32) string {
	var key []byte
	for _, element := range path {
		key = protowire.AppendVarint(key, uint64(element))
	}
	return string(key)
}

// fieldBytes returns the value of the message's last bytes field with the given number.
func fieldBytes(message []byte, fieldNumber protowire.Number) ([]byte, error) {
	var found []byte
	for len(message) > 0 {
		number, wireType, value, n := consumeField(message)
		if n < 0 {
			return nil, fmt.Errorf("parsing field %d: %w", fieldNumber, protowire.ParseError(n))
		}
		message = message[n:]
		if number == fieldNumber && wireType == protowire.BytesType {
			found = value
		}
	}
	return found, nil
}

// consumeField consumes one field, returning a bytes field's value without its length prefix.
func consumeField(b []byte) (protowire.Number, protowire.Type, []byte, int) {
	number, wireType, tagLength := protowire.ConsumeTag(b)
	if tagLength < 0 {
		return 0, 0, nil, tagLength
	}
	valueLength := protowire.ConsumeFieldValue(number, wireType, b[tagLength:])
	if valueLength < 0 {
		return 0, 0, nil, valueLength
	}
	value := b[tagLength : tagLength+valueLength]
	if wireType == protowire.BytesType {
		value, _ = protowire.ConsumeBytes(value)
	}
	return number, wireType, value, tagLength + valueLength
}
