package pbreflection

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/malonaz/core/go/grpc/status"
)

// TestMethodInvoker calls every kind of method of a server that answers a server stream twice and
// refuses more than one request.
func TestMethodInvoker(t *testing.T) {
	method := func(name string, clientStreaming, serverStreaming bool) *descriptorpb.MethodDescriptorProto {
		return &descriptorpb.MethodDescriptorProto{
			Name:            proto.String(name),
			InputType:       proto.String(".google.protobuf.StringValue"),
			OutputType:      proto.String(".google.protobuf.StringValue"),
			ClientStreaming: proto.Bool(clientStreaming),
			ServerStreaming: proto.Bool(serverStreaming),
		}
	}
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:       proto.String("echo.proto"),
		Package:    proto.String("echo"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"google/protobuf/wrappers.proto"},
		Service: []*descriptorpb.ServiceDescriptorProto{{
			Name: proto.String("Echo"),
			Method: []*descriptorpb.MethodDescriptorProto{
				method("Unary", false, false),
				method("ServerStream", false, true),
				method("ClientStream", true, false),
				method("BidiStream", true, true),
			},
		}},
	}, protoregistry.GlobalFiles)
	require.NoError(t, err)
	methods := file.Services().Get(0).Methods()

	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		request := &wrapperspb.StringValue{}
		if err := stream.RecvMsg(request); err != nil {
			return err
		}
		if err := stream.RecvMsg(&wrapperspb.StringValue{}); !errors.Is(err, io.EOF) {
			return status.Errorf(codes.InvalidArgument, "expected one request, then the end of the stream: %v", err).Err()
		}
		fullMethod, _ := grpc.MethodFromServerStream(stream)
		responseCount := 1
		if methodDescriptor := methods.ByName(protoreflect.Name(fullMethod[len("/echo.Echo/"):])); methodDescriptor.IsStreamingServer() {
			responseCount = 2
		}
		for i := range responseCount {
			if err := stream.SendMsg(wrapperspb.String(fmt.Sprintf("%s %d", request.GetValue(), i))); err != nil {
				return err
			}
		}
		return nil
	}))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	invoker := NewMethodInvoker(conn)

	value := func(response proto.Message) string {
		message := response.ProtoReflect()
		return message.Get(message.Descriptor().Fields().ByName("value")).String()
	}
	ctx := context.Background()
	response, err := invoker.Invoke(ctx, methods.ByName("Unary"), wrapperspb.String("Unary"))
	require.NoError(t, err)
	require.Equal(t, "Unary 0", value(response))

	for _, testCase := range []struct {
		method protoreflect.Name
		want   []string
	}{
		{method: "ServerStream", want: []string{"ServerStream 0", "ServerStream 1"}},
		{method: "ClientStream", want: []string{"ClientStream 0"}},
		{method: "BidiStream", want: []string{"BidiStream 0", "BidiStream 1"}},
	} {
		var got []string
		request := wrapperspb.String(string(testCase.method))
		err := invoker.InvokeStream(ctx, methods.ByName(testCase.method), request, func(response proto.Message) error {
			got = append(got, value(response))
			return nil
		})
		require.NoError(t, err, testCase.method)
		require.Equal(t, testCase.want, got, testCase.method)
	}
}
