// Package mock_service is a service for the rate limit sat to hold to limits: it echoes.
package mock_service

import (
	"context"

	"google.golang.org/grpc"

	pb "github.com/malonaz/core/genproto/test/mock/v1"
)

// Echo echoes its request back.
func (s *Service) Echo(_ context.Context, request *pb.EchoRequest) (*pb.EchoResponse, error) {
	return &pb.EchoResponse{Message: request.GetMessage(), Count: request.GetCount()}, nil
}

// EchoStream echoes its request back, once.
func (s *Service) EchoStream(request *pb.EchoRequest, stream grpc.ServerStreamingServer[pb.EchoResponse]) error {
	return stream.Send(&pb.EchoResponse{Message: request.GetMessage(), Count: request.GetCount()})
}
