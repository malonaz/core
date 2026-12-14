package workspace_gateway_service

import (
	"context"

	"google.golang.org/grpc/codes"

	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// FetchPage implements the interface.
func (s *Service) FetchPage(ctx context.Context, request *workspacegatewayservicepb.FetchPageRequest) (*workspacegatewayservicepb.FetchPageResponse, error) {
	if request.GetName() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "name must name the workspace to fetch in").Err()
	}
	session, err := s.openPodSession(ctx, request.GetName(), podSessionOpts{start: true, touch: true})
	if err != nil {
		return nil, err
	}
	defer session.close()

	fetchPageRequest := &workspaceservicepb.FetchPageRequest{
		Url:            request.GetUrl(),
		RenderMode:     request.GetRenderMode(),
		TimeoutSeconds: request.GetTimeoutSeconds(),
	}
	fetchPageResponse, err := session.client.FetchPage(ctx, fetchPageRequest)
	if err != nil {
		return nil, err
	}
	return &workspacegatewayservicepb.FetchPageResponse{
		Path:              fetchPageResponse.GetPath(),
		HtmlPath:          fetchPageResponse.GetHtmlPath(),
		FinalUrl:          fetchPageResponse.GetFinalUrl(),
		StatusCode:        fetchPageResponse.GetStatusCode(),
		ContentType:       fetchPageResponse.GetContentType(),
		Title:             fetchPageResponse.GetTitle(),
		Bytes:             fetchPageResponse.GetBytes(),
		Lines:             fetchPageResponse.GetLines(),
		Outline:           fetchPageResponse.GetOutline(),
		Content:           fetchPageResponse.GetContent(),
		Truncated:         fetchPageResponse.GetTruncated(),
		RenderedByBrowser: fetchPageResponse.GetRenderedByBrowser(),
	}, nil
}
