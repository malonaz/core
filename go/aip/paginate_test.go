package aip

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	libraryservicepb "github.com/malonaz/core/genproto/test/library/library_service/v1"
	librarypb "github.com/malonaz/core/genproto/test/library/v1"
)

// TestPaginate_InProcessHandler pages a List handler called in-process: the
// parser writes the default order_by into the request after the page token
// was stamped with its checksum, so every page must get its own request.
func TestPaginate_InProcessHandler(t *testing.T) {
	parser := MustNewListRequestParser[*libraryservicepb.ListAuthorsRequest, *librarypb.Author]()
	var authors []*librarypb.Author
	for i := range 250 {
		authors = append(authors, &librarypb.Author{Name: fmt.Sprintf("organizations/1/authors/%d", i)})
	}
	// Mirrors a generated handler: fetch one more than the page size to detect a next page.
	listAuthors := func(ctx context.Context, request *libraryservicepb.ListAuthorsRequest) (*libraryservicepb.ListAuthorsResponse, error) {
		parsedRequest, err := parser.Parse(request)
		if err != nil {
			return nil, err
		}
		offset := int(parsedRequest.GetOffset())
		pageSize := int(parsedRequest.GetPageSize())
		page := authors[min(offset, len(authors)):min(offset+pageSize+1, len(authors))]
		listAuthorsResponse := &libraryservicepb.ListAuthorsResponse{
			Authors:       page[:min(len(page), pageSize)],
			NextPageToken: parsedRequest.GetNextPageToken(len(page)),
		}
		return listAuthorsResponse, nil
	}

	listAuthorsRequest := &libraryservicepb.ListAuthorsRequest{Parent: "organizations/1"}
	got, err := Paginate[*librarypb.Author](t.Context(), listAuthorsRequest, listAuthors)
	require.NoError(t, err)
	require.Len(t, got, len(authors))
	require.Equal(t, authors[len(authors)-1].GetName(), got[len(got)-1].GetName())
	// The caller's request is never handed to the handler.
	require.True(t, proto.Equal(&libraryservicepb.ListAuthorsRequest{Parent: "organizations/1"}, listAuthorsRequest))
}
