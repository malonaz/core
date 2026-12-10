package errorinfo_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	pb "github.com/malonaz/core/genproto/test/library/library_service/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/grpc/status/errorinfo"
)

var (
	library = errorinfo.NewDomain[pb.ErrorReason]("library.test")
	other   = errorinfo.NewDomain[pb.ErrorReason]("other.test")
)

func TestErrorf(t *testing.T) {
	metadata := map[string]string{"book": "shelves/1/books/2"}
	err := library.Errorf(codes.FailedPrecondition, pb.ErrorReason_ERROR_REASON_BOOK_CHECKED_OUT, metadata, "%s is out", "shelves/1/books/2").Err()
	require.Equal(t, codes.FailedPrecondition, grpcstatus.Code(err))
	require.Equal(t, "shelves/1/books/2 is out", grpcstatus.Convert(err).Message())
	var errorInfos []*errdetails.ErrorInfo
	for errorInfo := range status.ErrorDetails[*errdetails.ErrorInfo](err) {
		errorInfos = append(errorInfos, errorInfo)
	}
	require.Len(t, errorInfos, 1)
	require.Equal(t, "BOOK_CHECKED_OUT", errorInfos[0].GetReason())
	require.Equal(t, "library.test", errorInfos[0].GetDomain())
	require.Equal(t, metadata, errorInfos[0].GetMetadata())
}

func TestReasonAndIs(t *testing.T) {
	err := library.Errorf(codes.FailedPrecondition, pb.ErrorReason_ERROR_REASON_SHELF_FULL, nil, "full").Err()
	require.Equal(t, pb.ErrorReason_ERROR_REASON_SHELF_FULL, library.Reason(err))
	require.True(t, library.Is(err, pb.ErrorReason_ERROR_REASON_SHELF_FULL))
	require.False(t, library.Is(err, pb.ErrorReason_ERROR_REASON_BOOK_CHECKED_OUT))
	// The same reason in another domain is another refusal.
	require.Equal(t, pb.ErrorReason_ERROR_REASON_UNSPECIFIED, other.Reason(err))
	require.False(t, other.Is(err, pb.ErrorReason_ERROR_REASON_SHELF_FULL))
	bare := grpcstatus.Error(codes.FailedPrecondition, "bare")
	require.Equal(t, pb.ErrorReason_ERROR_REASON_UNSPECIFIED, library.Reason(bare))
	require.False(t, library.Is(bare, pb.ErrorReason_ERROR_REASON_UNSPECIFIED))
	require.Equal(t, pb.ErrorReason_ERROR_REASON_UNSPECIFIED, library.Reason(nil))
}

func TestErrorInfoPanicsOnUnspecified(t *testing.T) {
	require.Panics(t, func() { library.ErrorInfo(pb.ErrorReason_ERROR_REASON_UNSPECIFIED, nil) })
}
