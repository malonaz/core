package aip

import (
	"fmt"

	"google.golang.org/protobuf/proto"
)

// ///////////////////// OPTS /////////////////
type ListRequestOpt func(*listRequestOpts)

type listRequestOpts struct {
	paginationOpts []PaginationOpt
	filteringOpts  []FilteringRequestOpt
	orderingOpts   []OrderingRequestOpt
}

func WithPaginationOpts(opts ...PaginationOpt) ListRequestOpt {
	return func(o *listRequestOpts) {
		o.paginationOpts = append(o.paginationOpts, opts...)
	}
}

func WithFilteringOpts(opts ...FilteringRequestOpt) ListRequestOpt {
	return func(o *listRequestOpts) {
		o.filteringOpts = append(o.filteringOpts, opts...)
	}
}

func WithOrderingOpts(opts ...OrderingRequestOpt) ListRequestOpt {
	return func(o *listRequestOpts) {
		o.orderingOpts = append(o.orderingOpts, opts...)
	}
}

// ///////////////////// PARSER /////////////////
// listRequest defines the interface of an AIP list request.
// The R type parameter represents the Resource type being listed.
type listRequest[R proto.Message] interface {
	filteringRequest
	paginationRequest
	orderingRequest
}

// ListRequestParser implements aip parsing using composition of specialized parsers.
type ListRequestParser[T listRequest[R], R proto.Message] struct {
	filteringParser  *FilteringRequestParser[T, R]
	paginationParser *PaginationRequestParser[T]
	orderingParser   *OrderingRequestParser[T, R]
}

// MustNewListRequestParser instantiates a new list request parser, panicking on error.
func MustNewListRequestParser[T listRequest[R], R proto.Message](opts ...ListRequestOpt) *ListRequestParser[T, R] {
	parser, err := NewListRequestParser[T, R](opts...)
	if err != nil {
		panic(err)
	}
	return parser
}

// NewListRequestParser instantiates a new list request parser composed of
// filtering, pagination, and ordering sub-parsers.
func NewListRequestParser[T listRequest[R], R proto.Message](opts ...ListRequestOpt) (*ListRequestParser[T, R], error) {
	var options listRequestOpts
	for _, opt := range opts {
		opt(&options)
	}

	filteringParser, err := NewFilteringRequestParser[T, R](options.filteringOpts...)
	if err != nil {
		return nil, fmt.Errorf("creating filtering parser: %w", err)
	}

	paginationParser, err := NewPaginationRequestParser[T](options.paginationOpts...)
	if err != nil {
		return nil, fmt.Errorf("creating pagination parser: %w", err)
	}

	orderingParser, err := NewOrderingRequestParser[T, R](options.orderingOpts...)
	if err != nil {
		return nil, fmt.Errorf("creating ordering parser: %w", err)
	}

	return &ListRequestParser[T, R]{
		filteringParser:  filteringParser,
		paginationParser: paginationParser,
		orderingParser:   orderingParser,
	}, nil
}

// ParsedListRequest embeds all the specialized parsed request types.
type ParsedListRequest struct {
	*FilteringRequest
	*PaginatedRequest
	*OrderingRequest
}

// Parse parses the given request. Any error should be returned as an InvalidArgument error.
func (p *ListRequestParser[T, R]) Parse(request T) (*ParsedListRequest, error) {
	// Parse filtering
	filteringRequest, err := p.filteringParser.Parse(request)
	if err != nil {
		return nil, fmt.Errorf("parsing filtering: %w", err)
	}

	// Parse pagination
	paginatedRequest, err := p.paginationParser.Parse(request)
	if err != nil {
		return nil, fmt.Errorf("parsing pagination: %w", err)
	}

	// Parse ordering
	orderingRequest, err := p.orderingParser.Parse(request)
	if err != nil {
		return nil, fmt.Errorf("parsing ordering: %w", err)
	}

	return &ParsedListRequest{
		FilteringRequest: filteringRequest,
		PaginatedRequest: paginatedRequest,
		OrderingRequest:  orderingRequest,
	}, nil
}

// ReadsJoinedFields reports whether the filter or the order_by reads a field a
// join populates: only then must the joins run before the page is selected.
func (r *ParsedListRequest) ReadsJoinedFields() bool {
	return r.FilteringRequest.ReadsJoinedFields() || r.OrderingRequest.ReadsJoinedFields()
}
