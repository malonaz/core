package library_service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/test/library/library_service/rpc"
	"github.com/malonaz/core/gengo/test/library/model"
	"github.com/malonaz/core/gengo/test/library/store"
	libraryservicepb "github.com/malonaz/core/genproto/test/library/library_service/v1"
	librarypb "github.com/malonaz/core/genproto/test/library/v1"
	"github.com/malonaz/core/go/nats"
	"github.com/malonaz/core/go/nats/outbox"
)

type fakeExecer struct {
	err error
}

func (f fakeExecer) Exec(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, f.err
}

type fakeJetStream struct {
	jetstream.JetStream
	err error
}

func (f fakeJetStream) Publish(_ context.Context, _ string, _ []byte, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &jetstream.PubAck{}, nil
}

type fakeLibraryStore struct {
	*store.Store
	journalErr         error
	shelfRow           *model.Shelf
	softDeleteShelfErr error
	lastJournalErr     error
	caseRow            *model.Case
	softDeleteCaseErr  error
	bookRow            *model.Book
}

func (f *fakeLibraryStore) Journal() *outbox.Journal {
	return outbox.NewJournal(fakeExecer{err: f.journalErr})
}

func (f *fakeLibraryStore) GetShelf(_ context.Context, _, _ string) (*model.Shelf, error) {
	return f.shelfRow, nil
}

func (f *fakeLibraryStore) BatchInsertShelves(ctx context.Context, _ []string, shelves []*model.Shelf, journal outbox.JournalFn[*model.Shelf]) ([]*model.Shelf, error) {
	if journal != nil {
		if err := journal(ctx, f.Journal(), shelves); err != nil {
			f.lastJournalErr = err
			return nil, err
		}
	}
	return shelves, nil
}

func (f *fakeLibraryStore) UpdateShelf(ctx context.Context, shelf *model.Shelf, _ string, _ []string, journal outbox.JournalFn[*model.Shelf]) (*model.Shelf, error) {
	if journal != nil {
		if err := journal(ctx, f.Journal(), []*model.Shelf{shelf}); err != nil {
			f.lastJournalErr = err
			return nil, err
		}
	}
	return shelf, nil
}

func (f *fakeLibraryStore) SoftDeleteShelf(ctx context.Context, _, _ string, _ bool, _ time.Time, journal outbox.JournalFn[*model.Shelf]) (*model.Shelf, error) {
	if f.softDeleteShelfErr != nil {
		return nil, f.softDeleteShelfErr
	}
	if journal != nil {
		if err := journal(ctx, f.Journal(), []*model.Shelf{f.shelfRow}); err != nil {
			f.lastJournalErr = err
			return nil, err
		}
	}
	return f.shelfRow, nil
}

func (f *fakeLibraryStore) UndeleteShelf(ctx context.Context, _, _ string, journal outbox.JournalFn[*model.Shelf]) (*model.Shelf, error) {
	if journal != nil {
		if err := journal(ctx, f.Journal(), []*model.Shelf{f.shelfRow}); err != nil {
			f.lastJournalErr = err
			return nil, err
		}
	}
	return f.shelfRow, nil
}

func (f *fakeLibraryStore) GetCase(_ context.Context, _, _ string) (*model.Case, error) {
	return f.caseRow, nil
}

func (f *fakeLibraryStore) BatchInsertCases(_ context.Context, _ []string, cases []*model.Case) ([]*model.Case, error) {
	return cases, nil
}

func (f *fakeLibraryStore) UpdateCase(_ context.Context, caseModel *model.Case, _ string, _ []string, _ string) (*model.Case, error) {
	return caseModel, nil
}

func (f *fakeLibraryStore) SoftDeleteCase(_ context.Context, _, _, _, _ string, _ time.Time) (*model.Case, error) {
	if f.softDeleteCaseErr != nil {
		return nil, f.softDeleteCaseErr
	}
	return f.caseRow, nil
}

func (f *fakeLibraryStore) UndeleteCase(_ context.Context, _, _, _, _ string) (*model.Case, error) {
	return f.caseRow, nil
}

func (f *fakeLibraryStore) DeleteBook(_ context.Context, _, _, _, _ string, _ bool) (*model.Book, error) {
	return f.bookRow, nil
}

func testShelfModel(t *testing.T, deleted bool) *model.Shelf {
	t.Helper()
	now := timestamppb.Now()
	shelf := &librarypb.Shelf{
		Name:            "organizations/org-1/shelves/shelf-1",
		CreateTime:      now,
		UpdateTime:      now,
		DisplayName:     "History",
		Genre:           librarypb.ShelfGenre_SHELF_GENRE_HISTORY,
		CorrelationId_2: "corr-1",
		Metadata:        &librarypb.ShelfMetadata{Capacity: 10},
	}
	if deleted {
		shelf.DeleteTime = now
	}
	shelfModel, err := model.ShelfFromPb(shelf)
	require.NoError(t, err)
	return shelfModel
}

func testCaseModel(t *testing.T, deleted bool) *model.Case {
	t.Helper()
	now := timestamppb.Now()
	caseResource := &librarypb.Case{
		Name:        "organizations/org-1/cases/case-1",
		CreateTime:  now,
		UpdateTime:  now,
		DisplayName: "Rare Books",
		Etag:        `"etag-1"`,
	}
	if deleted {
		caseResource.DeleteTime = now
	}
	caseModel, err := model.CaseFromPb(caseResource)
	require.NoError(t, err)
	return caseModel
}

func testBookModel(t *testing.T) *model.Book {
	t.Helper()
	now := timestamppb.Now()
	book := &librarypb.Book{
		Name:            "organizations/org-1/shelves/shelf-1/books/book-1",
		CreateTime:      now,
		UpdateTime:      now,
		Title:           "Dune",
		Author:          "organizations/org-1/authors/author-1",
		PublicationYear: 2020,
		Duration:        durationpb.New(time.Hour),
		Metadata:        &librarypb.BookMetadata{Summary: "Sand"},
	}
	bookModel, err := model.BookFromPb(book)
	require.NoError(t, err)
	return bookModel
}

func TestOutboxJournalingErrors(t *testing.T) {
	errorCases := []struct {
		name     string
		cause    error
		wantCode codes.Code
	}{
		{name: "canceled", cause: context.Canceled, wantCode: codes.Canceled},
		{name: "deadline_exceeded", cause: context.DeadlineExceeded, wantCode: codes.DeadlineExceeded},
		{name: "db_error", cause: errors.New("connection reset"), wantCode: codes.Unknown},
	}

	newShelfInput := func() *librarypb.Shelf {
		return &librarypb.Shelf{
			DisplayName:     "History",
			Genre:           librarypb.ShelfGenre_SHELF_GENRE_HISTORY,
			CorrelationId_2: "corr-1",
			Metadata:        &librarypb.ShelfMetadata{Capacity: 10},
		}
	}

	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			operations := []struct {
				name string
				call func(server *rpc.LibraryServiceServer, fakeStore *fakeLibraryStore) error
			}{
				{
					name: "CreateShelf",
					call: func(server *rpc.LibraryServiceServer, _ *fakeLibraryStore) error {
						createShelfRequest := &libraryservicepb.CreateShelfRequest{
							Parent: "organizations/org-1",
							Shelf:  newShelfInput(),
						}
						_, err := server.CreateShelf(ctx, createShelfRequest)
						return err
					},
				},
				{
					name: "BatchCreateShelves",
					call: func(server *rpc.LibraryServiceServer, _ *fakeLibraryStore) error {
						batchCreateShelvesRequest := &libraryservicepb.BatchCreateShelvesRequest{
							Parent: "organizations/org-1",
							Requests: []*libraryservicepb.CreateShelfRequest{
								{Shelf: newShelfInput()},
							},
						}
						_, err := server.BatchCreateShelves(ctx, batchCreateShelvesRequest)
						return err
					},
				},
				{
					name: "UpdateShelf",
					call: func(server *rpc.LibraryServiceServer, _ *fakeLibraryStore) error {
						updateShelfRequest := &libraryservicepb.UpdateShelfRequest{
							Shelf: &librarypb.Shelf{
								Name:        "organizations/org-1/shelves/shelf-1",
								DisplayName: "Updated History",
							},
							UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
						}
						_, err := server.UpdateShelf(ctx, updateShelfRequest)
						return err
					},
				},
				{
					name: "DeleteShelf",
					call: func(server *rpc.LibraryServiceServer, _ *fakeLibraryStore) error {
						deleteShelfRequest := &libraryservicepb.DeleteShelfRequest{
							Name: "organizations/org-1/shelves/shelf-1",
						}
						_, err := server.DeleteShelf(ctx, deleteShelfRequest)
						return err
					},
				},
				{
					name: "DeleteShelf_AllowMissingTombstone",
					call: func(server *rpc.LibraryServiceServer, fakeStore *fakeLibraryStore) error {
						fakeStore.shelfRow = testShelfModel(t, true)
						fakeStore.softDeleteShelfErr = model.ErrShelfAlreadyDeleted
						deleteShelfRequest := &libraryservicepb.DeleteShelfRequest{
							Name:         "organizations/org-1/shelves/shelf-1",
							AllowMissing: true,
						}
						_, err := server.DeleteShelf(ctx, deleteShelfRequest)
						return err
					},
				},
				{
					name: "UndeleteShelf",
					call: func(server *rpc.LibraryServiceServer, _ *fakeLibraryStore) error {
						undeleteShelfRequest := &libraryservicepb.UndeleteShelfRequest{
							Name: "organizations/org-1/shelves/shelf-1",
						}
						_, err := server.UndeleteShelf(ctx, undeleteShelfRequest)
						return err
					},
				},
			}

			for _, operation := range operations {
				t.Run(operation.name, func(t *testing.T) {
					fakeStore := &fakeLibraryStore{
						journalErr: tc.cause,
						shelfRow:   testShelfModel(t, false),
					}
					server := rpc.NewLibraryServiceServer(fakeStore, nil, nil, nil)

					err := operation.call(server, fakeStore)
					st, ok := grpcstatus.FromError(err)
					require.True(t, ok, "expected gRPC status error, got %v", err)
					require.Equal(t, tc.wantCode, st.Code(), "message: %s", st.Message())
					require.Contains(t, st.Message(), "journaling ")
					require.NotContains(t, st.Message(), "rpc error: code =")
				})
			}
		})
	}
}

func TestOutboxJournalPreservesPgErrorForTransactionRetry(t *testing.T) {
	serializationErr := &pgconn.PgError{Code: pgerrcode.SerializationFailure}
	fakeStore := &fakeLibraryStore{
		journalErr: serializationErr,
		shelfRow:   testShelfModel(t, false),
	}
	server := rpc.NewLibraryServiceServer(fakeStore, nil, nil, nil)

	updateShelfRequest := &libraryservicepb.UpdateShelfRequest{
		Shelf: &librarypb.Shelf{
			Name:        "organizations/org-1/shelves/shelf-1",
			DisplayName: "Updated History",
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	}
	_, err := server.UpdateShelf(context.Background(), updateShelfRequest)
	require.Error(t, err)

	var pgErr *pgconn.PgError
	require.ErrorAs(t, fakeStore.lastJournalErr, &pgErr)
	require.Equal(t, pgerrcode.SerializationFailure, pgErr.Code)
}

func TestInlineEventPublishingErrors(t *testing.T) {
	errorCases := []struct {
		name     string
		cause    error
		wantCode codes.Code
	}{
		{name: "canceled", cause: context.Canceled, wantCode: codes.Canceled},
		{name: "deadline_exceeded", cause: context.DeadlineExceeded, wantCode: codes.DeadlineExceeded},
		{name: "nats_error", cause: errors.New("nats disconnected"), wantCode: codes.Unknown},
	}

	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			operations := []struct {
				name string
				call func(server *rpc.LibraryServiceServer, fakeStore *fakeLibraryStore) error
			}{
				{
					name: "CreateCase",
					call: func(server *rpc.LibraryServiceServer, _ *fakeLibraryStore) error {
						createCaseRequest := &libraryservicepb.CreateCaseRequest{
							Parent: "organizations/org-1",
							Case:   &librarypb.Case{DisplayName: "Rare Books"},
						}
						_, err := server.CreateCase(ctx, createCaseRequest)
						return err
					},
				},
				{
					name: "BatchCreateCases",
					call: func(server *rpc.LibraryServiceServer, _ *fakeLibraryStore) error {
						batchCreateCasesRequest := &libraryservicepb.BatchCreateCasesRequest{
							Parent: "organizations/org-1",
							Requests: []*libraryservicepb.CreateCaseRequest{
								{Case: &librarypb.Case{DisplayName: "Rare Books"}},
							},
						}
						_, err := server.BatchCreateCases(ctx, batchCreateCasesRequest)
						return err
					},
				},
				{
					name: "UpdateCase",
					call: func(server *rpc.LibraryServiceServer, _ *fakeLibraryStore) error {
						updateCaseRequest := &libraryservicepb.UpdateCaseRequest{
							Case: &librarypb.Case{
								Name:        "organizations/org-1/cases/case-1",
								DisplayName: "Updated Rare Books",
							},
							UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
						}
						_, err := server.UpdateCase(ctx, updateCaseRequest)
						return err
					},
				},
				{
					name: "DeleteCase",
					call: func(server *rpc.LibraryServiceServer, _ *fakeLibraryStore) error {
						deleteCaseRequest := &libraryservicepb.DeleteCaseRequest{
							Name: "organizations/org-1/cases/case-1",
						}
						_, err := server.DeleteCase(ctx, deleteCaseRequest)
						return err
					},
				},
				{
					name: "DeleteCase_AllowMissingTombstone",
					call: func(server *rpc.LibraryServiceServer, fakeStore *fakeLibraryStore) error {
						fakeStore.caseRow = testCaseModel(t, true)
						fakeStore.softDeleteCaseErr = model.ErrCaseAlreadyDeleted
						deleteCaseRequest := &libraryservicepb.DeleteCaseRequest{
							Name:         "organizations/org-1/cases/case-1",
							AllowMissing: true,
						}
						_, err := server.DeleteCase(ctx, deleteCaseRequest)
						return err
					},
				},
				{
					name: "UndeleteCase",
					call: func(server *rpc.LibraryServiceServer, fakeStore *fakeLibraryStore) error {
						fakeStore.caseRow = testCaseModel(t, true)
						undeleteCaseRequest := &libraryservicepb.UndeleteCaseRequest{
							Name: "organizations/org-1/cases/case-1",
						}
						_, err := server.UndeleteCase(ctx, undeleteCaseRequest)
						return err
					},
				},
				{
					name: "DeleteBook_HardDelete",
					call: func(server *rpc.LibraryServiceServer, _ *fakeLibraryStore) error {
						deleteBookRequest := &libraryservicepb.DeleteBookRequest{
							Name: "organizations/org-1/shelves/shelf-1/books/book-1",
						}
						_, err := server.DeleteBook(ctx, deleteBookRequest)
						return err
					},
				},
			}

			for _, operation := range operations {
				t.Run(operation.name, func(t *testing.T) {
					fakeStore := &fakeLibraryStore{
						caseRow: testCaseModel(t, false),
						bookRow: testBookModel(t),
					}
					natsClient := &nats.Client{JetStream: fakeJetStream{err: tc.cause}}
					server := rpc.NewLibraryServiceServer(fakeStore, natsClient, nil, nil)

					err := operation.call(server, fakeStore)
					st, ok := grpcstatus.FromError(err)
					require.True(t, ok, "expected gRPC status error, got %v", err)
					require.Equal(t, tc.wantCode, st.Code(), "message: %s", st.Message())
					require.Contains(t, st.Message(), "publishing ")
					require.NotContains(t, st.Message(), "rpc error: code =")
				})
			}
		})
	}
}
