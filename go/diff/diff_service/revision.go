package diff_service

import (
	"context"
	"errors"
	"strconv"

	"go.einride.tech/aip/resourcename"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/diff/model"
	"github.com/malonaz/core/gengo/diff/store"
	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/nats"
	"github.com/malonaz/core/go/uuid"
)

// PushRevision pushes the next numbered revision of a diff, storing its zstd-compressed
// full and optional incremental patches atomically alongside the revision metadata.
func (s *Service) PushRevision(ctx context.Context, request *pb.PushRevisionRequest) (*diffpb.Revision, error) {
	if resourcename.ContainsWildcard(request.GetParent()) {
		return nil, status.Errorf(codes.InvalidArgument, "parent cannot contain wildcard").Err()
	}
	diffRn, err := diffpb.ParseDiffRn(request.GetParent())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	if len(request.GetPatch())+len(request.GetIncrementalPatch()) > maxCombinedPatchBytes {
		return nil, status.Errorf(codes.InvalidArgument, "combined patch and incremental_patch exceed maximum size of %d bytes", maxCombinedPatchBytes).Err()
	}

	fullParsed, err := parseUnifiedDiff(request.GetPatch())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing patch: %v", err).Err()
	}

	var incrementalParsed *parsedPatch
	if request.GetIncrementalPatch() != "" {
		incrementalParsed, err = parseUnifiedDiff(request.GetIncrementalPatch())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "parsing incremental_patch: %v", err).Err()
		}
	}

	if baseRevision := request.GetBaseRevision(); baseRevision != "" {
		baseOrgID, baseDiffID, baseRevID, err := model.ParseRevisionName(baseRevision)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "parsing base_revision: %v", err).Err()
		}
		if baseOrgID != diffRn.Organization || baseDiffID != diffRn.Diff {
			return nil, status.Errorf(codes.InvalidArgument, "base_revision %q does not belong to diff %q", baseRevision, request.GetParent()).Err()
		}
		if _, err := s.diffPostgresStore.GetRevision(ctx, baseOrgID, baseDiffID, baseRevID); err != nil {
			if errors.Is(err, model.ErrRevisionNotExist) {
				return nil, status.Errorf(codes.NotFound, "base_revision %q does not exist", baseRevision).Err()
			}
			return nil, status.FromError(err, "getting base_revision").Err()
		}
	}

	now := timestamppb.Now()
	buildRevision := func(number int32) (*diffpb.Revision, error) {
		if number == 1 && (request.GetIncrementalPatch() != "" || request.GetBaseRevision() != "") {
			return nil, status.Errorf(codes.InvalidArgument, "revision 1 cannot include incremental_patch or base_revision").Err()
		}
		baseRevision := request.GetBaseRevision()
		if baseRevision == "" && request.GetIncrementalPatch() != "" {
			baseRevision = diffRn.RevisionRn(strconv.Itoa(int(number - 1))).String()
		}

		input := request.GetRevision()
		revision := &diffpb.Revision{
			Name:             diffRn.RevisionRn(strconv.Itoa(int(number))).String(),
			CreateTime:       now,
			Number:           number,
			Author:           input.GetAuthor(),
			Message:          input.GetMessage(),
			BaseRef:          input.GetBaseRef(),
			BaseSha:          input.GetBaseSha(),
			HeadRef:          input.GetHeadRef(),
			HeadSha:          input.GetHeadSha(),
			TreeSha:          input.GetTreeSha(),
			WorkingTreeDirty: input.GetWorkingTreeDirty(),
			BaseRevision:     baseRevision,
			IncrementalBasis: input.GetIncrementalBasis(),
			FileCount:        int32(len(fullParsed.files)),
			Additions:        fullParsed.additions,
			Deletions:        fullParsed.deletions,
			PatchSizeBytes:   int64(len(request.GetPatch())),
			Files:            fullParsed.files,
			OmittedPaths:     input.GetOmittedPaths(),
		}
		if incrementalParsed != nil {
			revision.IncrementalFileCount = int32(len(incrementalParsed.files))
			revision.IncrementalAdditions = incrementalParsed.additions
			revision.IncrementalDeletions = incrementalParsed.deletions
			revision.IncrementalPatchSizeBytes = int64(len(request.GetIncrementalPatch()))
			revision.IncrementalFiles = incrementalParsed.files
		}
		return revision, nil
	}

	if request.GetValidateOnly() {
		nextNumber, err := s.diffPostgresStore.PeekRevisionNumber(ctx, diffRn.Organization, diffRn.Diff)
		if err != nil {
			if errors.Is(err, model.ErrDiffNotExist) {
				return nil, status.Errorf(codes.NotFound, "diff %q does not exist", request.GetParent()).Err()
			}
			return nil, status.FromError(err, "peeking revision number").Err()
		}
		return buildRevision(nextNumber)
	}

	requestID := request.GetRequestId()
	if requestID == "" {
		requestID = uuid.MustNewV7().String()
	}

	fullPatchZstd := store.CompressPatch(request.GetPatch())
	var incrementalPatchZstd []byte
	if request.GetIncrementalPatch() != "" {
		incrementalPatchZstd = store.CompressPatch(request.GetIncrementalPatch())
	}

	prepareModel := func(number int32) (*model.Revision, error) {
		revision, err := buildRevision(number)
		if err != nil {
			return nil, err
		}
		revisionModel, err := model.RevisionFromPb(revision)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "converting revision from pb to model: %v", err).Err()
		}
		return revisionModel, nil
	}

	inserted, err := s.diffPostgresStore.InsertRevisionWithPatches(
		ctx,
		diffRn.Organization,
		diffRn.Diff,
		requestID,
		prepareModel,
		fullPatchZstd,
		incrementalPatchZstd,
		revisionCreatedJournal,
	)
	if err != nil {
		if errors.Is(err, model.ErrDiffNotExist) {
			return nil, status.Errorf(codes.NotFound, "diff %q does not exist", request.GetParent()).Err()
		}
		if errors.Is(err, model.ErrRevisionAlreadyExists) {
			return nil, status.Errorf(codes.AlreadyExists, "revision already exists").Err()
		}
		return nil, status.FromError(err, "inserting revision").Err()
	}

	revision, err := inserted.ToPb()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "converting revision from model to pb: %v", err).Err()
	}
	return revision, nil
}

// FetchRevisionPatch returns a revision's decompressed unified diff, optionally filtered to paths.
func (s *Service) FetchRevisionPatch(ctx context.Context, request *pb.FetchRevisionPatchRequest) (*pb.FetchRevisionPatchResponse, error) {
	if resourcename.ContainsWildcard(request.GetName()) {
		return nil, status.Errorf(codes.InvalidArgument, "cannot use wildcard").Err()
	}
	organizationID, diffID, revisionID, err := model.ParseRevisionName(request.GetName())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing name: %v", err).Err()
	}
	revisionRow, err := s.diffPostgresStore.GetRevision(ctx, organizationID, diffID, revisionID)
	if err != nil {
		if errors.Is(err, model.ErrRevisionNotExist) {
			return nil, status.Errorf(codes.NotFound, "revision %q does not exist", request.GetName()).Err()
		}
		return nil, status.FromError(err, "getting revision").Err()
	}

	kind := store.PatchKindFull
	if request.GetKind() == diffpb.PatchKind_PATCH_KIND_INCREMENTAL {
		kind = store.PatchKindIncremental
	}

	patch, err := s.diffPostgresStore.GetRevisionPatch(ctx, organizationID, diffID, revisionID, kind)
	if err != nil {
		if errors.Is(err, store.ErrRevisionPatchNotExist) {
			return nil, status.Errorf(codes.NotFound, "revision %q has no %s patch", request.GetName(), request.GetKind()).Err()
		}
		return nil, status.FromError(err, "getting revision patch").Err()
	}

	if len(request.GetPaths()) == 0 {
		revision, err := revisionRow.ToPb()
		if err != nil {
			return nil, status.Errorf(codes.Internal, "converting revision from model to pb: %v", err).Err()
		}
		files := revision.GetFiles()
		if kind == store.PatchKindIncremental {
			files = revision.GetIncrementalFiles()
		}
		return &pb.FetchRevisionPatchResponse{
			Patch: patch,
			Files: files,
		}, nil
	}

	slicedPatch, files, err := sliceUnifiedDiff(patch, request.GetPaths())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "slicing stored patch: %v", err).Err()
	}
	return &pb.FetchRevisionPatchResponse{
		Patch: slicedPatch,
		Files: files,
	}, nil
}

func revisionCreatedJournal(ctx context.Context, publisher nats.Publisher, rows []*model.Revision) error {
	for _, row := range rows {
		revision, err := row.ToPb()
		if err != nil {
			return status.Errorf(codes.Internal, "converting revision from model to pb: %v", err).Err()
		}
		if err := diffpb.GetRevisionStream().GetCreatedSubject().Publish(ctx, publisher, revision); err != nil {
			return status.Errorf(codes.Internal, "journaling revision created event: %v", err).Err()
		}
	}
	return nil
}
