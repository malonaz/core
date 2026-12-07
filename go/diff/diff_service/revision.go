package diff_service

import (
	"context"
	"errors"
	"strconv"

	"go.einride.tech/aip/resourcename"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/diff/model"
	pb "github.com/malonaz/core/genproto/diff/diff_service/v1"
	diffpb "github.com/malonaz/core/genproto/diff/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

// PushRevision records the next numbered revision of a diff, computing authoritative file stats
// from the bare git repository cache for `revision.base_sha`..`revision.head_sha`.
func (s *Service) PushRevision(ctx context.Context, request *pb.PushRevisionRequest) (*diffpb.Revision, error) {
	if s.gitCache == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "git cache is not configured").Err()
	}
	if resourcename.ContainsWildcard(request.GetParent()) {
		return nil, status.Errorf(codes.InvalidArgument, "parent cannot contain wildcard").Err()
	}
	diffRn, err := diffpb.ParseDiffRn(request.GetParent())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}

	input := request.GetRevision()
	if input.GetBaseSha() == "" || input.GetHeadSha() == "" {
		return nil, status.Errorf(codes.InvalidArgument, "revision.base_sha and revision.head_sha are required").Err()
	}

	diffRow, err := s.diffPostgresStore.GetDiff(ctx, diffRn.Organization, diffRn.Diff)
	if err != nil {
		if errors.Is(err, model.ErrDiffNotExist) {
			return nil, status.Errorf(codes.NotFound, "diff %q does not exist", request.GetParent()).Err()
		}
		return nil, status.FromError(err, "getting diff").Err()
	}
	if diffRow.Repository == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "diff %q has no repository configured", request.GetParent()).Err()
	}

	fullPatch, err := s.gitCache.Diff(ctx, diffRow.Repository, input.GetBaseSha(), input.GetHeadSha(), nil)
	if err != nil {
		return nil, mapGitError(err, "computing full git diff")
	}
	fullParsed, err := parseUnifiedDiff(fullPatch)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "parsing git diff: %v", err).Err()
	}

	var explicitBaseRow *model.Revision
	if baseRevision := request.GetBaseRevision(); baseRevision != "" {
		baseOrgID, baseDiffID, baseRevID, err := model.ParseRevisionName(baseRevision)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "parsing base_revision: %v", err).Err()
		}
		if baseOrgID != diffRn.Organization || baseDiffID != diffRn.Diff {
			return nil, status.Errorf(codes.InvalidArgument, "base_revision %q does not belong to diff %q", baseRevision, request.GetParent()).Err()
		}
		explicitBaseRow, err = s.diffPostgresStore.GetRevision(ctx, baseOrgID, baseDiffID, baseRevID)
		if err != nil {
			if errors.Is(err, model.ErrRevisionNotExist) {
				return nil, status.Errorf(codes.NotFound, "base_revision %q does not exist", baseRevision).Err()
			}
			return nil, status.FromError(err, "getting base_revision").Err()
		}
	}

	now := timestamppb.Now()
	buildRevision := func(number int32) (*diffpb.Revision, error) {
		if number == 1 && request.GetBaseRevision() != "" {
			return nil, status.Errorf(codes.InvalidArgument, "revision 1 cannot include base_revision").Err()
		}

		baseRevision := request.GetBaseRevision()
		incrementalBasis := input.GetIncrementalBasis()
		var (
			incParsed *parsedPatch
			incSize   int64
		)

		if number > 1 {
			prevRow := explicitBaseRow
			if prevRow == nil {
				prevID := strconv.Itoa(int(number - 1))
				row, err := s.diffPostgresStore.GetRevision(ctx, diffRn.Organization, diffRn.Diff, prevID)
				if err != nil && !errors.Is(err, model.ErrRevisionNotExist) {
					return nil, status.FromError(err, "getting previous revision").Err()
				}
				prevRow = row
			}
			if prevRow != nil && prevRow.HeadSha != "" {
				if baseRevision == "" {
					baseRevision = diffRn.RevisionRn(prevRow.RevisionID).String()
				}
				incPatch, err := s.gitCache.Diff(ctx, diffRow.Repository, prevRow.HeadSha, input.GetHeadSha(), nil)
				if err != nil {
					return nil, mapGitError(err, "computing incremental git diff")
				}
				incParsed, err = parseUnifiedDiff(incPatch)
				if err != nil {
					return nil, status.Errorf(codes.Internal, "parsing incremental git diff: %v", err).Err()
				}
				incSize = int64(len(incPatch))
				if incrementalBasis == diffpb.IncrementalBasis_INCREMENTAL_BASIS_UNSPECIFIED {
					if prevRow.BaseSha == input.GetBaseSha() {
						incrementalBasis = diffpb.IncrementalBasis_INCREMENTAL_BASIS_CLEAN
					} else {
						incrementalBasis = diffpb.IncrementalBasis_INCREMENTAL_BASIS_REBASED_APPROXIMATE
					}
				}
			}
		}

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
			IncrementalBasis: incrementalBasis,
			FileCount:        int32(len(fullParsed.files)),
			Additions:        fullParsed.additions,
			Deletions:        fullParsed.deletions,
			PatchSizeBytes:   int64(len(fullPatch)),
			Files:            fullParsed.files,
			OmittedPaths:     input.GetOmittedPaths(),
		}
		if incParsed != nil {
			revision.IncrementalFileCount = int32(len(incParsed.files))
			revision.IncrementalAdditions = incParsed.additions
			revision.IncrementalDeletions = incParsed.deletions
			revision.IncrementalPatchSizeBytes = incSize
			revision.IncrementalFiles = incParsed.files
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

	inserted, err := s.diffPostgresStore.InsertRevision(
		ctx,
		diffRn.Organization,
		diffRn.Diff,
		requestID,
		prepareModel,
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

// FetchRevisionPatch computes a revision's unified diff on demand from the bare git cache,
// optionally filtered to `paths`.
func (s *Service) FetchRevisionPatch(ctx context.Context, request *pb.FetchRevisionPatchRequest) (*pb.FetchRevisionPatchResponse, error) {
	if s.gitCache == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "git cache is not configured").Err()
	}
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
	diffRow, err := s.diffPostgresStore.GetDiff(ctx, organizationID, diffID)
	if err != nil {
		return nil, status.FromError(err, "getting diff").Err()
	}
	if diffRow.Repository == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "diff has no repository configured").Err()
	}

	incremental := request.GetKind() == diffpb.PatchKind_PATCH_KIND_INCREMENTAL
	baseSHA := revisionRow.BaseSha
	headSHA := revisionRow.HeadSha
	if incremental {
		if revisionRow.BaseRevision == "" {
			return nil, status.Errorf(codes.NotFound, "revision %q has no incremental base_revision", request.GetName()).Err()
		}
		baseOrgID, baseDiffID, baseRevID, err := model.ParseRevisionName(revisionRow.BaseRevision)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "parsing base_revision %q: %v", revisionRow.BaseRevision, err).Err()
		}
		baseRow, err := s.diffPostgresStore.GetRevision(ctx, baseOrgID, baseDiffID, baseRevID)
		if err != nil {
			return nil, status.FromError(err, "getting base_revision").Err()
		}
		baseSHA = baseRow.HeadSha
	}
	if baseSHA == "" || headSHA == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "revision is missing git SHAs for diff computation").Err()
	}

	patch, err := s.gitCache.Diff(ctx, diffRow.Repository, baseSHA, headSHA, request.GetPaths())
	if err != nil {
		return nil, mapGitError(err, "computing git diff")
	}

	if len(request.GetPaths()) == 0 {
		revision, err := revisionRow.ToPb()
		if err != nil {
			return nil, status.Errorf(codes.Internal, "converting revision from model to pb: %v", err).Err()
		}
		files := revision.GetFiles()
		if incremental {
			files = revision.GetIncrementalFiles()
		}
		return &pb.FetchRevisionPatchResponse{
			Patch: patch,
			Files: files,
		}, nil
	}

	parsed, err := parseUnifiedDiff(patch)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "parsing filtered git diff: %v", err).Err()
	}
	return &pb.FetchRevisionPatchResponse{
		Patch: patch,
		Files: parsed.files,
	}, nil
}

// FetchRevisionFile returns raw file bytes at a revision's base or head commit for context expansion.
func (s *Service) FetchRevisionFile(ctx context.Context, request *pb.FetchRevisionFileRequest) (*pb.FetchRevisionFileResponse, error) {
	if s.gitCache == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "git cache is not configured").Err()
	}
	if resourcename.ContainsWildcard(request.GetName()) {
		return nil, status.Errorf(codes.InvalidArgument, "cannot use wildcard").Err()
	}
	if err := ValidateGitPath(request.GetPath()); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err).Err()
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
	diffRow, err := s.diffPostgresStore.GetDiff(ctx, organizationID, diffID)
	if err != nil {
		return nil, status.FromError(err, "getting diff").Err()
	}
	if diffRow.Repository == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "diff has no repository configured").Err()
	}

	sha := revisionRow.HeadSha
	if request.GetSide() == pb.RevisionFileSide_REVISION_FILE_SIDE_BASE {
		sha = revisionRow.BaseSha
	}
	if sha == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "revision is missing commit sha for requested side").Err()
	}

	content, binary, err := s.gitCache.ReadFile(ctx, diffRow.Repository, sha, request.GetPath())
	if err != nil {
		return nil, mapGitError(err, "reading revision file")
	}
	return &pb.FetchRevisionFileResponse{
		Content: content,
		Binary:  binary,
	}, nil
}

func mapGitError(err error, msg string) error {
	if errors.Is(err, ErrGitObjectNotFound) {
		return status.Errorf(codes.NotFound, "%s: %v", msg, err).Err()
	}
	return status.Errorf(codes.Internal, "%s: %v", msg, err).Err()
}
