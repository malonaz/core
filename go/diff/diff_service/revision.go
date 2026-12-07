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
	"github.com/malonaz/core/go/uuid"
)

// PushRevision pushes the next numbered revision of a diff.
// When `patch` is provided, it stores zstd-compressed patches atomically alongside the revision metadata.
// When `patch` is empty and a git cache is configured, diff stats are computed from the cached git
// repository using `revision.base_sha` and `revision.head_sha` with no patch bytes stored in Postgres.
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

	gitBacked := request.GetPatch() == ""
	var (
		fullParsed        *parsedPatch
		fullPatchSize     int64
		incrementalParsed *parsedPatch
		incPatchSize      int64
		diffRepository    string
	)

	if gitBacked {
		if s.gitCache == nil {
			return nil, status.Errorf(codes.InvalidArgument, "patch is required when git cache is not configured").Err()
		}
		if request.GetIncrementalPatch() != "" {
			return nil, status.Errorf(codes.InvalidArgument, "incremental_patch cannot be provided without patch").Err()
		}
		input := request.GetRevision()
		if input.GetBaseSha() == "" || input.GetHeadSha() == "" {
			return nil, status.Errorf(codes.InvalidArgument, "revision.base_sha and revision.head_sha are required when patch is omitted").Err()
		}
		diffRow, err := s.diffPostgresStore.GetDiff(ctx, diffRn.Organization, diffRn.Diff)
		if err != nil {
			if errors.Is(err, model.ErrDiffNotExist) {
				return nil, status.Errorf(codes.NotFound, "diff %q does not exist", request.GetParent()).Err()
			}
			return nil, status.FromError(err, "getting diff").Err()
		}
		diffRepository = diffRow.Repository
		if diffRepository == "" {
			return nil, status.Errorf(codes.FailedPrecondition, "diff %q has no repository configured", request.GetParent()).Err()
		}

		fullPatch, err := s.gitCache.Diff(ctx, diffRepository, input.GetBaseSha(), input.GetHeadSha(), nil)
		if err != nil {
			return nil, mapGitError(err, "computing full git diff")
		}
		fullParsed, err = parseGitUnifiedDiff(fullPatch)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "parsing git diff: %v", err).Err()
		}
		fullPatchSize = int64(len(fullPatch))
	} else {
		fullParsed, err = parseUnifiedDiff(request.GetPatch())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "parsing patch: %v", err).Err()
		}
		fullPatchSize = int64(len(request.GetPatch()))

		if request.GetIncrementalPatch() != "" {
			incrementalParsed, err = parseUnifiedDiff(request.GetIncrementalPatch())
			if err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "parsing incremental_patch: %v", err).Err()
			}
			incPatchSize = int64(len(request.GetIncrementalPatch()))
		}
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
		if number == 1 && (request.GetIncrementalPatch() != "" || request.GetBaseRevision() != "") {
			return nil, status.Errorf(codes.InvalidArgument, "revision 1 cannot include incremental_patch or base_revision").Err()
		}

		input := request.GetRevision()
		baseRevision := request.GetBaseRevision()
		incrementalBasis := input.GetIncrementalBasis()
		incParsed := incrementalParsed
		incSize := incPatchSize

		if !gitBacked {
			if baseRevision == "" && request.GetIncrementalPatch() != "" {
				baseRevision = diffRn.RevisionRn(strconv.Itoa(int(number - 1))).String()
			}
		} else if number > 1 {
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
				incPatch, err := s.gitCache.Diff(ctx, diffRepository, prevRow.HeadSha, input.GetHeadSha(), nil)
				if err != nil {
					return nil, mapGitError(err, "computing incremental git diff")
				}
				incParsed, err = parseGitUnifiedDiff(incPatch)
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
			PatchSizeBytes:   fullPatchSize,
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

	var fullPatchZstd, incrementalPatchZstd []byte
	if !gitBacked {
		fullPatchZstd = store.CompressPatch(request.GetPatch())
		if request.GetIncrementalPatch() != "" {
			incrementalPatchZstd = store.CompressPatch(request.GetIncrementalPatch())
		}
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

// FetchRevisionPatch returns a revision's unified diff, optionally filtered to paths.
// Serves stored patches from Postgres when present, falling back to on-demand `git diff`
// against the bare repository cache for git-backed revisions.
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
	if err == nil {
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
	if !errors.Is(err, store.ErrRevisionPatchNotExist) {
		return nil, status.FromError(err, "getting revision patch").Err()
	}

	if s.gitCache == nil {
		return nil, status.Errorf(codes.NotFound, "revision %q has no %s patch", request.GetName(), request.GetKind()).Err()
	}
	return s.fetchRevisionPatchFromGit(ctx, organizationID, diffID, revisionRow, kind, request.GetPaths())
}

func (s *Service) fetchRevisionPatchFromGit(
	ctx context.Context,
	organizationID, diffID string,
	revisionRow *model.Revision,
	kind int32,
	paths []string,
) (*pb.FetchRevisionPatchResponse, error) {
	diffRow, err := s.diffPostgresStore.GetDiff(ctx, organizationID, diffID)
	if err != nil {
		return nil, status.FromError(err, "getting diff").Err()
	}
	if diffRow.Repository == "" {
		return nil, status.Errorf(codes.NotFound, "diff has no repository configured").Err()
	}

	baseSHA := revisionRow.BaseSha
	headSHA := revisionRow.HeadSha
	if kind == store.PatchKindIncremental {
		if revisionRow.BaseRevision == "" {
			return nil, status.Errorf(codes.NotFound, "revision has no incremental base_revision").Err()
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
		return nil, status.Errorf(codes.NotFound, "revision is missing git SHAs for diff computation").Err()
	}

	patch, err := s.gitCache.Diff(ctx, diffRow.Repository, baseSHA, headSHA, paths)
	if err != nil {
		return nil, mapGitError(err, "computing git diff")
	}

	if len(paths) == 0 {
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

	parsed, err := parseGitUnifiedDiff(patch)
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
