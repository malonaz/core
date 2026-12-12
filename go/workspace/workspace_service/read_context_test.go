package workspace_service

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	workspacepb "github.com/malonaz/core/genproto/workspace/v1"
	pb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestReadContext(t *testing.T) {
	service, directory := newTestService(t)
	writeTestFile(t, filepath.Join(directory, "file.go"), "package main\n"+strings.Repeat("\n", 40)+"func Call() {\n Target()\n Target()\n}\nfunc Other() {}\n")
	writeTestFile(t, filepath.Join(directory, "notes"), "one\ntwo\nthree\n")
	request := &pb.ReadContextRequest{Queries: []*workspacepb.ContextQuery{
		{Path: "file.go", Symbols: []string{"Target"}},
		{Path: "file.go", StartLine: 45, EndLine: 46},
		{Path: "notes", StartLine: 2, EndLine: 2},
		{Path: "notes", Pattern: "^one"},
		{Path: "file.go", Symbols: []string{"Tar"}},
	}}
	response, err := service.ReadContext(context.Background(), request)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.ReadContextResponse{Results: []*workspacepb.ContextResult{
		{Content: "file.go:\n    42\tfunc Call() {\n    43\t Target()\n    44\t Target()\n    45\t}\n"},
		{Content: "file.go:\n    46\tfunc Other() {}\n"},
		{Content: "notes:\n     2\ttwo\n"},
		{Content: "notes:\n     1\tone\n     3\tthree\n"},
		{},
	}}, response)
}

func TestReadContextBudgetAndErrors(t *testing.T) {
	service, directory := newTestService(t)
	writeTestFile(t, filepath.Join(directory, "a"), "one\ntwo\n")
	writeTestFile(t, filepath.Join(directory, "b"), "x\n")
	writeTestFile(t, filepath.Join(directory, "binary"), "\x00")
	request := &pb.ReadContextRequest{MaxBytes: 28, Queries: []*workspacepb.ContextQuery{{Path: "a"}, {Path: "b"}}}
	response, err := service.ReadContext(context.Background(), request)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.ReadContextResponse{Results: []*workspacepb.ContextResult{{Content: "a:\n     1\tone\n", Truncated: true}, {Content: "b:\n     1\tx\n"}}}, response)
	request = &pb.ReadContextRequest{Queries: []*workspacepb.ContextQuery{{Path: "."}, {Path: "binary"}, {Path: "b"}}}
	response, err = service.ReadContext(context.Background(), request)
	require.NoError(t, err)
	grpcrequire.Equal(t, &pb.ReadContextResponse{Results: []*workspacepb.ContextResult{{Error: "directory requires pattern or symbols"}, {Error: "expected UTF-8 text of at most 2 MiB"}, {Content: "b:\n     1\tx\n"}}}, response)
	for _, query := range []*workspacepb.ContextQuery{{Path: "missing"}, {Path: "a", Pattern: "["}} {
		request.Queries = []*workspacepb.ContextQuery{query}
		response, err = service.ReadContext(context.Background(), request)
		require.NoError(t, err)
		require.NotEmpty(t, response.Results[0].Error)
	}
	_, err = service.ReadContext(context.Background(), &pb.ReadContextRequest{})
	grpcrequire.Error(t, codes.InvalidArgument, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = service.ReadContext(ctx, request)
	grpcrequire.Error(t, codes.Canceled, err)
}

func TestReadContextDirectory(t *testing.T) {
	service, directory := newTestService(t)
	writeTestFile(t, filepath.Join(directory, "file"), "first\nmatch\n")
	t.Setenv("PATH", directory)
	for _, test := range []struct {
		command string
		result  *workspacepb.ContextResult
	}{
		{`printf '%s/file\000' "$last"`, &workspacepb.ContextResult{Content: "file:\n     1\tfirst\n     2\tmatch\n"}},
		{`exit 1`, &workspacepb.ContextResult{}},
		{`echo bad >&2; exit 2`, &workspacepb.ContextResult{Error: "search: exit status 2: bad\n"}},
	} {
		require.NoError(t, os.WriteFile(filepath.Join(directory, "rg"), []byte("#!/bin/sh\nfor last do :; done\n"+test.command+"\n"), 0755))
		request := &pb.ReadContextRequest{Queries: []*workspacepb.ContextQuery{{Path: ".", Pattern: "match"}}}
		response, err := service.ReadContext(context.Background(), request)
		require.NoError(t, err)
		grpcrequire.Equal(t, &pb.ReadContextResponse{Results: []*workspacepb.ContextResult{test.result}}, response)
	}
}
