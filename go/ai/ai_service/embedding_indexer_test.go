package ai_service

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	pb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

func TestEmbedIsolating(t *testing.T) {
	// fakeEmbed fails any call holding a text of faults with its code, and counts its calls.
	fakeEmbed := func(faults map[string]codes.Code, calls *int) embedFunc {
		return func(ctx context.Context, texts ...string) ([]*pb.Embedding, error) {
			*calls++
			embeddings := make([]*pb.Embedding, 0, len(texts))
			for _, text := range texts {
				if code, ok := faults[text]; ok {
					return nil, status.Errorf(code, "fault on %q", text).Err()
				}
				embeddings = append(embeddings, &pb.Embedding{Values: []float32{float32(len(text))}})
			}
			return embeddings, nil
		}
	}
	texts := []string{"a", "poison", "ccc"}

	for _, tc := range []struct {
		name   string
		texts  []string
		faults map[string]codes.Code
		// settled are the indexes settled without an embedding; calls the embed calls made.
		settled   []int
		calls     int
		errorCode codes.Code
	}{
		{name: "every text embedded", texts: texts, calls: 1},
		{name: "a poison text among good ones is settled", texts: texts, faults: map[string]codes.Code{"poison": codes.Internal}, settled: []int{1}, calls: 4},
		{name: "an invalid text among good ones is settled", texts: texts, faults: map[string]codes.Code{"poison": codes.InvalidArgument}, settled: []int{1}, calls: 4},
		{
			name: "every text failing alone settles none", texts: texts,
			faults:    map[string]codes.Code{"a": codes.Internal, "poison": codes.Internal, "ccc": codes.OutOfRange},
			calls:     4,
			errorCode: codes.Internal,
		},
		{name: "a lone text failing is retried", texts: []string{"poison"}, faults: map[string]codes.Code{"poison": codes.Internal}, calls: 1, errorCode: codes.Internal},
		{name: "an outage retries the batch", texts: texts, faults: map[string]codes.Code{"poison": codes.Unavailable}, calls: 1, errorCode: codes.Unavailable},
		{name: "an unknown failure retries the batch", texts: texts, faults: map[string]codes.Code{"poison": codes.Unknown}, calls: 1, errorCode: codes.Unknown},
		{
			name: "an outage while isolating retries the batch", texts: texts,
			faults:    map[string]codes.Code{"poison": codes.Internal, "ccc": codes.Unauthenticated},
			calls:     4,
			errorCode: codes.Unauthenticated,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			embeddings, failures, err := embedIsolating(context.Background(), fakeEmbed(tc.faults, &calls), tc.texts)
			require.Equal(t, tc.calls, calls)
			if tc.errorCode != codes.OK {
				require.True(t, status.HasCode(err, tc.errorCode), "error %v", err)
				return
			}
			require.NoError(t, err)
			for i, text := range tc.texts {
				if slices.Contains(tc.settled, i) {
					require.Error(t, failures[i])
					require.Nil(t, embeddings[i])
					continue
				}
				require.NoError(t, failures[i])
				require.Equal(t, []float32{float32(len(text))}, embeddings[i].GetValues())
			}
		})
	}
}
