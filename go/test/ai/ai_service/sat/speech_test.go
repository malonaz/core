package sat

import (
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	audiopb "github.com/malonaz/core/genproto/audio/v1"
	"github.com/malonaz/core/go/ai/ai_service/provider/mock"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/pbutil/pbfieldmask"
	"github.com/malonaz/core/go/uuid"
)

var speechAudioFormat = &audiopb.Format{SampleRate: 8000, Channels: 1, BitsPerSample: 16}

func newAudioChunk(seconds int) *audiopb.Chunk {
	return &audiopb.Chunk{
		Index:       1,
		CaptureTime: timestamppb.Now(),
		Duration:    durationpb.New(time.Duration(seconds) * time.Second),
		Data:        make([]byte, seconds*16000),
	}
}

// listSpeechUsageRecords waits for the count records the service writes in the background, oldest first.
func listSpeechUsageRecords(t *testing.T, parent string, count int) []*aipb.SpeechUsageRecord {
	t.Helper()
	var speechUsageRecords []*aipb.SpeechUsageRecord
	require.Eventually(t, func() bool {
		listSpeechUsageRecordsRequest := &aiservicepb.ListSpeechUsageRecordsRequest{Parent: parent, OrderBy: "create_time asc"}
		listSpeechUsageRecordsResponse, err := aiServiceClient.ListSpeechUsageRecords(ctx, listSpeechUsageRecordsRequest)
		require.NoError(t, err)
		speechUsageRecords = listSpeechUsageRecordsResponse.GetSpeechUsageRecords()
		return len(speechUsageRecords) == count
	}, 10*time.Second, 20*time.Millisecond)
	return speechUsageRecords
}

func transcribe(t *testing.T, parent string) {
	t.Helper()
	speechToTextRequest := &aiservicepb.SpeechToTextRequest{
		Model:       mockModel,
		Parent:      parent,
		AudioFormat: speechAudioFormat,
		Source:      &aiservicepb.SpeechToTextRequest_AudioChunk{AudioChunk: newAudioChunk(60)},
	}
	speechToTextResponse, err := aiServiceClient.SpeechToText(ctx, speechToTextRequest)
	require.NoError(t, err)
	require.Equal(t, mock.Transcript, speechToTextResponse.GetTranscript())
}

func TestSpeechUsageRecords(t *testing.T) {
	t.Parallel()
	parent := newUserParent()

	transcribe(t, parent)
	listSpeechUsageRecords(t, parent, 1)

	stream, err := aiServiceClient.SpeechToTextStream(ctx)
	require.NoError(t, err)
	configuration := &aiservicepb.SpeechToTextStreamConfiguration{Model: mockModel, Parent: parent, AudioFormat: speechAudioFormat}
	require.NoError(t, stream.Send(&aiservicepb.SpeechToTextStreamRequest{
		Content: &aiservicepb.SpeechToTextStreamRequest_Configuration{Configuration: configuration},
	}))
	require.NoError(t, stream.Send(&aiservicepb.SpeechToTextStreamRequest{
		Content: &aiservicepb.SpeechToTextStreamRequest_AudioChunk{AudioChunk: newAudioChunk(30)},
	}))
	require.NoError(t, stream.CloseSend())
	var last *aiservicepb.SpeechToTextStreamResponse
	for {
		response, err := stream.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		last = response
	}
	require.Equal(t, int64(30), last.GetModelUsage().GetInputSecond().GetQuantity())
	listSpeechUsageRecords(t, parent, 2)

	textToSpeechRequest := &aiservicepb.TextToSpeechRequest{
		Model:          mockModel,
		Parent:         parent,
		VoiceSelection: &aiservicepb.TextToSpeechRequest_ProviderVoiceId{ProviderVoiceId: "voice"},
		Text:           "hello",
	}
	_, err = aiServiceClient.TextToSpeech(ctx, textToSpeechRequest)
	require.NoError(t, err)

	want := []*aipb.SpeechUsageRecord{{
		SpeechType: aipb.SpeechType_SPEECH_TYPE_SPEECH_TO_TEXT,
		Model:      mockModel,
		ModelUsage: &aipb.ModelUsage{Model: mockModel, InputSecond: &aipb.ResourceConsumption{Quantity: 60, Price: 0.6}},
		Price:      0.6,
	}, {
		SpeechType: aipb.SpeechType_SPEECH_TYPE_SPEECH_TO_TEXT,
		Model:      mockModel,
		ModelUsage: &aipb.ModelUsage{Model: mockModel, InputSecond: &aipb.ResourceConsumption{Quantity: 30, Price: 0.3}},
		Price:      0.3,
	}, {
		SpeechType: aipb.SpeechType_SPEECH_TYPE_TEXT_TO_SPEECH,
		Model:      mockModel,
		ModelUsage: &aipb.ModelUsage{
			Model:          mockModel,
			InputCharacter: &aipb.ResourceConsumption{Quantity: 5, Price: 0.0005},
			OutputSecond:   &aipb.ResourceConsumption{Quantity: 1},
		},
		Price: 0.0005,
	}}
	speechUsageRecords := listSpeechUsageRecords(t, parent, len(want))
	for i, speechUsageRecord := range speechUsageRecords {
		want[i].Name, want[i].Etag = speechUsageRecord.GetName(), speechUsageRecord.GetEtag()
		want[i].CreateTime, want[i].UpdateTime = speechUsageRecord.GetCreateTime(), speechUsageRecord.GetUpdateTime()
		grpcrequire.Equal(t, want[i], speechUsageRecord)
	}

	// A record's labels are all that can change.
	labeled := proto.CloneOf(speechUsageRecords[0])
	labeled.Labels = map[string]string{"origin": "dictation"}
	updateSpeechUsageRecordRequest := &aiservicepb.UpdateSpeechUsageRecordRequest{
		SpeechUsageRecord: labeled,
		UpdateMask:        pbfieldmask.FromPaths("labels").Proto(),
	}
	updated, err := aiServiceClient.UpdateSpeechUsageRecord(ctx, updateSpeechUsageRecordRequest)
	require.NoError(t, err)
	getSpeechUsageRecordRequest := &aiservicepb.GetSpeechUsageRecordRequest{Name: labeled.GetName()}
	got, err := aiServiceClient.GetSpeechUsageRecord(ctx, getSpeechUsageRecordRequest)
	require.NoError(t, err)
	labeled.Etag, labeled.UpdateTime = updated.GetEtag(), updated.GetUpdateTime()
	grpcrequire.Equal(t, labeled, got)

	updateSpeechUsageRecordRequest.UpdateMask = pbfieldmask.FromPaths("price").Proto()
	_, err = aiServiceClient.UpdateSpeechUsageRecord(ctx, updateSpeechUsageRecordRequest)
	grpcrequire.Error(t, codes.InvalidArgument, err)
}

func TestComputeStatsSpeech(t *testing.T) {
	t.Parallel()
	organizationRn := &aipb.OrganizationRn{Organization: uuid.MustNewV7().String()}
	firstUser := organizationRn.UserRn(uuid.MustNewV7().String()).String()
	secondUser := organizationRn.UserRn(uuid.MustNewV7().String()).String()
	for _, user := range []string{firstUser, secondUser, secondUser} {
		transcribe(t, user)
	}
	listSpeechUsageRecords(t, firstUser, 1)
	listSpeechUsageRecords(t, secondUser, 2)

	computeStats := func(view aipb.StatsView) *aiservicepb.ComputeStatsResponse {
		computeStatsRequest := &aiservicepb.ComputeStatsRequest{
			Name:        organizationRn.UserRn("-").String(),
			Granularity: aipb.StatsGranularity_STATS_GRANULARITY_MONTH,
			View:        view,
		}
		stats, err := aiServiceClient.ComputeStats(ctx, computeStatsRequest)
		require.NoError(t, err)
		return stats
	}
	speechStats := func(count int32) *aipb.SpeechStats {
		price := 0.6 * float64(count)
		return &aipb.SpeechStats{Count: count, Price: price, ModelBreakdowns: []*aipb.ModelBreakdown{{
			Model:       mockModel,
			Count:       count,
			Price:       price,
			InputSecond: &aipb.ResourceConsumptionStats{Quantity: 60 * int64(count), Price: price},
		}}}
	}
	requireSpeech := func(stats *aiservicepb.ComputeStatsResponse, total, first, second *aipb.SpeechStats) {
		t.Helper()
		grpcrequire.Equal(t, total, stats.GetTotals().GetSpeech())
		require.Len(t, stats.GetBuckets(), 1)
		grpcrequire.Equal(t, total, stats.GetBuckets()[0].GetSnapshot().GetSpeech())
		require.Len(t, stats.GetUserStats(), 2)
		for i, want := range []*aipb.SpeechStats{first, second} {
			userStats := stats.GetUserStats()[i]
			grpcrequire.Equal(t, want, userStats.GetTotals().GetSpeech())
			require.Len(t, userStats.GetBuckets(), 1)
			grpcrequire.Equal(t, want, userStats.GetBuckets()[0].GetSnapshot().GetSpeech())
		}
	}

	requireSpeech(computeStats(aipb.StatsView_STATS_VIEW_FULL), speechStats(3), speechStats(1), speechStats(2))
	price := func(count int32) *aipb.SpeechStats { return &aipb.SpeechStats{Price: speechStats(count).GetPrice()} }
	requireSpeech(computeStats(aipb.StatsView_STATS_VIEW_BASIC), price(3), price(1), price(2))
}
