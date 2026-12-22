package ai_service

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/ai/model"
	pb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	audiopb "github.com/malonaz/core/genproto/audio/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/audio"
	authentication "github.com/malonaz/core/go/authentication/v2"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

const (
	// speechUsageRecordTimeout bounds a write that outlives its call.
	speechUsageRecordTimeout = 5 * time.Second
	// multilingualLanguageCode asks a speech-to-text model to follow a speaker switching languages.
	multilingualLanguageCode = "multi"
)

// speechOwner returns the user a speech call is charged to: the parent it names, else the user calling, else nil.
// The interceptor cannot read a bidirectional stream's messages, so the parent is checked here for every speech call:
// a service account may name any user, as its grants already decided, and anyone else only themselves.
func speechOwner(ctx context.Context, parent string) (*aipb.UserRn, error) {
	session, sessionErr := authentication.GetSession(ctx)
	subject := session.GetPrincipal().GetSubject()
	if parent == "" {
		if !aipb.MatchUserRn(subject) {
			return nil, nil
		}
		parent = subject
	}
	userRn, err := aipb.ParseUserRn(parent)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	if userRn.ContainsWildcard() {
		return nil, status.Errorf(codes.InvalidArgument, "parent cannot contain wildcard").Err()
	}
	// Without a session the server authenticates no one, whatever the method.
	if sessionErr == nil && parent != subject && !authentication.PresentedByServiceAccount(session) {
		return nil, status.Errorf(codes.PermissionDenied, "speech cannot be charged to %s", parent).Err()
	}
	return userRn, nil
}

type speechUsageRecordStore interface {
	BatchInsertSpeechUsageRecords(ctx context.Context, requestIDs []string, speechUsageRecords []*model.SpeechUsageRecord) ([]*model.SpeechUsageRecord, error)
}

// speechUsageRecorder counts and stores what speech calls consumed. It writes in the background, so that neither a
// slow nor a failing database reaches the caller.
type speechUsageRecorder struct {
	store  speechUsageRecordStore
	log    *slog.Logger
	writes sync.WaitGroup
}

// record counts a call's priced usage, and stores it under its owner, if any.
func (r *speechUsageRecorder) record(ctx context.Context, speechType aipb.SpeechType, owner *aipb.UserRn, modelUsage *aipb.ModelUsage) {
	recordModelUsage(modelUsage)
	if owner == nil {
		r.log.WarnContext(ctx, "speech usage has no owner: not stored", "speech_type", speechType, "model", modelUsage.GetModel())
		return
	}
	speechUsageRecord, err := newSpeechUsageRecord(speechType, owner, modelUsage)
	if err != nil {
		r.fail(ctx, owner, modelUsage, err)
		return
	}
	ctx = context.WithoutCancel(ctx)
	r.writes.Go(func() {
		ctx, cancel := context.WithTimeout(ctx, speechUsageRecordTimeout)
		defer cancel()
		requestIDs := []string{uuid.MustNewV7().String()}
		if _, err := r.store.BatchInsertSpeechUsageRecords(ctx, requestIDs, []*model.SpeechUsageRecord{speechUsageRecord}); err != nil {
			r.fail(ctx, owner, modelUsage, err)
		}
	})
}

func (r *speechUsageRecorder) fail(ctx context.Context, owner *aipb.UserRn, modelUsage *aipb.ModelUsage, err error) {
	speechUsageRecordFailureCounter.Inc()
	r.log.ErrorContext(ctx, "storing speech usage record", "user", owner.String(), "model", modelUsage.GetModel(), "price", ai.ModelUsageCost(modelUsage), "error", err)
}

func newSpeechUsageRecord(speechType aipb.SpeechType, owner *aipb.UserRn, modelUsage *aipb.ModelUsage) (*model.SpeechUsageRecord, error) {
	now := timestamppb.Now()
	speechUsageRecord := &aipb.SpeechUsageRecord{
		Name:       owner.SpeechUsageRecordRn(aip.NewSystemGeneratedBase32ResourceID()).String(),
		CreateTime: now,
		UpdateTime: now,
		SpeechType: speechType,
		Model:      modelUsage.GetModel(),
		ModelUsage: modelUsage,
		Price:      ai.ModelUsageCost(modelUsage),
	}
	var err error
	speechUsageRecord.Etag, err = aip.ComputeETag(speechUsageRecord)
	if err != nil {
		return nil, err
	}
	return model.SpeechUsageRecordFromPb(speechUsageRecord)
}

// meteredSpeechToTextStream replays the configuration the service consumed, and counts the audio the provider sends on.
type meteredSpeechToTextStream struct {
	pb.AiService_SpeechToTextStreamServer
	firstEvent *pb.SpeechToTextStreamRequest
	// receivedByteCount is the size of the chunk the provider is handling: sent once it asks for the next message.
	receivedByteCount int
	sentByteCount     atomic.Int64
	sendMutex         sync.Mutex
}

func (s *meteredSpeechToTextStream) Recv() (*pb.SpeechToTextStreamRequest, error) {
	if event := s.firstEvent; event != nil {
		s.firstEvent = nil
		return event, nil
	}
	s.sentByteCount.Add(int64(s.receivedByteCount))
	s.receivedByteCount = 0
	request, err := s.AiService_SpeechToTextStreamServer.Recv()
	if err != nil {
		return nil, err
	}
	s.receivedByteCount = len(request.GetAudioChunk().GetData())
	return request, nil
}

// Send is safe for concurrent use: a provider's last events may race the usage the service sends.
func (s *meteredSpeechToTextStream) Send(response *pb.SpeechToTextStreamResponse) error {
	s.sendMutex.Lock()
	defer s.sendMutex.Unlock()
	return s.AiService_SpeechToTextStreamServer.Send(response)
}

// modelUsage returns the usage of the audio sent so far, nil when there is none.
func (s *meteredSpeechToTextStream) modelUsage(model string, audioFormat *audiopb.Format) (*aipb.ModelUsage, error) {
	sentByteCount := s.sentByteCount.Load()
	if sentByteCount == 0 {
		return nil, nil
	}
	duration, err := audio.CalculatePCMDuration(audioFormat, int(sentByteCount))
	if err != nil {
		return nil, err
	}
	inputSeconds := int64(duration.Round(time.Second).Seconds())
	return &aipb.ModelUsage{Model: model, InputSecond: &aipb.ResourceConsumption{Quantity: inputSeconds}}, nil
}

// textToSpeechMeter tells what a text-to-speech stream consumed: what the provider reports as it completes, else,
// once it has produced audio, all the text it was sent.
type textToSpeechMeter struct {
	model              *aipb.Model
	sentCharacterCount atomic.Int64
	audioDuration      time.Duration
	reportedModelUsage *aipb.ModelUsage
}

func (m *textToSpeechMeter) observeAudio(audioChunk *audiopb.Chunk) {
	m.audioDuration += audioChunk.GetDuration().AsDuration()
}

func (m *textToSpeechMeter) observeModelUsage(modelUsage *aipb.ModelUsage) {
	ai.SetTextToSpeechPrices(modelUsage, m.model.GetTts().GetPricing())
	m.reportedModelUsage = modelUsage
}

// modelUsage returns the priced usage of the stream, nil when there is none.
func (m *textToSpeechMeter) modelUsage() *aipb.ModelUsage {
	if m.reportedModelUsage != nil {
		return m.reportedModelUsage
	}
	if m.audioDuration == 0 {
		return nil
	}
	modelUsage := &aipb.ModelUsage{
		Model:          m.model.GetName(),
		InputCharacter: &aipb.ResourceConsumption{Quantity: m.sentCharacterCount.Load()},
		OutputSecond:   &aipb.ResourceConsumption{Quantity: int64(m.audioDuration.Seconds())},
	}
	ai.SetTextToSpeechPrices(modelUsage, m.model.GetTts().GetPricing())
	return modelUsage
}

type meteredTextToSpeechStream struct {
	pb.AiService_TextToSpeechStreamServer
	meter *textToSpeechMeter
}

func (s *meteredTextToSpeechStream) Send(response *pb.TextToSpeechStreamResponse) error {
	switch content := response.GetContent().(type) {
	case *pb.TextToSpeechStreamResponse_AudioChunk:
		s.meter.observeAudio(content.AudioChunk)
	case *pb.TextToSpeechStreamResponse_ModelUsage:
		s.meter.observeModelUsage(content.ModelUsage)
	}
	return s.AiService_TextToSpeechStreamServer.Send(response)
}

type meteredStreamTextToSpeech struct {
	pb.AiService_StreamTextToSpeechServer
	meter *textToSpeechMeter
	// receivedCharacterCount is the size of the text the provider is handling: sent once it asks for the next message.
	receivedCharacterCount int
}

func (s *meteredStreamTextToSpeech) Recv() (*pb.StreamTextToSpeechRequest, error) {
	s.meter.sentCharacterCount.Add(int64(s.receivedCharacterCount))
	s.receivedCharacterCount = 0
	request, err := s.AiService_StreamTextToSpeechServer.Recv()
	if err != nil {
		return nil, err
	}
	s.receivedCharacterCount = utf8.RuneCountInString(request.GetText())
	return request, nil
}

func (s *meteredStreamTextToSpeech) Send(response *pb.StreamTextToSpeechResponse) error {
	switch content := response.GetContent().(type) {
	case *pb.StreamTextToSpeechResponse_AudioChunk:
		s.meter.observeAudio(content.AudioChunk)
	case *pb.StreamTextToSpeechResponse_ModelUsage:
		s.meter.observeModelUsage(content.ModelUsage)
	}
	return s.AiService_StreamTextToSpeechServer.Send(response)
}
