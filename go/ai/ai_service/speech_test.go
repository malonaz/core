package ai_service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/ai/model"
	pb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	audiopb "github.com/malonaz/core/genproto/audio/v1"
	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	"github.com/malonaz/core/go/authentication/v2/authenticationtest"
	"github.com/malonaz/core/go/grpc/grpcinproc"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	speechModel  = "providers/mock/models/mock-1"
	alice        = "organizations/acme/users/alice"
	bob          = "organizations/acme/users/bob"
	speechToText = aipb.SpeechType_SPEECH_TYPE_SPEECH_TO_TEXT
	textToSpeech = aipb.SpeechType_SPEECH_TYPE_TEXT_TO_SPEECH
)

var (
	errStore        = errors.New("database is down")
	errProvider     = status.Errorf(codes.Unavailable, "provider went away").Err()
	speechPCMFormat = &audiopb.Format{SampleRate: 8000, Channels: 1, BitsPerSample: 16}
)

// fakeSpeechProvider behaves as each test sets it to. The unary call hears 60 seconds in any audio.
type fakeSpeechProvider struct {
	speechToTextStream func(pb.AiService_SpeechToTextStreamServer) error
	textToSpeechStream func(*pb.TextToSpeechStreamRequest, pb.AiService_TextToSpeechStreamServer) error
	streamTextToSpeech func(pb.AiService_StreamTextToSpeechServer) error
}

func (p *fakeSpeechProvider) ProviderId() string          { return provider.Mock }
func (p *fakeSpeechProvider) Start(context.Context) error { return nil }
func (p *fakeSpeechProvider) Stop()                       {}

func (p *fakeSpeechProvider) SpeechToText(context.Context, *pb.SpeechToTextRequest) (*pb.SpeechToTextResponse, error) {
	return &pb.SpeechToTextResponse{ModelUsage: &aipb.ModelUsage{Model: speechModel, InputSecond: &aipb.ResourceConsumption{Quantity: 60}}}, nil
}

func (p *fakeSpeechProvider) SpeechToTextStream(srv pb.AiService_SpeechToTextStreamServer) error {
	return p.speechToTextStream(srv)
}

func (p *fakeSpeechProvider) TextToSpeechStream(request *pb.TextToSpeechStreamRequest, srv pb.AiService_TextToSpeechStreamServer) error {
	return p.textToSpeechStream(request, srv)
}

func (p *fakeSpeechProvider) StreamTextToSpeech(_ *pb.StreamTextToSpeechConfiguration, srv pb.AiService_StreamTextToSpeechServer) error {
	return p.streamTextToSpeech(srv)
}

type fakeSpeechUsageRecordStore struct {
	err     error
	records []*model.SpeechUsageRecord
}

func (s *fakeSpeechUsageRecordStore) BatchInsertSpeechUsageRecords(
	ctx context.Context, _ []string, records []*model.SpeechUsageRecord,
) ([]*model.SpeechUsageRecord, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if s.err != nil {
		return nil, s.err
	}
	s.records = append(s.records, records...)
	return records, nil
}

func newSpeechService(t *testing.T, speechProvider *fakeSpeechProvider) (*Service, *fakeSpeechUsageRecordStore) {
	t.Helper()
	store := &fakeSpeechUsageRecordStore{}
	service := &Service{
		runtime: &runtime{
			VoiceService:        provider.NewVoiceService(),
			ModelService:        provider.NewModelService(),
			speechUsageRecorder: &speechUsageRecorder{store: store, log: slog.Default()},
		},
		log: slog.Default(),
	}
	require.NoError(t, service.RegisterProvider(t.Context(), speechProvider))
	return service, store
}

// storedRecord is a record's caller-visible content: what a test asserts whole.
type storedRecord struct {
	Parent string
	Type   aipb.SpeechType
	Usage  *aipb.ModelUsage
	Price  float64
}

func requireRecords(t *testing.T, service *Service, store *fakeSpeechUsageRecordStore, want ...storedRecord) {
	t.Helper()
	service.speechUsageRecorder.writes.Wait()
	var got []storedRecord
	for _, record := range store.records {
		speechUsageRecord, err := record.ToPb()
		require.NoError(t, err)
		speechUsageRecordRn, err := aipb.ParseSpeechUsageRecordRn(speechUsageRecord.GetName())
		require.NoError(t, err)
		require.Equal(t, speechUsageRecord.GetModelUsage().GetModel(), speechUsageRecord.GetModel())
		require.NotEmpty(t, speechUsageRecord.GetEtag())
		got = append(got, storedRecord{
			Parent: speechUsageRecordRn.UserRn().String(),
			Type:   speechUsageRecord.GetSpeechType(),
			Usage:  speechUsageRecord.GetModelUsage(),
			Price:  speechUsageRecord.GetPrice(),
		})
	}
	require.Empty(t, cmp.Diff(want, got, protocmp.Transform()))
}

func counterValue(t *testing.T, counter prometheus.Counter) float64 {
	t.Helper()
	metric := &dto.Metric{}
	require.NoError(t, counter.Write(metric))
	return metric.GetCounter().GetValue()
}

func inputSeconds(quantity int64, price float64) *aipb.ModelUsage {
	return &aipb.ModelUsage{Model: speechModel, InputSecond: &aipb.ResourceConsumption{Quantity: quantity, Price: price}}
}

func characters(quantity int64, price float64, outputSeconds int64) *aipb.ModelUsage {
	return &aipb.ModelUsage{
		Model:          speechModel,
		InputCharacter: &aipb.ResourceConsumption{Quantity: quantity, Price: price},
		OutputSecond:   &aipb.ResourceConsumption{Quantity: outputSeconds},
	}
}

func sessionOf(principal, caller string) *authenticationpb.Session {
	session := &authenticationpb.Session{}
	if principal != "" {
		session.Principal = &authenticationpb.Principal{Subject: principal}
	}
	if caller != "" {
		session.Caller = &authenticationpb.Principal{Subject: caller}
	}
	return session
}

func newSpeechToTextRequest(parent string) *pb.SpeechToTextRequest {
	return &pb.SpeechToTextRequest{Model: speechModel, Parent: parent, AudioFormat: speechPCMFormat}
}

func TestSpeechOwner(t *testing.T) {
	tests := []struct {
		name    string
		session *authenticationpb.Session
		parent  string
		want    string
		code    codes.Code
	}{
		{name: "a user, no parent", session: sessionOf(alice, ""), want: alice},
		{name: "a user naming themselves", session: sessionOf(alice, ""), parent: alice, want: alice},
		{name: "a user naming another", session: sessionOf(alice, ""), parent: bob, code: codes.PermissionDenied},
		{name: "a carried user, no parent", session: sessionOf(alice, "serviceAccounts/engine-service"), want: alice},
		{name: "a service carrying a user, naming another", session: sessionOf(alice, "serviceAccounts/engine-service"), parent: bob, want: bob},
		{name: "a service, no parent", session: sessionOf("serviceAccounts/mailbot", "")},
		{name: "a service naming a user", session: sessionOf("serviceAccounts/mailbot", ""), parent: bob, want: bob},
		{name: "anonymous, no parent", session: sessionOf("", "")},
		{name: "anonymous naming a user", session: sessionOf("", ""), parent: bob, code: codes.PermissionDenied},
		{name: "no authentication, no parent"},
		{name: "no authentication, a parent", parent: bob, want: bob},
		{name: "wildcard parent", session: sessionOf("serviceAccounts/mailbot", ""), parent: "organizations/acme/users/-", code: codes.InvalidArgument},
		{name: "malformed parent", session: sessionOf(alice, ""), parent: "users/alice", code: codes.InvalidArgument},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			if test.session != nil {
				ctx = authenticationtest.NewContext(ctx, test.session)
			}
			owner, err := speechOwner(ctx, test.parent)
			if test.code != codes.OK {
				grpcrequire.Error(t, test.code, err)
				return
			}
			require.NoError(t, err)
			if test.want == "" {
				require.Nil(t, owner)
				return
			}
			require.Equal(t, test.want, owner.String())
		})
	}
}

// Every speech method refuses to charge another user, before calling the provider.
func TestSpeechRefusesAnotherUsersParent(t *testing.T) {
	service, store := newSpeechService(t, &fakeSpeechProvider{})
	ctx := authenticationtest.NewContext(t.Context(), sessionOf(alice, ""))

	calls := map[string]func() error{
		"SpeechToText": func() error {
			_, err := service.SpeechToText(ctx, newSpeechToTextRequest(bob))
			return err
		},
		"SpeechToTextStream": func() error {
			_, err := openSpeechToTextStream(t, ctx, service, bob).Recv()
			return err
		},
		"TextToSpeech": func() error {
			_, err := service.TextToSpeech(ctx, newTextToSpeechRequest(bob))
			return err
		},
		"TextToSpeechStream": func() error {
			_, err := openTextToSpeechStream(t, ctx, service, bob).Recv()
			return err
		},
		"StreamTextToSpeech": func() error {
			_, err := openStreamTextToSpeech(t, ctx, service, bob).Recv()
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) { grpcrequire.Error(t, codes.PermissionDenied, call()) })
	}
	requireRecords(t, service, store)
}

func TestSpeechToTextUsage(t *testing.T) {
	tests := []struct {
		name         string
		languageCode string
		keyterms     []string
		price        float64
	}{
		{name: "base", price: 0.6},
		{name: "one language", languageCode: "es", price: 0.6},
		{name: "multilingual", languageCode: "multi", price: 1.2},
		{name: "keyterms", keyterms: []string{"Hearth"}, price: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			service, store := newSpeechService(t, &fakeSpeechProvider{})
			ctx := authenticationtest.NewContext(t.Context(), sessionOf(alice, ""))
			request := newSpeechToTextRequest("")
			request.LanguageCode, request.Keyterms = test.languageCode, test.keyterms

			response, err := service.SpeechToText(ctx, request)
			require.NoError(t, err)
			usage := inputSeconds(60, test.price)
			grpcrequire.Equal(t, usage, response.GetModelUsage())
			requireRecords(t, service, store, storedRecord{Parent: alice, Type: speechToText, Usage: usage, Price: test.price})
		})
	}
}

func TestSpeechWithoutOwner(t *testing.T) {
	service, store := newSpeechService(t, &fakeSpeechProvider{})
	ctx := authenticationtest.NewContext(t.Context(), sessionOf("serviceAccounts/mailbot", ""))
	seconds := counterValue(t, secondCounter.WithLabelValues("mock", "mock-1", "input"))
	cost := counterValue(t, speechCostCounter.WithLabelValues("mock", "mock-1", "input_second"))

	_, err := service.SpeechToText(ctx, newSpeechToTextRequest(""))
	require.NoError(t, err)
	requireRecords(t, service, store)
	require.InDelta(t, seconds+60, counterValue(t, secondCounter.WithLabelValues("mock", "mock-1", "input")), 1e-9)
	require.InDelta(t, cost+0.6, counterValue(t, speechCostCounter.WithLabelValues("mock", "mock-1", "input_second")), 1e-9)
}

func TestSpeechUsageStorageFailure(t *testing.T) {
	service, store := newSpeechService(t, &fakeSpeechProvider{})
	store.err = errStore
	failures := counterValue(t, speechUsageRecordFailureCounter)

	response, err := service.SpeechToText(t.Context(), newSpeechToTextRequest(alice))
	require.NoError(t, err)
	grpcrequire.Equal(t, inputSeconds(60, 0.6), response.GetModelUsage())
	requireRecords(t, service, store)
	require.InDelta(t, failures+1, counterValue(t, speechUsageRecordFailureCounter), 1e-9)
}

func openSpeechToTextStream(t *testing.T, ctx context.Context, service *Service, parent string) pb.AiService_SpeechToTextStreamClient {
	t.Helper()
	stream, err := grpcinproc.NewBidiStreamAsClient[
		pb.SpeechToTextStreamRequest, pb.SpeechToTextStreamResponse, pb.AiService_SpeechToTextStreamServer,
	](service.SpeechToTextStream)(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&pb.SpeechToTextStreamRequest{Content: &pb.SpeechToTextStreamRequest_Configuration{
		Configuration: &pb.SpeechToTextStreamConfiguration{Model: speechModel, AudioFormat: speechPCMFormat, Parent: parent},
	}}))
	return stream
}

// sendAudio sends seconds of audio that the client declares to last no time.
func sendAudio(t *testing.T, stream pb.AiService_SpeechToTextStreamClient, seconds int) {
	t.Helper()
	audioChunk := &audiopb.Chunk{Index: 2, Duration: durationpb.New(0), Data: make([]byte, seconds*16000)}
	require.NoError(t, stream.Send(&pb.SpeechToTextStreamRequest{Content: &pb.SpeechToTextStreamRequest_AudioChunk{AudioChunk: audioChunk}}))
}

// transcribe takes audio until the client is done, or fails after failAfter chunks when set.
func transcribe(failAfter int) func(pb.AiService_SpeechToTextStreamServer) error {
	return func(srv pb.AiService_SpeechToTextStreamServer) error {
		for i := 0; ; i++ {
			// The configuration comes first.
			if failAfter > 0 && i > failAfter+1 {
				return errProvider
			}
			if _, err := srv.Recv(); err != nil {
				if err == io.EOF {
					return nil
				}
				return err
			}
		}
	}
}

func TestSpeechToTextStreamUsage(t *testing.T) {
	usage := inputSeconds(5, 0.05)
	record := storedRecord{Parent: alice, Type: speechToText, Usage: usage, Price: 0.05}

	t.Run("normal end", func(t *testing.T) {
		service, store := newSpeechService(t, &fakeSpeechProvider{speechToTextStream: transcribe(0)})
		stream := openSpeechToTextStream(t, t.Context(), service, alice)
		sendAudio(t, stream, 2)
		sendAudio(t, stream, 3)
		require.NoError(t, stream.CloseSend())

		response, err := stream.Recv()
		require.NoError(t, err)
		want := &pb.SpeechToTextStreamResponse{Content: &pb.SpeechToTextStreamResponse_ModelUsage{ModelUsage: usage}}
		grpcrequire.Equal(t, want, response)
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
		requireRecords(t, service, store, record)
	})

	t.Run("no audio", func(t *testing.T) {
		service, store := newSpeechService(t, &fakeSpeechProvider{speechToTextStream: transcribe(0)})
		stream := openSpeechToTextStream(t, t.Context(), service, alice)
		require.NoError(t, stream.CloseSend())
		_, err := stream.Recv()
		require.ErrorIs(t, err, io.EOF)
		requireRecords(t, service, store)
	})

	t.Run("client cancel", func(t *testing.T) {
		done := make(chan error, 1)
		service, store := newSpeechService(t, &fakeSpeechProvider{speechToTextStream: transcribe(0)})
		ctx, cancel := context.WithCancel(t.Context())
		stream, err := grpcinproc.NewBidiStreamAsClient[
			pb.SpeechToTextStreamRequest, pb.SpeechToTextStreamResponse, pb.AiService_SpeechToTextStreamServer,
		](func(srv pb.AiService_SpeechToTextStreamServer) error {
			err := service.SpeechToTextStream(srv)
			done <- err
			return err
		})(ctx)
		require.NoError(t, err)
		configuration := &pb.SpeechToTextStreamConfiguration{Model: speechModel, AudioFormat: speechPCMFormat, Parent: alice}
		require.NoError(t, stream.Send(&pb.SpeechToTextStreamRequest{Content: &pb.SpeechToTextStreamRequest_Configuration{Configuration: configuration}}))
		sendAudio(t, stream, 2)
		sendAudio(t, stream, 3)
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		requireRecords(t, service, store, record)
	})

	t.Run("provider error", func(t *testing.T) {
		service, store := newSpeechService(t, &fakeSpeechProvider{speechToTextStream: transcribe(2)})
		stream := openSpeechToTextStream(t, t.Context(), service, alice)
		sendAudio(t, stream, 2)
		sendAudio(t, stream, 3)
		// Taken by the provider, which fails before sending it on.
		sendAudio(t, stream, 7)
		_, err := stream.Recv()
		grpcrequire.Error(t, codes.Unavailable, err)
		requireRecords(t, service, store, record)
	})
}

func newTextToSpeechRequest(parent string) *pb.TextToSpeechRequest {
	return &pb.TextToSpeechRequest{
		Model:          speechModel,
		VoiceSelection: &pb.TextToSpeechRequest_ProviderVoiceId{ProviderVoiceId: "voice"},
		Text:           "¡Olé!",
		Parent:         parent,
	}
}

func openTextToSpeechStream(t *testing.T, ctx context.Context, service *Service, parent string) pb.AiService_TextToSpeechStreamClient {
	t.Helper()
	stream, err := grpcinproc.NewServerStreamAsClient[
		pb.TextToSpeechStreamRequest, pb.TextToSpeechStreamResponse, pb.AiService_TextToSpeechStreamServer,
	](service.TextToSpeechStream)(ctx, &pb.TextToSpeechStreamRequest{
		Model:          speechModel,
		VoiceSelection: &pb.TextToSpeechStreamRequest_ProviderVoiceId{ProviderVoiceId: "voice"},
		Text:           "¡Olé!",
		Parent:         parent,
	})
	require.NoError(t, err)
	return stream
}

func newAudioChunk(duration time.Duration) *audiopb.Chunk {
	return &audiopb.Chunk{Index: 1, CaptureTime: timestamppb.Now(), Duration: durationpb.New(duration), Data: []byte{0, 0}}
}

// synthesize says the text in two seconds, reporting its usage unless it fails first.
func synthesize(err error) func(*pb.TextToSpeechStreamRequest, pb.AiService_TextToSpeechStreamServer) error {
	return func(_ *pb.TextToSpeechStreamRequest, srv pb.AiService_TextToSpeechStreamServer) error {
		responses := []*pb.TextToSpeechStreamResponse{
			{Content: &pb.TextToSpeechStreamResponse_AudioFormat{AudioFormat: speechPCMFormat}},
			{Content: &pb.TextToSpeechStreamResponse_AudioChunk{AudioChunk: newAudioChunk(2 * time.Second)}},
		}
		if err == nil {
			responses = append(responses, &pb.TextToSpeechStreamResponse{
				Content: &pb.TextToSpeechStreamResponse_ModelUsage{ModelUsage: characters(4, 0, 2)},
			})
		}
		for _, response := range responses {
			if err := srv.Send(response); err != nil {
				return err
			}
		}
		return err
	}
}

// The unary call runs over the streaming one: its usage is counted and stored once.
func TestTextToSpeechUsage(t *testing.T) {
	service, store := newSpeechService(t, &fakeSpeechProvider{textToSpeechStream: synthesize(nil)})
	requests := counterValue(t, requestCounter.WithLabelValues("mock", "mock-1"))
	characterCount := counterValue(t, characterCounter.WithLabelValues("mock", "mock-1"))

	response, err := service.TextToSpeech(t.Context(), newTextToSpeechRequest(alice))
	require.NoError(t, err)
	usage := characters(4, 0.0004, 2)
	grpcrequire.Equal(t, usage, response.GetModelUsage())
	requireRecords(t, service, store, storedRecord{Parent: alice, Type: textToSpeech, Usage: usage, Price: 0.0004})
	require.InDelta(t, requests+1, counterValue(t, requestCounter.WithLabelValues("mock", "mock-1")), 1e-9)
	require.InDelta(t, characterCount+4, counterValue(t, characterCounter.WithLabelValues("mock", "mock-1")), 1e-9)
}

func TestTextToSpeechStreamInterruptedUsage(t *testing.T) {
	t.Run("after audio", func(t *testing.T) {
		service, store := newSpeechService(t, &fakeSpeechProvider{textToSpeechStream: synthesize(errProvider)})
		stream := openTextToSpeechStream(t, t.Context(), service, alice)
		var err error
		for err == nil {
			_, err = stream.Recv()
		}
		grpcrequire.Error(t, codes.Unavailable, err)
		requireRecords(t, service, store, storedRecord{Parent: alice, Type: textToSpeech, Usage: characters(5, 0.0005, 2), Price: 0.0005})
	})

	t.Run("before any audio", func(t *testing.T) {
		fail := func(*pb.TextToSpeechStreamRequest, pb.AiService_TextToSpeechStreamServer) error { return errProvider }
		service, store := newSpeechService(t, &fakeSpeechProvider{textToSpeechStream: fail})
		_, err := openTextToSpeechStream(t, t.Context(), service, alice).Recv()
		grpcrequire.Error(t, codes.Unavailable, err)
		requireRecords(t, service, store)
	})
}

func openStreamTextToSpeech(t *testing.T, ctx context.Context, service *Service, parent string) pb.AiService_StreamTextToSpeechClient {
	t.Helper()
	stream, err := grpcinproc.NewBidiStreamAsClient[
		pb.StreamTextToSpeechRequest, pb.StreamTextToSpeechResponse, pb.AiService_StreamTextToSpeechServer,
	](service.StreamTextToSpeech)(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&pb.StreamTextToSpeechRequest{Content: &pb.StreamTextToSpeechRequest_Configuration{
		Configuration: &pb.StreamTextToSpeechConfiguration{
			Model:          speechModel,
			VoiceSelection: &pb.StreamTextToSpeechConfiguration_ProviderVoiceId{ProviderVoiceId: "voice"},
			Parent:         parent,
		},
	}}))
	return stream
}

func TestStreamTextToSpeechUsage(t *testing.T) {
	// speak says each text in a second. Once the client is done, it reports three billable characters or fails.
	speak := func(err error) func(pb.AiService_StreamTextToSpeechServer) error {
		return func(srv pb.AiService_StreamTextToSpeechServer) error {
			for {
				if _, recvErr := srv.Recv(); recvErr == io.EOF {
					break
				} else if recvErr != nil {
					return recvErr
				}
				response := &pb.StreamTextToSpeechResponse{Content: &pb.StreamTextToSpeechResponse_AudioChunk{AudioChunk: newAudioChunk(time.Second)}}
				if sendErr := srv.Send(response); sendErr != nil {
					return sendErr
				}
			}
			if err != nil {
				return err
			}
			return srv.Send(&pb.StreamTextToSpeechResponse{Content: &pb.StreamTextToSpeechResponse_ModelUsage{ModelUsage: characters(3, 0, 2)}})
		}
	}
	tests := []struct {
		name  string
		err   error
		usage *aipb.ModelUsage
		price float64
	}{
		{name: "normal end: what the provider bills", usage: characters(3, 0.0003, 2), price: 0.0003},
		{name: "provider error: the text it was sent", err: errProvider, usage: characters(10, 0.001, 2), price: 0.001},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			service, store := newSpeechService(t, &fakeSpeechProvider{streamTextToSpeech: speak(test.err)})
			stream := openStreamTextToSpeech(t, t.Context(), service, alice)
			for range 2 {
				require.NoError(t, stream.Send(&pb.StreamTextToSpeechRequest{Content: &pb.StreamTextToSpeechRequest_Text{Text: "¡Olé!"}}))
				_, err := stream.Recv()
				require.NoError(t, err)
			}
			require.NoError(t, stream.CloseSend())
			var err error
			for err == nil {
				_, err = stream.Recv()
			}
			if test.err == nil {
				require.ErrorIs(t, err, io.EOF)
			} else {
				require.Equal(t, test.err, err)
			}
			requireRecords(t, service, store, storedRecord{Parent: alice, Type: textToSpeech, Usage: test.usage, Price: test.price})
		})
	}
}
