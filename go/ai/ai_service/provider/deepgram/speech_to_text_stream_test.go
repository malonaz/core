package deepgram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	audiopb "github.com/malonaz/core/genproto/audio/v1"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
)

// fakeSpeechToTextStreamServer plays the gRPC client: requests closed means it half-closed.
type fakeSpeechToTextStreamServer struct {
	aiservicepb.AiService_SpeechToTextStreamServer
	ctx      context.Context
	requests chan *aiservicepb.SpeechToTextStreamRequest
	// recvErr replaces io.EOF once requests is drained.
	recvErr error
	sendErr error
	// responses is safe to read once SpeechToTextStream returns: it waits for its sender.
	responses []*aiservicepb.SpeechToTextStreamResponse
}

func (f *fakeSpeechToTextStreamServer) Context() context.Context { return f.ctx }

func (f *fakeSpeechToTextStreamServer) Recv() (*aiservicepb.SpeechToTextStreamRequest, error) {
	select {
	case request, ok := <-f.requests:
		if ok {
			return request, nil
		}
		if f.recvErr != nil {
			return nil, f.recvErr
		}
		return nil, io.EOF
	case <-f.ctx.Done():
		return nil, status.FromError(f.ctx.Err(), "receiving").Err()
	}
}

func (f *fakeSpeechToTextStreamServer) Send(response *aiservicepb.SpeechToTextStreamResponse) error {
	if f.sendErr != nil {
		return f.sendErr
	}
	f.responses = append(f.responses, response)
	return nil
}

// fakeDeepgram plays Deepgram's side of the socket; cancelClient cancels the gRPC client's context.
type fakeDeepgram func(ctx context.Context, conn *websocket.Conn, cancelClient context.CancelFunc)

func readUntilCloseStream(ctx context.Context, conn *websocket.Conn) error {
	for {
		messageType, data, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		if messageType == websocket.MessageText && strings.Contains(string(data), MessageTypeCloseStream) {
			return nil
		}
	}
}

func writeMessage(ctx context.Context, conn *websocket.Conn, message *ServerMessage) {
	data, _ := json.Marshal(message)
	_ = conn.Write(ctx, websocket.MessageText, data)
}

var updateMessage = &ServerMessage{Type: MessageTypeTurnInfo, Event: EventUpdate, TurnIndex: 1, Transcript: "hello there"}

var longTranscript = strings.Repeat("word ", 10_000)

var updateResponse = &aiservicepb.SpeechToTextStreamResponse{
	Content: &aiservicepb.SpeechToTextStreamResponse_TurnUpdate{
		TurnUpdate: &aiservicepb.SpeechToTextStreamTurnEvent{TurnIndex: 1, Transcript: "hello there"},
	},
}

func TestSpeechToTextStream(t *testing.T) {
	tests := []struct {
		name              string
		deepgram          fakeDeepgram
		audioChunkCount   int
		clientCloses      bool
		recvErr           error
		sendErr           error
		expectedCode      codes.Code
		expectedResponses []*aiservicepb.SpeechToTextStreamResponse
	}{
		{
			name: "client close flushes transcripts before deepgram drops the socket",
			deepgram: func(ctx context.Context, conn *websocket.Conn, _ context.CancelFunc) {
				if readUntilCloseStream(ctx, conn) == nil {
					writeMessage(ctx, conn, updateMessage)
					_ = conn.CloseNow()
				}
			},
			audioChunkCount:   4,
			clientCloses:      true,
			expectedCode:      codes.OK,
			expectedResponses: []*aiservicepb.SpeechToTextStreamResponse{updateResponse},
		},
		{
			name: "client close flushes transcripts before deepgram closes normally",
			deepgram: func(ctx context.Context, conn *websocket.Conn, _ context.CancelFunc) {
				if readUntilCloseStream(ctx, conn) == nil {
					writeMessage(ctx, conn, updateMessage)
					_ = conn.Close(websocket.StatusNormalClosure, "")
				}
			},
			audioChunkCount:   4,
			clientCloses:      true,
			expectedCode:      codes.OK,
			expectedResponses: []*aiservicepb.SpeechToTextStreamResponse{updateResponse},
		},
		{
			name: "a turn update past 32 KiB is forwarded",
			deepgram: func(ctx context.Context, conn *websocket.Conn, _ context.CancelFunc) {
				if readUntilCloseStream(ctx, conn) == nil {
					writeMessage(ctx, conn, &ServerMessage{Type: MessageTypeTurnInfo, Event: EventUpdate, TurnIndex: 1, Transcript: longTranscript})
					_ = conn.CloseNow()
				}
			},
			clientCloses: true,
			expectedCode: codes.OK,
			expectedResponses: []*aiservicepb.SpeechToTextStreamResponse{{
				Content: &aiservicepb.SpeechToTextStreamResponse_TurnUpdate{
					TurnUpdate: &aiservicepb.SpeechToTextStreamTurnEvent{TurnIndex: 1, Transcript: longTranscript},
				},
			}},
		},
		{
			name: "deepgram closing normally while the client streams is unavailable",
			deepgram: func(ctx context.Context, conn *websocket.Conn, _ context.CancelFunc) {
				_, _, _ = conn.Read(ctx)
				_ = conn.Close(websocket.StatusNormalClosure, "")
			},
			audioChunkCount: 32,
			expectedCode:    codes.Unavailable,
		},
		{
			name: "deepgram failing while the client streams is unavailable",
			deepgram: func(ctx context.Context, conn *websocket.Conn, _ context.CancelFunc) {
				_, _, _ = conn.Read(ctx)
				_ = conn.Close(websocket.StatusInternalError, "server restart")
			},
			audioChunkCount: 32,
			expectedCode:    codes.Unavailable,
		},
		{
			name: "deepgram dropping the socket while the client streams is unavailable",
			deepgram: func(ctx context.Context, conn *websocket.Conn, _ context.CancelFunc) {
				_, _, _ = conn.Read(ctx)
				_ = conn.CloseNow()
			},
			audioChunkCount: 32,
			expectedCode:    codes.Unavailable,
		},
		{
			name: "deepgram error closing the socket under audio writes is unknown",
			deepgram: func(ctx context.Context, conn *websocket.Conn, _ context.CancelFunc) {
				_, _, _ = conn.Read(ctx)
				writeMessage(ctx, conn, &ServerMessage{Type: MessageTypeError, Code: "INTERNAL_SERVER_ERROR", Description: "boom"})
				_ = conn.Close(websocket.StatusInternalError, "")
			},
			audioChunkCount: 32,
			expectedCode:    codes.Unknown,
		},
		{
			name: "client cancelling while audio is written is canceled",
			deepgram: func(ctx context.Context, conn *websocket.Conn, cancelClient context.CancelFunc) {
				_, _, _ = conn.Read(ctx)
				cancelClient()
				_ = readUntilCloseStream(ctx, conn)
			},
			audioChunkCount: 32,
			expectedCode:    codes.Canceled,
		},
		{
			name: "client receive failure keeps its code",
			deepgram: func(ctx context.Context, conn *websocket.Conn, _ context.CancelFunc) {
				_ = readUntilCloseStream(ctx, conn)
			},
			clientCloses: true,
			recvErr:      status.Errorf(codes.Internal, "malformed request").Err(),
			expectedCode: codes.Internal,
		},
		{
			name: "client send failure keeps its code",
			deepgram: func(ctx context.Context, conn *websocket.Conn, _ context.CancelFunc) {
				writeMessage(ctx, conn, updateMessage)
				_ = readUntilCloseStream(ctx, conn)
			},
			sendErr:      status.Errorf(codes.ResourceExhausted, "client too slow").Err(),
			expectedCode: codes.ResourceExhausted,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := websocket.Accept(w, r, nil)
				if err != nil {
					return
				}
				defer conn.CloseNow()
				test.deepgram(r.Context(), conn, cancel)
			}))
			defer server.Close()
			modelService, err := provider.NewModelService()
			require.NoError(t, err)
			client := NewClient("test-key", modelService)
			client.baseURL = "ws" + strings.TrimPrefix(server.URL, "http")
			require.NoError(t, modelService.RegisterProvider(ctx, client))

			requests := make(chan *aiservicepb.SpeechToTextStreamRequest, test.audioChunkCount+1)
			requests <- configurationRequest()
			for range test.audioChunkCount {
				requests <- audioChunkRequest()
			}
			if test.clientCloses {
				close(requests)
			}
			fakeServer := &fakeSpeechToTextStreamServer{ctx: ctx, requests: requests, recvErr: test.recvErr, sendErr: test.sendErr}

			err = client.SpeechToTextStream(fakeServer)
			if test.expectedCode == codes.OK {
				require.NoError(t, err)
			} else {
				grpcrequire.Error(t, test.expectedCode, err)
			}
			require.Empty(t, cmp.Diff(test.expectedResponses, fakeServer.responses, protocmp.Transform()))
		})
	}
}

func TestStreamError(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	expiredCtx, cancelExpired := context.WithDeadline(context.Background(), time.Now())
	defer cancelExpired()
	closedErr := fmt.Errorf("failed to write msg: %w", net.ErrClosed)

	tests := []struct {
		name         string
		ctx          context.Context
		err          error
		expectedCode codes.Code
	}{
		{name: "no error", ctx: context.Background(), err: nil, expectedCode: codes.OK},
		{name: "canceled context wins over a closed socket", ctx: canceledCtx, err: closedErr, expectedCode: codes.Canceled},
		{name: "expired context wins over a closed socket", ctx: expiredCtx, err: closedErr, expectedCode: codes.DeadlineExceeded},
		{name: "closed socket", ctx: context.Background(), err: closedErr, expectedCode: codes.Unavailable},
		{name: "close frame", ctx: context.Background(), err: websocket.CloseError{Code: websocket.StatusNormalClosure}, expectedCode: codes.Unavailable},
		{name: "dropped socket", ctx: context.Background(), err: fmt.Errorf("failed to get reader: %w", io.EOF), expectedCode: codes.Unavailable},
		{name: "network error", ctx: context.Background(), err: &net.OpError{Op: "write", Net: "tcp", Err: errors.New("connection reset by peer")}, expectedCode: codes.Unavailable},
		{name: "grpc error keeps its code", ctx: context.Background(), err: status.Errorf(codes.PermissionDenied, "denied").Err(), expectedCode: codes.PermissionDenied},
		{name: "other error", ctx: context.Background(), err: errors.New("deepgram error"), expectedCode: codes.Unknown},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := streamError(test.ctx, test.err, "streaming")
			if test.expectedCode == codes.OK {
				require.NoError(t, err)
				return
			}
			grpcrequire.Error(t, test.expectedCode, err)
		})
	}
}

func configurationRequest() *aiservicepb.SpeechToTextStreamRequest {
	return &aiservicepb.SpeechToTextStreamRequest{
		Content: &aiservicepb.SpeechToTextStreamRequest_Configuration{
			Configuration: &aiservicepb.SpeechToTextStreamConfiguration{
				Model:       "providers/deepgram/models/flux-general-en",
				AudioFormat: &audiopb.Format{SampleRate: 16000, Channels: 1, BitsPerSample: 16},
				EndOfTurn:   &aiservicepb.SpeechToTextStreamEndOfTurnConfiguration{ConfidenceThreshold: 0.85},
			},
		},
	}
}

func audioChunkRequest() *aiservicepb.SpeechToTextStreamRequest {
	return &aiservicepb.SpeechToTextStreamRequest{
		Content: &aiservicepb.SpeechToTextStreamRequest_AudioChunk{AudioChunk: &audiopb.Chunk{Data: make([]byte, 320)}},
	}
}
