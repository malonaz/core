package xai

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc/codes"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	"github.com/malonaz/core/go/audio"
	"github.com/malonaz/core/go/grpc/status"
)

const websocketEndpoint = "wss://api.x.ai/v1/realtime/audio/transcriptions"

type websocketConfigMessage struct {
	Type string              `json:"type"`
	Data websocketConfigData `json:"data"`
}

type websocketConfigData struct {
	Encoding             string `json:"encoding"`
	SampleRateHertz      int    `json:"sample_rate_hertz"`
	EnableInterimResults bool   `json:"enable_interim_results"`
}

type websocketAudioMessage struct {
	Type string             `json:"type"`
	Data websocketAudioData `json:"data"`
}

type websocketAudioData struct {
	Audio string `json:"audio"`
}

type websocketResponse struct {
	Data struct {
		Type string `json:"type"`
		Data struct {
			Event      string `json:"event,omitempty"`
			Transcript string `json:"transcript,omitempty"`
			IsFinal    bool   `json:"is_final,omitempty"`
		} `json:"data"`
	} `json:"data"`
	Error string `json:"error,omitempty"`
}

type turnState struct {
	index             int32
	inTurn            bool
	accumulatedFinals string
	currentInterim    string
}

func (t *turnState) startTurn() {
	t.inTurn = true
	t.index++
	t.accumulatedFinals = ""
	t.currentInterim = ""
}

func (t *turnState) addFinal(transcript string) {
	t.accumulatedFinals += transcript
	t.currentInterim = ""
}

func (t *turnState) setInterim(transcript string) string {
	t.currentInterim = transcript
	return t.accumulatedFinals + t.currentInterim
}

func (t *turnState) endTurn() (string, bool) {
	if !t.inTurn {
		return "", false
	}
	transcript := t.accumulatedFinals
	t.inTurn = false
	t.accumulatedFinals = ""
	t.currentInterim = ""
	return transcript, true
}

func (c *Client) SpeechToTextStream(srv aiservicepb.AiService_SpeechToTextStreamServer) error {
	ctx := srv.Context()

	event, err := srv.Recv()
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "receiving first message: %v", err).Err()
	}
	configuration := event.GetConfiguration()
	if configuration == nil {
		return status.Errorf(codes.InvalidArgument, "first event must contain configuration").Err()
	}

	getModelRequest := &aiservicepb.GetModelRequest{Name: configuration.Model}
	if _, err := c.modelService.GetModel(ctx, getModelRequest); err != nil {
		return err
	}

	header := http.Header{}
	header.Set("Authorization", "Bearer "+c.apiKey)
	connection, _, err := websocket.DefaultDialer.DialContext(ctx, websocketEndpoint, header)
	if err != nil {
		return status.Errorf(codes.Unavailable, "connecting to xai websocket: %v", err).Err()
	}
	defer connection.Close()

	resampleAudio := func(input []byte) []byte { return input }
	sampleRateHertz := int(configuration.AudioFormat.SampleRate)
	if sampleRateHertz == 8_000 {
		sampleRateHertz = 16_000
		resampleAudio = func(input []byte) []byte {
			return audio.ResamplePCM16(input, 8_000, 16_000)
		}
	}
	configMsg := websocketConfigMessage{
		Type: "config",
		Data: websocketConfigData{
			Encoding:             "linear16",
			SampleRateHertz:      sampleRateHertz,
			EnableInterimResults: true,
		},
	}
	if err := connection.WriteJSON(configMsg); err != nil {
		return provider.TransportError(ctx, err, "sending configuration").Err()
	}

	errChan := make(chan error, 2)
	state := &turnState{}

	sendTurnStart := func() error {
		return srv.Send(&aiservicepb.SpeechToTextStreamResponse{
			Content: &aiservicepb.SpeechToTextStreamResponse_TurnStart{
				TurnStart: &aiservicepb.SpeechToTextStreamTurnEvent{TurnIndex: state.index},
			},
		})
	}

	readResponses := func() error {
		for {
			_, rawMsg, err := connection.ReadMessage()
			if err != nil {
				if websocket.IsCloseError(err, websocket.CloseNormalClosure) {
					return nil
				}
				// gorilla's name for a connection dropped without a close frame.
				if websocket.IsCloseError(err, websocket.CloseAbnormalClosure) {
					err = io.ErrUnexpectedEOF
				}
				return provider.TransportError(ctx, err, "reading websocket response").Err()
			}

			var response websocketResponse
			if err := json.Unmarshal(rawMsg, &response); err != nil {
				return status.Errorf(codes.Internal, "unmarshaling websocket response: %w", err).Err()
			}

			if response.Error != "" {
				return status.Errorf(codes.Internal, "xai error: %s", response.Error).Err()
			}

			switch response.Data.Type {
			case "voice_activity":
				switch response.Data.Data.Event {
				case "end":
					transcript, wasInTurn := state.endTurn()
					if wasInTurn {
						if err := srv.Send(&aiservicepb.SpeechToTextStreamResponse{
							Content: &aiservicepb.SpeechToTextStreamResponse_TurnEnd{
								TurnEnd: &aiservicepb.SpeechToTextStreamTurnEvent{
									TurnIndex:  state.index,
									Transcript: transcript,
								},
							},
						}); err != nil {
							return status.Errorf(codes.Internal, "sending turn end: %v", err).Err()
						}
					}

				default:
					slog.WarnContext(ctx, "unknown event type", "raw_message", string(rawMsg))
				}

			case "transcript":
				transcript := response.Data.Data.Transcript
				if !state.inTurn {
					state.startTurn()
					if err := sendTurnStart(); err != nil {
						return status.Errorf(codes.Internal, "sending turn start: %v", err).Err()
					}
				}
				if response.Data.Data.IsFinal {
					state.addFinal(transcript)
				} else if transcript != "" {
					if err := srv.Send(&aiservicepb.SpeechToTextStreamResponse{
						Content: &aiservicepb.SpeechToTextStreamResponse_TurnUpdate{
							TurnUpdate: &aiservicepb.SpeechToTextStreamTurnEvent{
								TurnIndex:  state.index,
								Transcript: state.setInterim(transcript),
							},
						},
					}); err != nil {
						return status.Errorf(codes.Internal, "sending turn update: %v", err).Err()
					}
				}

			default:
				slog.WarnContext(ctx, "unknown event type", "raw_message", string(rawMsg))
			}
		}
	}
	go func() {
		errChan <- readResponses()
	}()

	forwardAudio := func() error {
		for {
			message, err := srv.Recv()
			if err == io.EOF {
				connection.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
				return nil
			}
			if err != nil {
				return status.Errorf(codes.Internal, "receiving audio: %v", err).Err()
			}
			if chunk := message.GetAudioChunk(); chunk != nil {
				audioMsg := websocketAudioMessage{
					Type: "audio",
					Data: websocketAudioData{Audio: base64.StdEncoding.EncodeToString(resampleAudio(chunk.Data))},
				}
				if err := connection.WriteJSON(audioMsg); err != nil {
					return provider.TransportError(ctx, err, "sending audio").Err()
				}
			}
		}
	}
	go func() {
		errChan <- forwardAudio()
	}()

	return <-errChan
}
