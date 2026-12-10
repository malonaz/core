package deepgram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/malonaz/core/go/ai/ai_service/provider"
)

// readLimitBytes replaces coder/websocket's 32 KiB default: a long turn's TurnInfo lists every word of it.
const readLimitBytes = 1 << 20

const (
	pingIntervalDuration   = 30 * time.Second
	defaultBaseURL         = "wss://api.deepgram.com"
	EncodingLinear16       = "linear16"
	EncodingLinear32       = "linear32"
	MessageTypeConnected   = "Connected"
	MessageTypeTurnInfo    = "TurnInfo"
	MessageTypeError       = "Error"
	MessageTypeCloseStream = "CloseStream"
	MessageTypeConfigure   = "Configure"
	EventUpdate            = "Update"
	EventStartOfTurn       = "StartOfTurn"
	EventEagerEndOfTurn    = "EagerEndOfTurn"
	EventTurnResumed       = "TurnResumed"
	EventEndOfTurn         = "EndOfTurn"
)

type Client struct {
	apiKey       string
	baseURL      string
	restBaseURL  string
	modelService *provider.ModelService
}

func NewClient(apiKey string, modelService *provider.ModelService) *Client {
	return &Client{apiKey: apiKey, baseURL: defaultBaseURL, restBaseURL: defaultRESTBaseURL, modelService: modelService}
}

func (c *Client) ProviderId() string          { return provider.Deepgram }
func (c *Client) Start(context.Context) error { return nil }
func (c *Client) Stop()                       {}

type ListenOptions struct {
	Model             string
	Encoding          string
	SampleRate        int
	EagerEotThreshold float64
	EotThreshold      float64
	EotTimeoutMs      int
}

type ListenConnection struct {
	conn    *websocket.Conn
	closing atomic.Bool
}

func (c *Client) Listen(ctx context.Context, opts *ListenOptions) (*ListenConnection, error) {
	params := url.Values{}
	params.Set("model", opts.Model)
	params.Set("encoding", opts.Encoding)
	params.Set("sample_rate", fmt.Sprintf("%d", opts.SampleRate))
	if opts.EotThreshold > 0 {
		params.Set("eot_threshold", fmt.Sprintf("%f", opts.EotThreshold))
	}
	if opts.EagerEotThreshold > 0 {
		params.Set("eager_eot_threshold", fmt.Sprintf("%f", opts.EagerEotThreshold))
	}
	if opts.EotTimeoutMs > 0 {
		params.Set("eot_timeout_ms", fmt.Sprintf("%d", opts.EotTimeoutMs))
	}

	wsURL := fmt.Sprintf("%s/v2/listen?%s", c.baseURL, params.Encode())
	header := http.Header{}
	header.Set("Authorization", fmt.Sprintf("token %s", c.apiKey))

	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{HTTPHeader: header})
	if err != nil {
		return nil, fmt.Errorf("dialing deepgram: %w", err)
	}
	conn.SetReadLimit(readLimitBytes)
	return &ListenConnection{conn: conn}, nil
}

func (lc *ListenConnection) SendAudio(ctx context.Context, audio []byte) error {
	return lc.conn.Write(ctx, websocket.MessageBinary, audio)
}

// CloseStream asks Deepgram to transcribe the audio it holds, then close the socket.
func (lc *ListenConnection) CloseStream(ctx context.Context) error {
	lc.closing.Store(true)
	data, err := json.Marshal(map[string]string{"type": MessageTypeCloseStream})
	if err != nil {
		return err
	}
	return lc.conn.Write(ctx, websocket.MessageText, data)
}

type ConfigureOptions struct {
	Type          string            `json:"type"`
	Thresholds    *ConfigThresholds `json:"thresholds,omitempty"`
	Keyterms      any               `json:"keyterms,omitempty"`
	LanguageHints []string          `json:"language_hints,omitempty"`
}

type ConfigThresholds struct {
	EagerEotThreshold *float64 `json:"eager_eot_threshold,omitempty"`
	EotThreshold      *float64 `json:"eot_threshold,omitempty"`
	EotTimeoutMs      *int     `json:"eot_timeout_ms,omitempty"`
}

func (lc *ListenConnection) Configure(ctx context.Context, opts *ConfigureOptions) error {
	opts.Type = MessageTypeConfigure
	data, err := json.Marshal(opts)
	if err != nil {
		return err
	}
	return lc.conn.Write(ctx, websocket.MessageText, data)
}

func (lc *ListenConnection) Close() error {
	return lc.conn.Close(websocket.StatusNormalClosure, "closing")
}

type ServerMessage struct {
	Type                string   `json:"type"`
	RequestID           string   `json:"request_id"`
	Event               string   `json:"event"`
	Transcript          string   `json:"transcript"`
	Code                string   `json:"code"`
	Description         string   `json:"description"`
	SequenceID          float64  `json:"sequence_id"`
	TurnIndex           int32    `json:"turn_index"`
	EndOfTurnConfidence float64  `json:"end_of_turn_confidence"`
	Languages           []string `json:"languages"`
	LanguagesHinted     []string `json:"languages_hinted"`
}

// ReceiveMessage returns io.EOF once Deepgram has closed the socket CloseStream asked it to.
func (lc *ListenConnection) ReceiveMessage(ctx context.Context) (*ServerMessage, error) {
	_, data, err := lc.conn.Read(ctx)
	if err != nil {
		if lc.closing.Load() && closedCleanly(err) {
			return nil, io.EOF
		}
		return nil, err
	}
	var msg ServerMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, err
	}
	return &msg, nil
}

// closedCleanly reports whether the peer closed the socket without signalling a failure.
// Flux closes after CloseStream without a status code.
func closedCleanly(err error) bool {
	switch websocket.CloseStatus(err) {
	case websocket.StatusNormalClosure, websocket.StatusNoStatusRcvd:
		return true
	}
	return errors.Is(err, io.EOF)
}

func (m *ServerMessage) AsError() error {
	return fmt.Errorf("deepgram error [%s]: %s", m.Code, m.Description)
}

func (lc *ListenConnection) keepAlive(ctx context.Context) {
	ticker := time.NewTicker(pingIntervalDuration)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := lc.conn.Ping(ctx); err != nil {
				return
			}
		}
	}
}

var (
	_ provider.SpeechToTextClient       = (*Client)(nil)
	_ provider.SpeechToTextStreamClient = (*Client)(nil)
)
