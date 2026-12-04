package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gen2brain/malgo"
	"google.golang.org/protobuf/types/known/durationpb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	audiopb "github.com/malonaz/core/genproto/audio/v1"
	"github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/pbutil"
)

var (
	socket     = flag.String("socket", "/tmp/tsunade.socket", "Unix socket path")
	provider   = flag.String("provider", "xai", "Provider name")
	model      = flag.String("model", "stt-streaming", "Model ID")
	sampleRate = flag.Int("sample-rate", 16000, "Audio sample rate in Hz")
	channels   = flag.Int("channels", 1, "Number of audio channels")
	chunkSize  = flag.Int("chunk-size", 1024, "Audio chunk size in frames")

	endOfTurnThreshold      = flag.Float64("eot-threshold", 0.8, "End-of-turn confidence threshold")
	endOfTurnEagerThreshold = flag.Float64("eot-eager-threshold", 0.5, "Eager end-of-turn confidence threshold")
	endOfTurnTimeout        = flag.Duration("eot-timeout", 3*time.Second, "End-of-turn silence timeout")
)

func main() {
	flag.Parse()
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\nInterrupted")
		cancel()
	}()

	conn, err := grpc.NewConnection(&grpc.ClientOpts{Host: "localhost", SocketPath: *socket, DisableTLS: true}, nil, nil)
	if err != nil {
		return fmt.Errorf("creating connection: %w", err)
	}
	conn.WithMetadata("tsunade-api-key", "dummy")
	if err := conn.Connect(ctx); err != nil {
		return fmt.Errorf("connecting: %w", err)
	}
	defer conn.Close()

	client := aiservicepb.NewAiServiceClient(conn.Get())

	audioContext, err := malgo.InitContext(nil, malgo.ContextConfig{}, nil)
	if err != nil {
		return fmt.Errorf("initializing audio context: %w", err)
	}
	defer func() {
		_ = audioContext.Uninit()
		audioContext.Free()
	}()

	modelName := fmt.Sprintf("providers/%s/models/%s", *provider, *model)
	stream, err := client.SpeechToTextStream(ctx)
	if err != nil {
		return fmt.Errorf("creating stream: %w", err)
	}

	configurationRequest := &aiservicepb.SpeechToTextStreamRequest{
		Content: &aiservicepb.SpeechToTextStreamRequest_Configuration{
			Configuration: &aiservicepb.SpeechToTextStreamConfiguration{
				Model: modelName,
				AudioFormat: &audiopb.Format{
					SampleRate:    int32(*sampleRate),
					Channels:      int32(*channels),
					BitsPerSample: 16,
				},
				EndOfTurn: &aiservicepb.SpeechToTextStreamEndOfTurnConfiguration{
					ConfidenceThreshold:      *endOfTurnThreshold,
					EagerConfidenceThreshold: *endOfTurnEagerThreshold,
					Timeout:                  durationpb.New(*endOfTurnTimeout),
				},
			},
		},
	}

	if err := stream.Send(configurationRequest); err != nil {
		return fmt.Errorf("sending config: %w", err)
	}

	fmt.Printf("Model: %s | Sample rate: %d Hz | Chunk size: %d\n", modelName, *sampleRate, *chunkSize)
	fmt.Println("Speak now... (Ctrl+C to stop)")

	errCh := make(chan error, 2)

	go func() {
		for {
			speechToTextStreamResponse, err := stream.Recv()
			if err == io.EOF {
				errCh <- nil
				return
			}
			if err != nil {
				errCh <- fmt.Errorf("receiving: %w", err)
				return
			}
			pbutil.MustPrintPretty(speechToTextStreamResponse)
		}
	}()

	audioChunkCh := make(chan []byte, 16)
	deviceConfiguration := malgo.DefaultDeviceConfig(malgo.Capture)
	deviceConfiguration.Capture.Format = malgo.FormatS16
	deviceConfiguration.Capture.Channels = uint32(*channels)
	deviceConfiguration.SampleRate = uint32(*sampleRate)
	deviceConfiguration.PeriodSizeInFrames = uint32(*chunkSize)
	deviceConfiguration.Alsa.NoMMap = 1

	captureCallbacks := malgo.DeviceCallbacks{
		Data: func(_, input []byte, _ uint32) {
			chunk := make([]byte, len(input))
			copy(chunk, input)
			select {
			case audioChunkCh <- chunk:
			default:
			}
		},
	}
	device, err := malgo.InitDevice(audioContext.Context, deviceConfiguration, captureCallbacks)
	if err != nil {
		return fmt.Errorf("initializing audio device: %w", err)
	}
	defer device.Uninit()

	if err := device.Start(); err != nil {
		return fmt.Errorf("starting audio device: %w", err)
	}
	defer func() {
		_ = device.Stop()
	}()

	go func() {
		for {
			select {
			case <-ctx.Done():
				_ = stream.CloseSend()
				errCh <- nil
				return
			case data := <-audioChunkCh:
				speechToTextStreamRequest := &aiservicepb.SpeechToTextStreamRequest{
					Content: &aiservicepb.SpeechToTextStreamRequest_AudioChunk{
						AudioChunk: &audiopb.Chunk{
							Index:    2,
							Duration: durationpb.New(time.Second),
							Data:     data,
						},
					},
				}
				if err := stream.Send(speechToTextStreamRequest); err != nil {
					errCh <- fmt.Errorf("sending audio: %w", err)
					return
				}
			}
		}
	}()

	return <-errCh
}
