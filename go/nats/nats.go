package nats

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"os"
	"time"

	"buf.build/go/protovalidate"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/malonaz/core/go/pbutil"
)

type Opts struct {
	Host     string `long:"host" env:"HOST" required:"true"`
	Port     int    `long:"port" env:"PORT" default:"4222"`
	User     string `long:"user" env:"USER" description:"NATS username"`
	Password string `long:"password" env:"PASSWORD" description:"NATS password"`
	Token    string `long:"token" env:"TOKEN" description:"NATS auth token"`
	// TLS enables TLS for the NATS connection using system roots (plus CAFile if set).
	TLS bool `long:"tls" env:"TLS" description:"Enable TLS for the NATS connection"`
	// TLSHandshakeFirst performs the TLS handshake before waiting for the server's INFO line,
	// required when connecting through a TLS-terminating load balancer such as an ACM NLB.
	// Implies TLS.
	TLSHandshakeFirst bool `long:"tls-handshake-first" env:"TLS_HANDSHAKE_FIRST" description:"Perform TLS handshake before server INFO"`
	// CAFile is an optional path to a PEM-encoded CA certificate file appended to the system root
	// pool when TLS is enabled.
	CAFile         string        `long:"ca-file" env:"CA_FILE" description:"Path to a PEM-encoded CA certificate file for TLS"`
	TotalWait      time.Duration `long:"total-wait" env:"TOTAL_WAIT" default:"10m"`
	ReconnectDelay time.Duration `long:"reconnect-delay" env:"RECONNECT_DELAY" default:"1s"`
	// OutboxPaused stops outbox pollers publishing, so journals buffer events while a cluster is drained.
	OutboxPaused bool `long:"outbox-paused" env:"OUTBOX_PAUSED"`
	// StreamReplicas is the replica count of a stream whose options set none. 0 leaves the server's
	// default of 1, as a single server can hold no more.
	StreamReplicas int `long:"stream-replicas" env:"STREAM_REPLICAS"`
}

func (o *Opts) useTLS() bool {
	return o.TLS || o.TLSHandshakeFirst
}

func (o *Opts) url() string {
	scheme := "nats"
	if o.useTLS() {
		scheme = "tls"
	}
	return fmt.Sprintf("%s://%s:%d", scheme, o.Host, o.Port)
}

func (o *Opts) tlsConfig() (*tls.Config, error) {
	config := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}
	if o.CAFile == "" {
		return config, nil
	}
	caBytes, err := os.ReadFile(o.CAFile)
	if err != nil {
		return nil, fmt.Errorf("reading CA file %q: %w", o.CAFile, err)
	}
	certificatePool, err := x509.SystemCertPool()
	if err != nil || certificatePool == nil {
		certificatePool = x509.NewCertPool()
	}
	if !certificatePool.AppendCertsFromPEM(caBytes) {
		return nil, fmt.Errorf("parsing CA file %q: no valid PEM certificates found", o.CAFile)
	}
	config.RootCAs = certificatePool
	return config, nil
}

// Publisher publishes a message on a subject: a [Client] publishes it now, an outbox journal
// once the transaction writing it commits.
type Publisher interface {
	Publish(ctx context.Context, subject *Subject, message proto.Message) error
}

type Client struct {
	*nats.Conn
	log       *slog.Logger
	opts      *Opts
	JetStream jetstream.JetStream
}

func NewClient(opts *Opts) (*Client, error) {
	return &Client{
		log:  slog.Default(),
		opts: opts,
	}, nil
}

func (c *Client) WithLogger(logger *slog.Logger) *Client {
	c.log = logger
	return c
}

func (c *Client) Start(ctx context.Context) error {
	url := c.opts.url()
	options := []nats.Option{
		nats.RetryOnFailedConnect(true),
		nats.ReconnectWait(c.opts.ReconnectDelay),
		nats.MaxReconnects(int(c.opts.TotalWait / c.opts.ReconnectDelay)),
		nats.DisconnectHandler(func(nc *nats.Conn) {
			c.log.Warn(fmt.Sprintf("disconnected: will attempt reconnects for %.0fm", c.opts.TotalWait.Minutes()))
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			c.log.Info(fmt.Sprintf("reconnected [%s]", nc.ConnectedUrl()))
		}),
		nats.ClosedHandler(func(nc *nats.Conn) {
			if nc.IsClosed() {
				if err := nc.LastError(); err != nil {
					c.log.Warn(fmt.Sprintf("closed handler reason: %v", err))
				}
			} else {
				c.log.Warn(fmt.Sprintf("connection closed reason: %v", nc.LastError()))
			}
		}),
	}

	if c.opts.Token != "" && (c.opts.User != "" || c.opts.Password != "") {
		return fmt.Errorf("configuring nats auth: token and user/password cannot both be set")
	}
	if c.opts.User != "" || c.opts.Password != "" {
		options = append(options, nats.UserInfo(c.opts.User, c.opts.Password))
	}
	if c.opts.Token != "" {
		options = append(options, nats.Token(c.opts.Token))
	}
	if c.opts.useTLS() {
		tlsConfig, err := c.opts.tlsConfig()
		if err != nil {
			return fmt.Errorf("configuring nats tls: %w", err)
		}
		options = append(options, nats.Secure(tlsConfig))
		if c.opts.TLSHandshakeFirst {
			options = append(options, nats.TLSHandshakeFirst())
		}
	}

	conn, err := nats.Connect(url, options...)
	if err != nil {
		return fmt.Errorf("connecting to nats: %w", err)
	}
	c.Conn = conn

	js, err := jetstream.New(conn)
	if err != nil {
		return fmt.Errorf("connecting to jetstream: %w", err)
	}
	c.JetStream = js

	c.log.Info(fmt.Sprintf("connected to nats server on [%s]", url))
	return nil
}

// OutboxPaused reports whether outbox pollers must hold their journals rather than publish.
func (c *Client) OutboxPaused() bool {
	return c.opts.OutboxPaused
}

// Encode validates and marshals a message the way it is published.
func Encode(message proto.Message) ([]byte, error) {
	if err := protovalidate.Validate(message); err != nil {
		return nil, fmt.Errorf("validating message: %w", err)
	}
	bytes, err := pbutil.Marshal(message)
	if err != nil {
		return nil, fmt.Errorf("marshaling message: %w", err)
	}
	return bytes, nil
}

// PublishEncoded publishes an encoded message with its headers on the wire names of a subject
// and its stream, under an id JetStream drops the duplicates of.
func (c *Client) PublishEncoded(ctx context.Context, stream, subject string, payload []byte, headers map[string][]string, messageID string) error {
	message := &nats.Msg{Subject: subject, Data: payload, Header: headers}
	if _, err := c.JetStream.PublishMsg(ctx, message, jetstream.WithExpectStream(stream), jetstream.WithMsgID(messageID)); err != nil {
		return fmt.Errorf("publishing message: %w", err)
	}
	return nil
}

func (c *Client) Publish(ctx context.Context, subject *Subject, message proto.Message) error {
	bytes, err := Encode(message)
	if err != nil {
		return err
	}
	if _, err := c.JetStream.Publish(ctx, subject.name, bytes, jetstream.WithExpectStream(subject.stream.name)); err != nil {
		return fmt.Errorf("publishing message: %w", err)
	}
	return nil
}
