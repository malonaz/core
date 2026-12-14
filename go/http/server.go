package http

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/malonaz/core/go/certs"
	"github.com/malonaz/core/go/health"
	"github.com/malonaz/core/go/lifecycle"
)

// Opts holds HTTP server options.
type Opts struct {
	Health              *health.GRPCOpts `group:"Health" namespace:"health" env-namespace:"HEALTH"`
	Port                int              `long:"port" env:"PORT" description:"Port to serve HTTP on" default:"8080"`
	ReadTimeout         time.Duration    `long:"read-timeout" env:"READ_TIMEOUT" description:"HTTP read timeout" default:"30s"`
	WriteTimeout        time.Duration    `long:"write-timeout" env:"WRITE_TIMEOUT" description:"HTTP write timeout" default:"30s"`
	IdleTimeout         time.Duration    `long:"idle-timeout" env:"IDLE_TIMEOUT"  description:"HTTP idle timeout" default:"120s"`
	GracefulStopTimeout int              `long:"graceful-stop-timeout" env:"GRACEFUL_STOP_TIMEOUT" description:"How many seconds to wait for graceful stop, handlers on hijacked connections (websockets) included." default:"30"`
	TLS                 bool             `long:"tls" env:"TLS" description:"Serve HTTPS with the certs' server key pair, reloaded when it changes."`
}

// Server holds the HTTP server state.
type Server struct {
	opts         *Opts
	certsOpts    *certs.Opts
	log          *slog.Logger
	httpServer   *http.Server
	mux          *http.ServeMux
	healthServer *health.GRPCServer
	patternSet   map[string]struct{}
	lifecycle    lifecycle.State
	// Running handlers, hijacked ones included.
	handlers sync.WaitGroup
}

// NewServer creates a new HTTP server and lets register add its routes. certsOpts is read only
// with opts.TLS.
func NewServer(opts *Opts, certsOpts *certs.Opts, name string, register func(*Server)) *Server {
	mux := http.NewServeMux()
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetHTTP2(true)
	if !opts.TLS {
		// Support prior-knowledge HTTP/2 (h2c) behind TLS-terminating L4 load balancers (e.g. NLB HTTP2Preferred).
		protocols.SetUnencryptedHTTP2(true)
	}
	s := &Server{
		opts:         opts,
		certsOpts:    certsOpts,
		log:          slog.Default(),
		mux:          mux,
		healthServer: health.NewGRPCServer(opts.Health, name),
		patternSet:   map[string]struct{}{},
		httpServer: &http.Server{
			Addr:         fmt.Sprintf(":%d", opts.Port),
			ReadTimeout:  opts.ReadTimeout,
			WriteTimeout: opts.WriteTimeout,
			IdleTimeout:  opts.IdleTimeout,
			Protocols:    protocols,
		},
	}
	s.httpServer.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.handlers.Add(1)
		defer s.handlers.Done()
		mux.ServeHTTP(w, r)
	})
	register(s)
	return s
}

func (s *Server) WithLogger(logger *slog.Logger) *Server {
	s.log = logger
	return s
}

func (s *Server) RegisterRoute(pattern string, handler func(http.ResponseWriter, *http.Request)) error {
	if _, ok := s.patternSet[pattern]; ok {
		return fmt.Errorf("duplicate pattern registered [%s]", pattern)
	}
	s.patternSet[pattern] = struct{}{}
	s.mux.HandleFunc(pattern, handler)
	return nil
}

func (s *Server) GetHealthServer() *health.GRPCServer {
	return s.healthServer
}

// Listen binds the server's address; Serve does so itself when not already bound.
func (s *Server) Listen(ctx context.Context) error {
	_, err := s.listen()
	return err
}

func (s *Server) listen() (net.Listener, error) {
	return s.lifecycle.Listen(func() (net.Listener, error) {
		var tlsConfig *tls.Config
		if s.opts.TLS {
			var err error
			if tlsConfig, err = s.certsOpts.ServerTLSConfig(); err != nil {
				return nil, fmt.Errorf("loading server TLS config: %w", err)
			}
			tlsConfig.MinVersion = tls.VersionTLS12
			tlsConfig.NextProtos = []string{"h2", "http/1.1"}
		}
		listener, err := net.Listen("tcp", s.httpServer.Addr)
		if err != nil {
			return nil, fmt.Errorf("listening on port [%d]: %w", s.opts.Port, err)
		}
		if tlsConfig != nil {
			listener = tls.NewListener(listener, tlsConfig)
		}
		return listener, nil
	})
}

// Serve the HTTP server.
func (s *Server) Serve(ctx context.Context) error {
	// Start health server in background
	go s.healthServer.Start(ctx)

	listener, err := s.listen()
	if err != nil {
		return err
	}

	s.log.InfoContext(ctx, "starting HTTP server",
		"port", s.opts.Port,
		"tls", s.opts.TLS,
		"read_timeout", s.opts.ReadTimeout,
		"write_timeout", s.opts.WriteTimeout,
		"idle_timeout", s.opts.IdleTimeout,
		"graceful_stop_timeout", s.opts.GracefulStopTimeout,
	)
	// Stopped before serving: a clean exit, like a stop during Serve.
	if err := s.httpServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("HTTP server exited unexpectedly: %w", err)
	}
	return nil
}

// Stop closes the HTTP server immediately. A no-op once stopped.
func (s *Server) Stop() error {
	if !s.lifecycle.Stop() {
		return nil
	}
	defer s.lifecycle.Done()
	s.log.Info("stopping HTTP server")
	s.healthServer.Shutdown()
	return s.httpServer.Close()
}

// GracefulStop stops the HTTP server, waiting for in-flight requests up to the graceful stop timeout,
// handlers on hijacked connections (websockets) included, which http.Server.Shutdown ignores. A
// no-op once a stop has been requested.
func (s *Server) GracefulStop() error {
	if !s.lifecycle.GracefulStop() {
		return nil
	}
	defer s.lifecycle.Done()
	s.log.Info("gracefully stopping HTTP Server")
	s.healthServer.Shutdown()
	duration := time.Duration(s.opts.GracefulStopTimeout) * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()
	if err := s.httpServer.Shutdown(ctx); err != nil {
		s.log.Warn("graceful shutdown failed, forcing", "error", err)
		return s.httpServer.Close()
	}
	// Shutdown closed the listeners, so no handler starts while this waits.
	if err := s.waitForHandlers(ctx); err != nil {
		s.log.Warn("handlers on hijacked connections outlived the graceful stop", "error", err)
	}
	return nil
}

func (s *Server) waitForHandlers(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.handlers.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
