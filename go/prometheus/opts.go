package prometheus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/malonaz/core/go/certs"
)

// Opts holds prometheus opts.
type Opts struct {
	Disable bool `long:"disable" env:"DISABLE" description:"Set to true to disable prometheus metrics"`
	Port    int  `long:"port" env:"PORT" description:"Port to serve Prometheus metrics on" default:"13434"`
	TLS     bool `long:"tls" env:"TLS" description:"Set to true to serve metrics over TLS with the certs server key pair"`
}

func (o *Opts) Enabled() bool {
	return o != nil && !o.Disable
}

type Server struct {
	opts   *Opts
	log    *slog.Logger
	server *http.Server
}

func NewServer(opts *Opts, certsOpts *certs.Opts) (*Server, error) {
	s := &Server{opts: opts, log: slog.Default()}
	if !opts.Enabled() {
		return s, nil
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	// Built up front so a Stop that lands before Start is honored: net/http refuses to serve once closed.
	s.server = &http.Server{Addr: fmt.Sprintf(":%d", opts.Port), Handler: mux}
	if opts.TLS {
		if certsOpts == nil {
			return nil, errors.New("TLS enabled without certs options")
		}
		tlsConfig, err := certsOpts.ServerTLSConfig()
		if err != nil {
			return nil, fmt.Errorf("loading TLS config: %w", err)
		}
		s.server.TLSConfig = tlsConfig
	}
	return s, nil
}

func (s *Server) WithLogger(logger *slog.Logger) *Server {
	s.log = logger
	return s
}

func (s *Server) Start(ctx context.Context) {
	if !s.opts.Enabled() {
		return
	}
	s.log.Info("serving Prometheus metrics", "port", s.opts.Port, "endpoint", "/metrics", "tls", s.opts.TLS)
	serve := s.server.ListenAndServe
	if s.opts.TLS {
		// The key pair comes from TLSConfig, reloaded on rotation.
		serve = func() error { return s.server.ListenAndServeTLS("", "") }
	}
	if err := serve(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		s.log.Warn("prometheus server shutdown unexpectedly", "error", err)
	}
}

func (s *Server) Stop(ctx context.Context) error {
	if !s.opts.Enabled() {
		return nil
	}
	s.log.Info("stopping Prometheus server")
	if err := s.server.Shutdown(ctx); err != nil {
		s.log.Error("Prometheus server forced to shutdown", "error", err)
		return err
	}
	s.log.Info("Prometheus server stopped gracefully")
	return nil
}
