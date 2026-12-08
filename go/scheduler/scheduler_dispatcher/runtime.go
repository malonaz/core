package scheduler_dispatcher

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/malonaz/core/gengo/scheduler/store"
	policypb "github.com/malonaz/core/genproto/scheduler/policy/v1"
	"github.com/malonaz/core/go/routine"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/scheduler/endpoints"
)

type Opts struct {
	MaxParallelJobs         int           `long:"max-parallel-jobs" env:"MAX_PARALLEL_JOBS" default:"50" description:"Jobs this instance processes concurrently"`
	PollInterval            time.Duration `long:"poll-interval" env:"POLL_INTERVAL" default:"1s" description:"Interval between claim scans while idle; a backstop, as job writes wake the claim loop over Postgres LISTEN/NOTIFY"`
	LeaseDuration           time.Duration `long:"lease-duration" env:"LEASE_DURATION" default:"60s" description:"Lease held on a running job, renewed while its handler call is in flight. Must match the scheduler-service's"`
	DrainTimeout            time.Duration `long:"drain-timeout" env:"DRAIN_TIMEOUT" default:"20s" description:"How long a stopping instance lets in-flight jobs finish before releasing them; keep it under the orchestrator's stop timeout"`
	Retention               time.Duration `long:"retention" env:"RETENTION" default:"720h" description:"How long terminal jobs of queues declaring no retention are kept; 0 keeps them forever. Must match the scheduler-service's"`
	WorkerID                string        `long:"worker-id" env:"WORKER_ID" description:"Identifies this instance on the jobs it runs; defaults to hostname:pid"`
	Endpoints               []string      `long:"endpoint" env:"ENDPOINT" env-delim:"," description:"A gRPC endpoint to deliver to (unix: path, http(s):// or host:port); its scheduler-run methods are discovered over reflection at startup and every rediscover-interval, and only its queues' jobs are claimed. Repeatable"`
	Namespace               string        `long:"namespace" env:"NAMESPACE" description:"The scheduler namespace (not the Kubernetes one) whose queues this instance converges and claims, letting dispatchers of the same methods share a database; empty is the default namespace. Must match the scheduler-service's of its producers"`
	StartupDiscoveryTimeout time.Duration `long:"startup-discovery-timeout" env:"STARTUP_DISCOVERY_TIMEOUT" default:"2m" description:"How long startup retries an endpoint that is unavailable, as one deployed alongside the dispatcher may not serve yet; 0 fails on the first attempt"`
	RediscoverInterval      time.Duration `long:"rediscover-interval" env:"REDISCOVER_INTERVAL" default:"10s" description:"Interval between rediscoveries of the endpoints' methods while running, so a method an endpoint starts serving gets its queue without a restart; 0 disables"`
	// What a declared queue whose policy has no backoff gets. Must match the scheduler-service's.
	DefaultRetryBackoff *scheduler.RetryBackoffOpts `group:"Default retry backoff" namespace:"default-retry-backoff" env-namespace:"DEFAULT_RETRY_BACKOFF"`
}

type runtime struct {
	endpoints           *endpoints.Pool
	defaultRetryBackoff *policypb.RetryBackoff

	// Bounds concurrency; the claim loop only asks for as many jobs as there are free slots.
	slots chan struct{}
	// Woken by the claim loop after a full batch, so work starts without waiting for the ticker.
	claimSignal chan struct{}
	workers     sync.WaitGroup
}

func newRuntime(opts *Opts) (*runtime, error) {
	if opts.MaxParallelJobs < 1 {
		return nil, fmt.Errorf("max-parallel-jobs must be at least 1")
	}
	if opts.LeaseDuration <= 0 || opts.PollInterval <= 0 || opts.DrainTimeout < 0 || opts.RediscoverInterval < 0 {
		return nil, fmt.Errorf("lease-duration and poll-interval must be positive, drain-timeout and rediscover-interval non-negative")
	}
	if opts.WorkerID == "" {
		hostname, err := os.Hostname()
		if err != nil {
			return nil, fmt.Errorf("resolving hostname: %w", err)
		}
		opts.WorkerID = fmt.Sprintf("%s:%d", hostname, os.Getpid())
	}
	defaultRetryBackoff, err := opts.DefaultRetryBackoff.Proto()
	if err != nil {
		return nil, err
	}
	return &runtime{
		defaultRetryBackoff: defaultRetryBackoff,
		slots:               make(chan struct{}, opts.MaxParallelJobs),
		claimSignal:         make(chan struct{}, 1),
	}, nil
}

// start discovers the endpoints' methods and converges their queues, then
// claims and runs jobs until stopped. An unavailable endpoint is retried for
// StartupDiscoveryTimeout, as it may be rolling out alongside. It then
// rediscovers every RediscoverInterval, as an endpoint redeployed without the
// dispatcher may serve new methods.
//
// Stopping is a drain: no job is claimed once it begins, in-flight jobs get
// DrainTimeout to finish, and those still running are then released untouched
// for another instance to claim.
func (s *Service) start(ctx context.Context) (func(), error) {
	s.endpoints = endpoints.NewPool(s.certsOpts)
	if err := s.discover(ctx); err != nil {
		return nil, err
	}
	rediscover := func() {}
	if s.opts.RediscoverInterval > 0 {
		// The jitter delays the first pass, which startup just did, and spreads replicas' passes.
		rediscoverRoutine := routine.New("scheduler-rediscover", s.rediscover).
			WithTicker(s.opts.RediscoverInterval).WithStartupJitter(s.opts.RediscoverInterval).WithConstantBackOff(10).WithMetrics().WithLogger(s.log).Start(ctx)
		rediscover = rediscoverRoutine.Close
	}
	// Workers outlive the claim routine: they are cancelled and drained last.
	workerCtx, cancelWorkers := context.WithCancel(ctx)
	claim := routine.New("scheduler-claim", func(ctx context.Context) error { return s.claim(ctx, workerCtx) }).
		WithTicker(s.opts.PollInterval).WithSignal(s.claimSignal).WithConstantBackOff(1).WithMetrics().WithLogger(s.log).Start(ctx)
	listen := routine.New("scheduler-claim-listen", s.listen).WithConstantBackOff(1).WithMetrics().WithLogger(s.log).Start(ctx)
	return func() {
		rediscover()
		listen.Close()
		claim.Close()
		s.log.InfoContext(ctx, "draining in-flight jobs", "timeout", s.opts.DrainTimeout, "in_flight", len(s.slots))
		if !s.drain(s.opts.DrainTimeout) {
			s.log.WarnContext(ctx, "drain timeout exhausted, releasing in-flight jobs", "in_flight", len(s.slots))
		}
		cancelWorkers()
		s.workers.Wait()
		s.endpoints.Close()
	}, nil
}

// listen wakes the claim loop on every claimable notification until ctx ends.
// A burst folds into one scan: wakes queue at most one pass. Notifications
// missed while not listening are caught up by a scan on every (re)connect.
func (s *Service) listen(ctx context.Context) error {
	return s.schedulerPostgresStore.Listen(ctx, []string{store.JobClaimableChannel}, s.wakeClaim, func(*pgconn.Notification) { s.wakeClaim() })
}

// drain waits for every in-flight job to complete, giving up after timeout.
func (s *Service) drain(timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		s.workers.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

// HealthCheck reports the claim loop's health.
func (s *Service) HealthCheck(ctx context.Context) error {
	return nil
}
