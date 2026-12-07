package scheduler_service

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/malonaz/core/gengo/scheduler/store"
	policypb "github.com/malonaz/core/genproto/scheduler/policy/v1"
	"github.com/malonaz/core/go/routine"
	"github.com/malonaz/core/go/scheduler"
)

type Opts struct {
	Namespace     string        `long:"namespace" env:"NAMESPACE" description:"The scheduler namespace (not the Kubernetes one) whose queues the jobs and schedules this instance creates are routed to; empty is the default namespace. Must match the scheduler-dispatcher's serving them"`
	LeaseDuration time.Duration `long:"lease-duration" env:"LEASE_DURATION" default:"60s" description:"Lease a dispatcher holds on a running job; a lapsed lease returns the job to PENDING. Must match the dispatchers'"`
	Retention     time.Duration `long:"retention" env:"RETENTION" default:"720h" description:"How long terminal jobs of queues declaring no retention are kept; 0 keeps them forever"`
	SweepInterval time.Duration `long:"sweep-interval" env:"SWEEP_INTERVAL" default:"1h" description:"Interval between retention sweeps"`
	TickInterval  time.Duration `long:"tick-interval" env:"TICK_INTERVAL" default:"1s" description:"Interval between passes materializing due schedules' jobs"`
	// Roll-ups outlive the jobs: they are what queue stats past a day read.
	RollUpInterval      time.Duration `long:"roll-up-interval" env:"ROLL_UP_INTERVAL" default:"1m" description:"Interval between passes rolling completed jobs up into hourly queue stats"`
	QueueStatsRetention time.Duration `long:"queue-stats-retention" env:"QUEUE_STATS_RETENTION" default:"8760h" description:"How long hourly queue stats are kept; 0 keeps them forever"`
	// WaitJob's timeout is client-supplied, so it is capped here rather than trusted.
	WaitJobMaxTimeout time.Duration `long:"wait-job-max-timeout" env:"WAIT_JOB_MAX_TIMEOUT" default:"5m" description:"Longest a WaitJob call blocks, whatever timeout the request asks for"`
	// Terminal transitions wake WaitJob over LISTEN/NOTIFY; the re-read covers a lost connection.
	WaitJobPollInterval time.Duration `long:"wait-job-poll-interval" env:"WAIT_JOB_POLL_INTERVAL" default:"250ms" description:"How often a WaitJob call re-reads the job; a backstop, as terminal transitions wake it over Postgres LISTEN/NOTIFY"`
	// What a policy created or patched without a backoff gets. Must match the dispatchers'.
	DefaultRetryBackoff *scheduler.RetryBackoffOpts `group:"Default retry backoff" namespace:"default-retry-backoff" env-namespace:"DEFAULT_RETRY_BACKOFF"`
}

type runtime struct {
	defaultRetryBackoff *policypb.RetryBackoff

	// WaitJob calls' wake-up channels, by the job they wait on.
	waitersMutex     sync.Mutex
	jobIDToWaiterSet map[string]map[chan struct{}]struct{}
}

func newRuntime(opts *Opts) (*runtime, error) {
	if opts.LeaseDuration <= 0 || opts.SweepInterval <= 0 || opts.TickInterval <= 0 || opts.RollUpInterval <= 0 || opts.WaitJobMaxTimeout <= 0 || opts.WaitJobPollInterval <= 0 {
		return nil, fmt.Errorf("lease-duration, sweep-interval, tick-interval, roll-up-interval, wait-job-max-timeout and wait-job-poll-interval must be positive")
	}
	defaultRetryBackoff, err := opts.DefaultRetryBackoff.Proto()
	if err != nil {
		return nil, err
	}
	return &runtime{
		defaultRetryBackoff: defaultRetryBackoff,
		jobIDToWaiterSet:    map[string]map[chan struct{}]struct{}{},
	}, nil
}

// start runs the store's upkeep: materializing due schedules' jobs, reaping
// jobs no dispatcher will complete, rolling completed ones up into hourly
// queue stats and sweeping those past retention. Delivery is the dispatcher's.
func (s *Service) start(ctx context.Context) (func(), error) {
	routines := []*routine.Routine{
		routine.New("scheduler-tick", s.tick).
			WithTicker(s.opts.TickInterval).WithConstantBackOff(1).WithMetrics().WithLogger(s.log).Start(ctx),
		routine.New("scheduler-reap", s.reap).
			WithTicker(s.opts.LeaseDuration / 2).WithConstantBackOff(1).WithMetrics().WithLogger(s.log).Start(ctx),
		routine.New("scheduler-roll-up", s.rollUp).
			WithTicker(s.opts.RollUpInterval).WithConstantBackOff(1).WithMetrics().WithLogger(s.log).Start(ctx),
		// Always on: a queue's own retention purges its jobs even when the default keeps them.
		routine.New("scheduler-sweep", s.sweep).
			WithTicker(s.opts.SweepInterval).WithConstantBackOff(1).WithMetrics().WithLogger(s.log).Start(ctx),
		routine.New("scheduler-wait-listen", s.listen).WithConstantBackOff(1).WithMetrics().WithLogger(s.log).Start(ctx),
	}
	return func() {
		for _, backgroundRoutine := range routines {
			backgroundRoutine.Close()
		}
	}, nil
}

// listen wakes the waiters of each job notified done until ctx ends. Every
// waiter is woken on each (re)connect, to catch up on what was missed.
func (s *Service) listen(ctx context.Context) error {
	return s.schedulerPostgresStore.Listen(ctx, []string{store.JobDoneChannel}, func() { s.wakeWaiters("") }, func(notification *pgconn.Notification) {
		s.wakeWaiters(notification.Payload)
	})
}

// addWaiter returns a channel signalled when the job may be done, and the
// func removing it.
func (r *runtime) addWaiter(jobID string) (<-chan struct{}, func()) {
	waiter := make(chan struct{}, 1)
	r.waitersMutex.Lock()
	defer r.waitersMutex.Unlock()
	waiterSet, ok := r.jobIDToWaiterSet[jobID]
	if !ok {
		waiterSet = map[chan struct{}]struct{}{}
		r.jobIDToWaiterSet[jobID] = waiterSet
	}
	waiterSet[waiter] = struct{}{}
	return waiter, func() {
		r.waitersMutex.Lock()
		defer r.waitersMutex.Unlock()
		delete(waiterSet, waiter)
		if len(waiterSet) == 0 {
			delete(r.jobIDToWaiterSet, jobID)
		}
	}
}

// wakeWaiters signals the job's waiters, every job's when jobID is empty.
func (r *runtime) wakeWaiters(jobID string) {
	r.waitersMutex.Lock()
	defer r.waitersMutex.Unlock()
	for waitedJobID, waiterSet := range r.jobIDToWaiterSet {
		if jobID != "" && waitedJobID != jobID {
			continue
		}
		for waiter := range waiterSet {
			select {
			case waiter <- struct{}{}:
			default:
			}
		}
	}
}
