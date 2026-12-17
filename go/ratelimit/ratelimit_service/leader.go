package ratelimit_service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

const serviceAccountNamespacePath = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// ReadinessCheck reports ready only when this instance is actively serving (always true when leader
// election is disabled; true only while holding the Kubernetes Lease when enabled).
func (s *Service) ReadinessCheck(_ context.Context) error {
	if !s.ready.Load() {
		return errors.New("standby: waiting for leader lease")
	}
	return nil
}

func (s *Service) startLeaderElection(ctx context.Context) (func(), error) {
	if !s.opts.LeaderElection {
		if err := s.preloadPermanentBuckets(ctx); err != nil {
			s.log.WarnContext(ctx, "preloading permanent buckets on startup failed; falling back to lazy cache", "error", err)
		}
		s.ready.Store(true)
		return func() {}, nil
	}

	restConfig, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("loading in-cluster kubernetes config: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("creating kubernetes client: %w", err)
	}

	namespace := s.opts.LeaderElectionNamespace
	if namespace == "" {
		rawNamespace, err := os.ReadFile(serviceAccountNamespacePath)
		if err != nil {
			return nil, fmt.Errorf("reading pod namespace from %s: %w", serviceAccountNamespacePath, err)
		}
		namespace = strings.TrimSpace(string(rawNamespace))
	}
	identity := s.opts.LeaderElectionIdentity
	if identity == "" {
		hostname, err := os.Hostname()
		if err != nil {
			return nil, fmt.Errorf("determining leader identity from hostname: %w", err)
		}
		identity = hostname
	}

	leaseDuration := s.opts.LeaderElectionDuration
	renewDeadline := max(leaseDuration*3/5, time.Second)
	retryPeriod := max(leaseDuration/5, 200*time.Millisecond)

	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      s.opts.LeaderElectionLeaseName,
			Namespace: namespace,
		},
		Client: clientset.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: identity,
		},
	}

	leaderCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for leaderCtx.Err() == nil {
			elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
				Lock:            lock,
				LeaseDuration:   leaseDuration,
				RenewDeadline:   renewDeadline,
				RetryPeriod:     retryPeriod,
				ReleaseOnCancel: true,
				Name:            s.opts.LeaderElectionLeaseName,
				Callbacks: leaderelection.LeaderCallbacks{
					OnStartedLeading: func(electedCtx context.Context) {
						s.memory.clearVolatileState()
						if err := s.preloadPermanentBuckets(electedCtx); err != nil {
							s.log.WarnContext(electedCtx, "preloading permanent buckets on leader election failed; falling back to lazy cache", "error", err)
						}
						s.ready.Store(true)
						s.log.InfoContext(electedCtx, "acquired rate-limit leader lease", "identity", identity, "lease", s.opts.LeaderElectionLeaseName, "namespace", namespace)
					},
					OnStoppedLeading: func() {
						s.ready.Store(false)
						s.memory.clearVolatileState()
						s.log.Info("released rate-limit leader lease", "identity", identity, "lease", s.opts.LeaderElectionLeaseName)
					},
				},
			})
			if err != nil {
				s.log.ErrorContext(leaderCtx, "creating leader elector", "error", err)
				return
			}
			elector.Run(leaderCtx)
			if leaderCtx.Err() != nil {
				return
			}
			select {
			case <-leaderCtx.Done():
				return
			case <-time.After(retryPeriod):
			}
		}
	}()

	return func() {
		s.ready.Store(false)
		cancel()
		<-done
	}, nil
}
