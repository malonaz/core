package ratelimit_service

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

const (
	serviceAccountNamespacePath = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
	leaderPodLabelKey           = "rate-limit-service/role"
	leaderPodLabelValue         = "leader"
)

// ReadinessCheck reports ready once the service has completed startup initialization. When
// Kubernetes leader election is enabled, traffic routing to the active leader uses the
// `rate-limit-service/role=leader` pod label rather than failing readiness on the standby pod, so
// Deployment rolling updates and PodDisruptionBudgets never deadlock waiting for a standby pod.
func (s *Service) ReadinessCheck(_ context.Context) error {
	return nil
}

func (s *Service) startLeaderElection(ctx context.Context) (func(), error) {
	if !s.opts.LeaderElection {
		if err := s.preloadPermanentBuckets(ctx); err != nil {
			s.log.WarnContext(ctx, "preloading permanent buckets on startup failed; falling back to lazy cache", "error", err)
		}
		s.leader.Store(true)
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
						s.leader.Store(true)
						s.claimLeaderPodLabel(electedCtx, clientset, namespace, identity)
						s.log.InfoContext(electedCtx, "acquired rate-limit leader lease", "identity", identity, "lease", s.opts.LeaderElectionLeaseName, "namespace", namespace)
					},
					OnStoppedLeading: func() {
						s.leader.Store(false)
						s.memory.clearVolatileState()
						s.clearLeaderPodLabel(clientset, namespace, identity)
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
		s.leader.Store(false)
		s.clearLeaderPodLabel(clientset, namespace, identity)
		cancel()
		<-done
	}, nil
}

// claimLeaderPodLabel removes stale leader labels from other pods and labels this pod as leader so
// the Kubernetes Service routes traffic exclusively here. Retries while leadership is held.
func (s *Service) claimLeaderPodLabel(ctx context.Context, clientset kubernetes.Interface, namespace, podName string) {
	clearPatch := []byte(fmt.Sprintf(`{"metadata":{"labels":{%q:null}}}`, leaderPodLabelKey))
	setPatch := []byte(fmt.Sprintf(`{"metadata":{"labels":{%q:%q}}}`, leaderPodLabelKey, leaderPodLabelValue))
	selector := fmt.Sprintf("%s=%s", leaderPodLabelKey, leaderPodLabelValue)

	for ctx.Err() == nil {
		pods, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
		if err != nil {
			s.log.WarnContext(ctx, "listing leader-labeled pods", "error", err)
		} else {
			for _, pod := range pods.Items {
				if pod.Name == podName {
					continue
				}
				if _, patchErr := clientset.CoreV1().Pods(namespace).Patch(ctx, pod.Name, types.MergePatchType, clearPatch, metav1.PatchOptions{}); patchErr != nil {
					s.log.WarnContext(ctx, "clearing stale leader label", "pod", pod.Name, "error", patchErr)
				}
			}
		}
		if _, err := clientset.CoreV1().Pods(namespace).Patch(ctx, podName, types.MergePatchType, setPatch, metav1.PatchOptions{}); err == nil {
			return
		} else {
			s.log.WarnContext(ctx, "setting leader pod label", "pod", podName, "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (s *Service) clearLeaderPodLabel(clientset kubernetes.Interface, namespace, podName string) {
	clearCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	clearPatch := []byte(fmt.Sprintf(`{"metadata":{"labels":{%q:null}}}`, leaderPodLabelKey))
	if _, err := clientset.CoreV1().Pods(namespace).Patch(clearCtx, podName, types.MergePatchType, clearPatch, metav1.PatchOptions{}); err != nil {
		s.log.WarnContext(clearCtx, "clearing leader pod label", "pod", podName, "error", err)
	}
}
