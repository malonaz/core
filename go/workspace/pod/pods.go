package pod

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"

	pb "github.com/malonaz/core/genproto/workspace/v1"
)

// ActivityInterval is how often a pod's last-active annotation is stamped at most, and how often
// KeepActive stamps it while a call stays open.
const ActivityInterval = time.Minute

// Pods reads and writes the workspace pods of one namespace, and nothing else.
type Pods struct {
	pods             typedcorev1.PodInterface
	activityInterval time.Duration
}

// NewPods scopes a clientset to the pods of a namespace.
func NewPods(clientset kubernetes.Interface, namespace string) *Pods {
	return &Pods{
		pods:             clientset.CoreV1().Pods(namespace),
		activityInterval: ActivityInterval,
	}
}

// SetActivityInterval overrides how often Touch and KeepActive stamp the last-active annotation.
func (p *Pods) SetActivityInterval(interval time.Duration) {
	p.activityInterval = interval
}

func (p *Pods) effectiveActivityInterval() time.Duration {
	if p.activityInterval > 0 {
		return p.activityInterval
	}
	return ActivityInterval
}

// StatusCode maps a pod operation error to a gRPC status code, preserving context cancellation
// and deadline expiration instead of masking them with fallback.
func StatusCode(ctx context.Context, err error, fallback codes.Code) codes.Code {
	var ctxErr error
	if ctx != nil {
		ctxErr = ctx.Err()
	}
	switch {
	case errors.Is(err, context.Canceled), errors.Is(ctxErr, context.Canceled):
		return codes.Canceled
	case errors.Is(err, context.DeadlineExceeded), errors.Is(ctxErr, context.DeadlineExceeded):
		return codes.DeadlineExceeded
	default:
		return fallback
	}
}

// Get returns a pod: a NotFound error if it does not exist.
func (p *Pods) Get(ctx context.Context, name string) (*corev1.Pod, error) {
	return p.pods.Get(ctx, name, metav1.GetOptions{})
}

// List returns every workspace pod.
func (p *Pods) List(ctx context.Context) ([]corev1.Pod, error) {
	listOptions := metav1.ListOptions{LabelSelector: LabelName + "=" + labelValue}
	podList, err := p.pods.List(ctx, listOptions)
	if err != nil {
		return nil, fmt.Errorf("listing pods: %w", err)
	}
	return podList.Items, nil
}

// GetOrCreate creates a pod, or returns the existing one of that name: any of the services may
// create it first.
func (p *Pods) GetOrCreate(ctx context.Context, pod *corev1.Pod) (*corev1.Pod, error) {
	created, err := p.pods.Create(ctx, pod, metav1.CreateOptions{})
	if err == nil {
		return created, nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return nil, fmt.Errorf("creating pod %s: %w", pod.Name, err)
	}
	existing, err := p.Get(ctx, pod.Name)
	if err != nil {
		return nil, fmt.Errorf("getting pod %s: %w", pod.Name, err)
	}
	return existing, nil
}

// Delete deletes a pod, released first: its deleter snapshots it as it sees fit. One already gone
// is not an error.
func (p *Pods) Delete(ctx context.Context, name string) error {
	if err := p.Release(ctx, name); err != nil {
		return err
	}
	if err := p.pods.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting pod %s: %w", name, err)
	}
	return nil
}

// Release removes a pod's snapshot finalizer, letting it go once deleted. One already gone is not
// an error.
func (p *Pods) Release(ctx context.Context, name string) error {
	patch := map[string]any{
		"metadata": map[string]any{
			"$deleteFromPrimitiveList/finalizers": []string{FinalizerSnapshot},
		},
	}
	patchBytes, err := json.Marshal(patch)
	if err != nil {
		return fmt.Errorf("marshaling patch: %w", err)
	}
	if _, err := p.pods.Patch(ctx, name, types.StrategicMergePatchType, patchBytes, metav1.PatchOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("releasing pod %s: %w", name, err)
	}
	return nil
}

// IsHeld reports whether a pod still holds the snapshot finalizer.
func IsHeld(pod *corev1.Pod) bool {
	return slices.Contains(pod.Finalizers, FinalizerSnapshot)
}

// WaitRunning waits until a pod is ready to serve, within ctx's deadline.
func (p *Pods) WaitRunning(ctx context.Context, name string) (*corev1.Pod, error) {
	// Watch before getting, so no change falls between the two.
	listOptions := metav1.ListOptions{FieldSelector: fields.OneTermEqualSelector("metadata.name", name).String()}
	watcher, err := p.pods.Watch(ctx, listOptions)
	if err != nil {
		return nil, fmt.Errorf("watching pod %s: %w", name, err)
	}
	defer watcher.Stop()

	pod, err := p.Get(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("getting pod %s: %w", name, err)
	}
	for {
		if ready, err := isReady(pod); err != nil || ready {
			return pod, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("waiting for pod %s: %w", name, ctx.Err())
		case event, ok := <-watcher.ResultChan():
			if !ok {
				return nil, fmt.Errorf("waiting for pod %s: watch closed", name)
			}
			switch event.Type {
			case watch.Deleted:
				return nil, fmt.Errorf("pod %s deleted while starting", name)
			case watch.Error:
				return nil, fmt.Errorf("watching pod %s: %w", name, apierrors.FromObject(event.Object))
			}
			if eventPod, ok := event.Object.(*corev1.Pod); ok && eventPod.Name == name {
				pod = eventPod
			}
		}
	}
}

// WaitDeleted waits until a pod is gone, within ctx's deadline: a pod's name is its workspace's,
// so a new one waits for the old to finish terminating.
func (p *Pods) WaitDeleted(ctx context.Context, name string) error {
	listOptions := metav1.ListOptions{FieldSelector: fields.OneTermEqualSelector("metadata.name", name).String()}
	watcher, err := p.pods.Watch(ctx, listOptions)
	if err != nil {
		return fmt.Errorf("watching pod %s: %w", name, err)
	}
	defer watcher.Stop()

	if _, err := p.Get(ctx, name); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("getting pod %s: %w", name, err)
	}
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for pod %s to go: %w", name, ctx.Err())
		case event, ok := <-watcher.ResultChan():
			if !ok {
				return fmt.Errorf("waiting for pod %s to go: watch closed", name)
			}
			switch event.Type {
			case watch.Deleted:
				return nil
			case watch.Error:
				return fmt.Errorf("watching pod %s: %w", name, apierrors.FromObject(event.Object))
			}
		}
	}
}

// IsEnded reports whether a pod reached a terminal phase and will not serve again.
func IsEnded(pod *corev1.Pod) bool {
	return pod != nil && (pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded)
}

// IsOOMKilled reports whether any container in the pod was terminated by the OOM killer.
func IsOOMKilled(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Terminated != nil && status.State.Terminated.Reason == "OOMKilled" {
			return true
		}
		if status.LastTerminationState.Terminated != nil && status.LastTerminationState.Terminated.Reason == "OOMKilled" {
			return true
		}
	}
	return false
}

// IsCrashLooping reports whether any container in the pod is in CrashLoopBackOff.
func IsCrashLooping(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Waiting != nil && status.State.Waiting.Reason == "CrashLoopBackOff" {
			return true
		}
	}
	return false
}

// IsReady reports whether a pod is running with an IP and Ready condition.
func IsReady(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	ready, err := isReady(pod)
	return err == nil && ready
}

// isReady reports whether a pod serves; a pod that ended or is crash-looping will not.
func isReady(pod *corev1.Pod) (bool, error) {
	switch pod.Status.Phase {
	case corev1.PodFailed, corev1.PodSucceeded:
		if IsOOMKilled(pod) {
			return false, fmt.Errorf("pod %s ended: OOMKilled", pod.Name)
		}
		return false, fmt.Errorf("pod %s ended: %s %s", pod.Name, pod.Status.Reason, pod.Status.Message)
	case corev1.PodRunning:
	default:
		return false, nil
	}
	if IsCrashLooping(pod) {
		return false, fmt.Errorf("pod %s is in CrashLoopBackOff", pod.Name)
	}
	if pod.Status.PodIP == "" {
		return false, nil
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue, nil
		}
	}
	return false, nil
}

// RecordStart records a running pod on its workspace: its node and when it started.
func RecordStart(workspace *pb.Workspace, pod *corev1.Pod) {
	workspace.State = pb.Workspace_STATE_RUNNING
	workspace.Node = pod.Spec.NodeName
	workspace.StartTime = nil
	if pod.Status.StartTime != nil {
		workspace.StartTime = timestamppb.New(pod.Status.StartTime.Time)
	}
}

// LastActiveTime returns when a call last used a pod, if any has.
func LastActiveTime(pod *corev1.Pod) (time.Time, bool) {
	return annotationTime(pod, AnnotationLastActive)
}

// LastProxiedTime returns when live proxied HTTP/WebSocket traffic last used a pod, if any has.
func LastProxiedTime(pod *corev1.Pod) (time.Time, bool) {
	return annotationTime(pod, AnnotationLastProxied)
}

func annotationTime(pod *corev1.Pod, annotation string) (time.Time, bool) {
	parsed, err := time.Parse(time.RFC3339, pod.Annotations[annotation])
	if err != nil {
		return time.Time{}, false
	}
	return parsed, true
}

// Touch stamps a pod as used at now, at most once per ActivityInterval: it returns the pod as is
// when it was stamped more recently.
func (p *Pods) Touch(ctx context.Context, pod *corev1.Pod, now time.Time) (*corev1.Pod, error) {
	return p.touchAnnotation(ctx, pod, AnnotationLastActive, now)
}

// TouchProxied stamps a pod's last live proxied traffic time at now, at most once per
// ActivityInterval: it returns the pod as is when it was stamped more recently.
func (p *Pods) TouchProxied(ctx context.Context, pod *corev1.Pod, now time.Time) (*corev1.Pod, error) {
	return p.touchAnnotation(ctx, pod, AnnotationLastProxied, now)
}

func (p *Pods) touchAnnotation(ctx context.Context, pod *corev1.Pod, annotation string, now time.Time) (*corev1.Pod, error) {
	if last, ok := annotationTime(pod, annotation); ok && now.Sub(last) < p.effectiveActivityInterval() {
		return pod, nil
	}
	patch := map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]string{annotation: now.UTC().Format(time.RFC3339)},
		},
	}
	patchBytes, err := json.Marshal(patch)
	if err != nil {
		return nil, fmt.Errorf("marshaling patch: %w", err)
	}
	patched, err := p.pods.Patch(ctx, pod.Name, types.MergePatchType, patchBytes, metav1.PatchOptions{})
	if err != nil {
		return nil, fmt.Errorf("stamping pod %s: %w", pod.Name, err)
	}
	return patched, nil
}

// KeepActive stamps a pod every ActivityInterval until ctx is done: while an Exec or a terminal
// stays open, the reaper must not take its pod. It returns ctx's error, or the first failed stamp.
func (p *Pods) KeepActive(ctx context.Context, pod *corev1.Pod) error {
	ticker := time.NewTicker(p.effectiveActivityInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case now := <-ticker.C:
			touched, err := p.Touch(ctx, pod, now)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return err
			}
			pod = touched
		}
	}
}
