package pod

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	pb "github.com/malonaz/core/genproto/workspace/v1"
)

func newTestPods(t *testing.T) (*Pods, *corev1.Pod) {
	t.Helper()
	pod, err := Spec(testConfig(), testWorkspace(), testFilesystemNameToFilesystem)
	require.NoError(t, err)
	return NewPods(fake.NewClientset(), testNamespace), pod
}

func TestGetOrCreate(t *testing.T) {
	ctx := context.Background()
	pods, pod := newTestPods(t)

	created, err := pods.GetOrCreate(ctx, pod)
	require.NoError(t, err)
	require.Equal(t, pod.Spec, created.Spec)

	// Another service creating it first: the existing pod is returned, not replaced.
	other := pod.DeepCopy()
	other.Spec.Containers[0].Image = "workspace-server:2"
	existing, err := pods.GetOrCreate(ctx, other)
	require.NoError(t, err)
	require.Equal(t, "workspace-server:1", existing.Spec.Containers[0].Image)

	require.NoError(t, pods.Delete(ctx, pod.Name))
	require.NoError(t, pods.Delete(ctx, pod.Name))
	_, err = pods.Get(ctx, pod.Name)
	require.Error(t, err)
}

// running sets a pod's status as the kubelet does once it serves.
func running(pod *corev1.Pod, startTime time.Time) *corev1.Pod {
	pod = pod.DeepCopy()
	pod.Spec.NodeName = "node-1"
	pod.Status = corev1.PodStatus{
		Phase:      corev1.PodRunning,
		PodIP:      "10.0.0.7",
		StartTime:  &metav1.Time{Time: startTime},
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
	}
	return pod
}

func TestWaitRunning(t *testing.T) {
	startTime := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)

	t.Run("becomes ready", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		pods, pod := newTestPods(t)
		created, err := pods.GetOrCreate(ctx, pod)
		require.NoError(t, err)

		go func() {
			time.Sleep(50 * time.Millisecond)
			if _, err := pods.pods.UpdateStatus(ctx, running(created, startTime), metav1.UpdateOptions{}); err != nil {
				t.Errorf("updating status: %v", err)
			}
		}()
		ready, err := pods.WaitRunning(ctx, pod.Name)
		require.NoError(t, err)

		workspace := testWorkspace()
		RecordStart(workspace, ready)
		expected := testWorkspace()
		expected.State = pb.Workspace_STATE_RUNNING
		expected.Node = "node-1"
		expected.StartTime = timestamppb.New(startTime)
		require.Equal(t, expected, workspace)
	})

	t.Run("already ready", func(t *testing.T) {
		ctx := context.Background()
		pods, pod := newTestPods(t)
		_, err := pods.GetOrCreate(ctx, running(pod, startTime))
		require.NoError(t, err)
		ready, err := pods.WaitRunning(ctx, pod.Name)
		require.NoError(t, err)
		require.Equal(t, "10.0.0.7", ready.Status.PodIP)
	})

	t.Run("failed", func(t *testing.T) {
		ctx := context.Background()
		pods, pod := newTestPods(t)
		pod.Status = corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted", Message: "disk pressure"}
		_, err := pods.GetOrCreate(ctx, pod)
		require.NoError(t, err)
		_, err = pods.WaitRunning(ctx, pod.Name)
		require.ErrorContains(t, err, "ended: Evicted disk pressure")
	})

	t.Run("deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		pods, pod := newTestPods(t)
		_, err := pods.GetOrCreate(ctx, pod)
		require.NoError(t, err)
		_, err = pods.WaitRunning(ctx, pod.Name)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})

	t.Run("deleted", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		pods, pod := newTestPods(t)
		_, err := pods.GetOrCreate(ctx, pod)
		require.NoError(t, err)
		go func() {
			time.Sleep(50 * time.Millisecond)
			if err := pods.Delete(ctx, pod.Name); err != nil {
				t.Errorf("deleting pod: %v", err)
			}
		}()
		_, err = pods.WaitRunning(ctx, pod.Name)
		require.ErrorContains(t, err, "deleted while starting")
	})
}

func TestTouch(t *testing.T) {
	ctx := context.Background()
	pods, pod := newTestPods(t)
	created, err := pods.GetOrCreate(ctx, pod)
	require.NoError(t, err)
	_, ok := LastActiveTime(created)
	require.False(t, ok)

	now := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	touched, err := pods.Touch(ctx, created, now)
	require.NoError(t, err)
	lastActive, ok := LastActiveTime(touched)
	require.True(t, ok)
	require.Equal(t, now, lastActive)

	// Within the interval: not stamped again.
	again, err := pods.Touch(ctx, touched, now.Add(30*time.Second))
	require.NoError(t, err)
	require.Same(t, touched, again)

	later, err := pods.Touch(ctx, touched, now.Add(ActivityInterval))
	require.NoError(t, err)
	stored, err := pods.Get(ctx, pod.Name)
	require.NoError(t, err)
	require.Equal(t, later.Annotations, stored.Annotations)
	require.Equal(t, map[string]string{
		AnnotationWorkspace:  testWorkspaceName,
		AnnotationMounts:     MountsHash(testWorkspace().GetMounts()),
		AnnotationLastActive: "2026-11-27T10:01:00Z",
	}, stored.Annotations)

	// Per-instance SetActivityInterval overrides ActivityInterval without mutating globals.
	pods.SetActivityInterval(5 * time.Second)
	customLater, err := pods.Touch(ctx, stored, now.Add(ActivityInterval+5*time.Second))
	require.NoError(t, err)
	customTime, ok := LastActiveTime(customLater)
	require.True(t, ok)
	require.Equal(t, now.Add(ActivityInterval+5*time.Second), customTime)

	// TouchProxied stamps AnnotationLastProxied independently of AnnotationLastActive.
	_, ok = LastProxiedTime(customLater)
	require.False(t, ok)
	proxiedTime := now.Add(ActivityInterval + 10*time.Second)
	proxied, err := pods.TouchProxied(ctx, customLater, proxiedTime)
	require.NoError(t, err)
	lastProxied, ok := LastProxiedTime(proxied)
	require.True(t, ok)
	require.Equal(t, proxiedTime, lastProxied)
	lastActiveAfterProxied, ok := LastActiveTime(proxied)
	require.True(t, ok)
	require.Equal(t, customTime, lastActiveAfterProxied)

	// Within the interval: TouchProxied does not stamp again.
	proxiedAgain, err := pods.TouchProxied(ctx, proxied, proxiedTime.Add(2*time.Second))
	require.NoError(t, err)
	require.Same(t, proxied, proxiedAgain)
}

func TestWaitDeleted(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pods, pod := newTestPods(t)
	require.NoError(t, pods.WaitDeleted(ctx, pod.Name))

	_, err := pods.GetOrCreate(ctx, pod)
	require.NoError(t, err)
	go func() {
		time.Sleep(50 * time.Millisecond)
		if err := pods.Delete(ctx, pod.Name); err != nil {
			t.Errorf("deleting pod: %v", err)
		}
	}()
	require.NoError(t, pods.WaitDeleted(ctx, pod.Name))

	_, err = pods.GetOrCreate(ctx, pod)
	require.NoError(t, err)
	timeoutCtx, timeoutCancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer timeoutCancel()
	require.ErrorIs(t, pods.WaitDeleted(timeoutCtx, pod.Name), context.DeadlineExceeded)
}

func TestRelease(t *testing.T) {
	ctx := context.Background()
	clientset := fake.NewClientset()
	pods := NewPods(clientset, testNamespace)
	pod, err := Spec(testConfig(), testWorkspace(), testFilesystemNameToFilesystem)
	require.NoError(t, err)
	require.True(t, IsHeld(pod))
	require.NoError(t, pods.Release(ctx, pod.Name))

	created, err := pods.GetOrCreate(ctx, pod)
	require.NoError(t, err)
	require.True(t, IsHeld(created))
	require.NoError(t, pods.Release(ctx, pod.Name))
	released, err := pods.Get(ctx, pod.Name)
	require.NoError(t, err)
	require.False(t, IsHeld(released))
	require.Equal(t, created.Annotations, released.Annotations)

	// A failed release fails the delete, which leaves the pod.
	clientset.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
		return true, nil, errors.New("patch refused")
	})
	require.ErrorContains(t, pods.Delete(ctx, pod.Name), "patch refused")
	_, err = pods.Get(ctx, pod.Name)
	require.NoError(t, err)
}

func TestList(t *testing.T) {
	ctx := context.Background()
	pods, pod := newTestPods(t)
	other := pod.DeepCopy()
	other.Name = "not-a-workspace"
	other.Labels = nil
	for _, created := range []*corev1.Pod{pod, other} {
		_, err := pods.GetOrCreate(ctx, created)
		require.NoError(t, err)
	}
	listed, err := pods.List(ctx)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.Equal(t, pod.Name, listed[0].Name)
}

func TestPodStatusHelpers(t *testing.T) {
	require.False(t, IsEnded(nil))
	require.False(t, IsOOMKilled(nil))
	require.False(t, IsCrashLooping(nil))

	failedOOM := &corev1.Pod{
		Status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137}},
			}},
		},
	}
	require.True(t, IsEnded(failedOOM))
	require.True(t, IsOOMKilled(failedOOM))
	require.False(t, IsCrashLooping(failedOOM))

	crashLoop := &corev1.Pod{
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled"}},
			}},
		},
	}
	require.False(t, IsEnded(crashLoop))
	require.True(t, IsOOMKilled(crashLoop))
	require.True(t, IsCrashLooping(crashLoop))

	_, err := isReady(failedOOM)
	require.ErrorContains(t, err, "OOMKilled")
	_, err = isReady(crashLoop)
	require.ErrorContains(t, err, "CrashLoopBackOff")

	require.False(t, IsReady(nil))
	require.False(t, IsReady(failedOOM))
	require.False(t, IsReady(crashLoop))
	require.False(t, IsReady(&corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.1"}}))
	require.True(t, IsReady(&corev1.Pod{
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			PodIP:      "10.0.0.1",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}))
}

func TestStatusCode(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	expiredCtx, expire := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer expire()

	for _, testCase := range []struct {
		name     string
		ctx      context.Context
		err      error
		fallback codes.Code
		expected codes.Code
	}{
		{
			name:     "wrapped context canceled",
			ctx:      context.Background(),
			err:      fmt.Errorf("getting pod: %w", context.Canceled),
			fallback: codes.Internal,
			expected: codes.Canceled,
		},
		{
			name:     "wrapped context deadline exceeded",
			ctx:      context.Background(),
			err:      fmt.Errorf("getting pod: %w", context.DeadlineExceeded),
			fallback: codes.Internal,
			expected: codes.DeadlineExceeded,
		},
		{
			name:     "canceled context with non-context error",
			ctx:      canceledCtx,
			err:      errors.New("connection closed"),
			fallback: codes.Internal,
			expected: codes.Canceled,
		},
		{
			name:     "expired context with non-context error",
			ctx:      expiredCtx,
			err:      errors.New("i/o timeout"),
			fallback: codes.Unavailable,
			expected: codes.DeadlineExceeded,
		},
		{
			name:     "non-context error uses fallback",
			ctx:      context.Background(),
			err:      errors.New("apiserver refused"),
			fallback: codes.Internal,
			expected: codes.Internal,
		},
		{
			name:     "nil context uses fallback for non-context error",
			ctx:      nil,
			err:      errors.New("apiserver refused"),
			fallback: codes.Unavailable,
			expected: codes.Unavailable,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			require.Equal(t, testCase.expected, StatusCode(testCase.ctx, testCase.err, testCase.fallback))
		})
	}
}
