// Package workspace_gateway_service serves WorkspaceGatewayService for every workspace: each Exec is a scheduler job whose
// attempts it runs on the pod of the request's workspace, starting the workspace first when it is not running.
package workspace_gateway_service

import (
	"context"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	workspaceservicepb "github.com/malonaz/core/genproto/workspace/workspace_service/v1"
	"github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/workspace/pod"
	"github.com/malonaz/core/go/workspace/preview"
)

type Opts struct {
	Namespace             string `long:"namespace" env:"NAMESPACE" required:"true" description:"The namespace workspace pods run in"`
	DisableTLS            bool   `long:"disable-tls" env:"DISABLE_TLS" description:"Dial the workspace-server in plaintext"`
	PreviewSigningKey     string `long:"preview-signing-key" env:"PREVIEW_SIGNING_KEY" description:"HMAC secret for verifying preview tickets and signing session cookies"`
	PreviewInsecureCookie bool   `long:"preview-insecure-cookie" env:"PREVIEW_INSECURE_COOKIE" description:"Omit Secure attribute on preview session cookies (local HTTP development only)"`
}

// execDialer reaches the WorkspaceService of a running pod. close releases it.
type execDialer func(ctx context.Context, pod *corev1.Pod) (client workspaceservicepb.WorkspaceServiceClient, close func() error, err error)

type runtime struct {
	podConfig *pod.Config
	// pods and dialExec are set on start, or by tests.
	pods     *pod.Pods
	dialExec execDialer

	previewSigner        *preview.Signer
	previewSessionTTL    time.Duration
	previewTouchInterval time.Duration
	now                  func() time.Time

	previewTouchMu              sync.Mutex
	workspaceToLastPreviewTouch map[string]time.Time
}

func newRuntime(opts *Opts) (*runtime, error) {
	podConfig := &pod.Config{Namespace: opts.Namespace, DisableTLS: opts.DisableTLS}
	var previewSigner *preview.Signer
	if opts.PreviewSigningKey != "" {
		var err error
		if previewSigner, err = preview.NewSigner([]byte(opts.PreviewSigningKey)); err != nil {
			return nil, fmt.Errorf("creating preview signer: %w", err)
		}
	}
	return &runtime{
		podConfig:                   podConfig,
		previewSigner:               previewSigner,
		previewSessionTTL:           preview.DefaultSessionTTL,
		previewTouchInterval:        pod.ActivityInterval,
		now:                         time.Now,
		workspaceToLastPreviewTouch: map[string]time.Time{},
	}, nil
}

// start connects to the cluster.
func (s *Service) start(context.Context) (func(), error) {
	if s.pods == nil {
		config, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("loading in-cluster config: %w", err)
		}
		clientset, err := kubernetes.NewForConfig(config)
		if err != nil {
			return nil, fmt.Errorf("creating kubernetes client: %w", err)
		}
		s.pods = pod.NewPods(clientset, s.opts.Namespace)
	}
	if s.dialExec == nil {
		s.dialExec = s.dialPodExec
	}
	return func() {}, nil
}

// dialPodExec dials a running pod's workspace-server by its IP.
func (s *Service) dialPodExec(ctx context.Context, workspacePod *corev1.Pod) (workspaceservicepb.WorkspaceServiceClient, func() error, error) {
	clientOpts, err := s.podConfig.ClientOpts(workspacePod)
	if err != nil {
		return nil, nil, err
	}
	connection, err := grpc.NewConnection(clientOpts, s.certsOpts, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("creating workspace-server connection: %w", err)
	}
	if err := connection.Connect(ctx); err != nil {
		return nil, nil, fmt.Errorf("connecting to workspace-server: %w", err)
	}
	return workspaceservicepb.NewWorkspaceServiceClient(connection.Get()), connection.Close, nil
}
