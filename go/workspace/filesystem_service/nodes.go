package filesystem_service

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"

	nodeservicepb "github.com/malonaz/core/genproto/workspace/node_service/v1"
	"github.com/malonaz/core/go/certs"
	"github.com/malonaz/core/go/grpc"
)

// agentLabelValue selects the workspace-node DaemonSet's pods by app.kubernetes.io/name, and names
// them in their namespace's certificate.
const agentLabelValue = "workspace-node"

// errNodeGone is returned for a node the cluster no longer has: its disk went with it.
var errNodeGone = errors.New("node is gone")

// nodes reaches the workspace agent running on a node.
type nodes interface {
	// Client dials the agent of a node, or of a random node when node is empty. close releases it.
	// It fails with errNodeGone when the node is gone.
	Client(ctx context.Context, node string) (client nodeservicepb.NodeServiceClient, close func(), err error)
}

// agentNodes finds a node's agent among the agent DaemonSet's pods and dials its IP.
type agentNodes struct {
	pods      typedcorev1.PodInterface
	nodes     typedcorev1.NodeInterface
	opts      *Opts
	certsOpts *certs.Opts
}

func newAgentNodes(clientset kubernetes.Interface, opts *Opts, certsOpts *certs.Opts) *agentNodes {
	return &agentNodes{pods: clientset.CoreV1().Pods(opts.AgentNamespace), nodes: clientset.CoreV1().Nodes(), opts: opts, certsOpts: certsOpts}
}

// Client implements nodes.
func (n *agentNodes) Client(ctx context.Context, node string) (nodeservicepb.NodeServiceClient, func(), error) {
	listOptions := metav1.ListOptions{
		LabelSelector: labels.SelectorFromSet(labels.Set{"app.kubernetes.io/name": agentLabelValue}).String(),
		FieldSelector: fields.OneTermEqualSelector("status.phase", string(corev1.PodRunning)).String(),
	}
	if node != "" {
		listOptions.FieldSelector = fields.AndSelectors(
			fields.OneTermEqualSelector("status.phase", string(corev1.PodRunning)),
			fields.OneTermEqualSelector("spec.nodeName", node),
		).String()
	}
	podList, err := n.pods.List(ctx, listOptions)
	if err != nil {
		return nil, nil, fmt.Errorf("listing agent pods: %w", err)
	}
	var hosts []string
	for _, pod := range podList.Items {
		if pod.Status.PodIP != "" {
			hosts = append(hosts, pod.Status.PodIP)
		}
	}
	if len(hosts) == 0 {
		// Only a deleted Node is gone: an unready node or a restarting agent comes back.
		if node != "" {
			if _, err := n.nodes.Get(ctx, node, metav1.GetOptions{}); apierrors.IsNotFound(err) {
				return nil, nil, fmt.Errorf("%w: %s", errNodeGone, node)
			}
		}
		return nil, nil, fmt.Errorf("no running agent on node %q", node)
	}
	// Any node: a random one, so a retry likely avoids a broken node.
	host := hosts[rand.IntN(len(hosts))]

	connection, err := grpc.NewConnection(n.clientOpts(host), n.certsOpts, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("creating agent connection: %w", err)
	}
	if err := connection.Connect(ctx); err != nil {
		return nil, nil, fmt.Errorf("connecting to agent %s: %w", host, err)
	}
	close := func() { connection.Close() }
	return nodeservicepb.NewNodeServiceClient(connection.Get()), close, nil
}

// clientOpts dials an agent's IP, verified against a name its namespace's wildcard certificate covers.
func (n *agentNodes) clientOpts(host string) *grpc.ClientOpts {
	clientOpts := &grpc.ClientOpts{Host: host, Port: n.opts.AgentPort, DisableTLS: n.opts.AgentDisableTLS}
	if !n.opts.AgentDisableTLS {
		clientOpts.TLSServerName = agentLabelValue + "." + n.opts.AgentNamespace + ".svc"
	}
	return clientOpts
}
