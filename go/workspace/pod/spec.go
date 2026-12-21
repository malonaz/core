// Package pod builds, finds and reaches a workspace's pod: the library workspace-gateway,
// workspace-manager and filesystem-manager share, so none carries its own pod logic.
package pod

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/grpc"
)

const (
	// LabelName selects every workspace pod, for the reaper and network policies.
	LabelName  = "app.kubernetes.io/name"
	labelValue = "workspace"

	// AnnotationWorkspace holds the workspace's resource name: label values cannot hold it.
	AnnotationWorkspace = "workspace.malonaz.com/workspace"
	// AnnotationMounts holds a hash of the mounts the pod was built with.
	AnnotationMounts = "workspace.malonaz.com/mounts"
	// AnnotationLastActive holds when a call last used the pod, RFC 3339.
	AnnotationLastActive = "workspace.malonaz.com/last-active"
	// AnnotationLastProxied holds when a live proxied HTTP/WebSocket response last succeeded, RFC 3339.
	AnnotationLastProxied = "workspace.malonaz.com/last-proxied"
	// FinalizerSnapshot holds a pod deleted by anyone but workspace-manager, a node drain, until
	// its workspace is snapshotted on the node holding its copies.
	FinalizerSnapshot = "workspace.malonaz.com/snapshot"

	tmpDirectory      = "/tmp"
	certsDirectory    = "/etc/certs"
	containerName     = "workspace-server"
	portName          = "grpc"
	tmpVolume         = "tmp"
	certsVolume       = "certs"
	mountVolumePrefix = "mount-"
	cacheVolumePrefix = "cache-"
	// certsMode leaves the key to the server's user, root: the image sets no other.
	certsMode int32 = 0o400

	// port is the workspace-server's gRPC port.
	port = 9090
	// runtimeClassName sandboxes the commands in gVisor.
	runtimeClassName = "gvisor"
	// csiDriver mounts the filesystems on the node.
	csiDriver = "workspaces.onikisu"
)

// tmpSizeLimit bounds `/tmp`, on the node's disk.
var tmpSizeLimit = resource.MustParse("4Gi")

// CacheMount is a node-local cache seed mounted into every workspace pod as a per-pod overlayfs.
type CacheMount struct {
	// Name identifies the cache seed on the node (for example "gomodcache").
	Name string
	// Path is where the overlay is mounted in the workspace container (for example "/go/pkg/mod").
	Path string
}

// Config is how every workspace pod runs, the same for all workspaces.
type Config struct {
	// Namespace holds the workspace pods.
	Namespace string
	// Image runs core's workspace-server.
	Image string
	// DisableTLS serves and dials the workspace-server in plaintext.
	DisableTLS bool
	// Resources of the workspace-server container, which runs the commands.
	Resources corev1.ResourceRequirements
	// Env is passed to the workspace-server: TLS and authentication flags.
	Env []corev1.EnvVar
	// CacheMounts are node-local cache seeds mounted as per-pod overlays in allowed workspaces.
	CacheMounts []CacheMount
	// CacheMountOrganizations restricts CacheMounts to workspaces owned by these organizations
	// (e.g. "organizations/hearth"). Empty allows none.
	CacheMountOrganizations []string
	// Annotations are extra annotations merged onto every workspace pod. System annotations
	// (AnnotationWorkspace, AnnotationMounts) always take precedence.
	Annotations map[string]string
}

// Name is the pod of a workspace: a hash of its resource name, unique across owners.
func Name(workspaceName string) string {
	sum := sha256.Sum256([]byte(workspaceName))
	return "ws-" + hex.EncodeToString(sum[:])[:20]
}

// OverQuota reports whether a SHARED filesystem holds more than its quota: it then mounts
// read-only, whatever its mounts' mode, until a measure finds it back under.
func OverQuota(filesystem *pb.Filesystem) bool {
	return filesystem.GetKind() == pb.Filesystem_KIND_SHARED && filesystem.GetQuotaBytes() > 0 && filesystem.GetUsedBytes() > filesystem.GetQuotaBytes()
}

// Spec builds the pod of a workspace with its mounts. filesystemNameToFilesystem holds every
// mounted filesystem: its kind decides how the node mounts it, its quota how much it may hold.
func Spec(config *Config, workspace *pb.Workspace, filesystemNameToFilesystem map[string]*pb.Filesystem) (*corev1.Pod, error) {
	// Copies: the pod must not alias the shared defaults.
	tmpSizeLimit := tmpSizeLimit.DeepCopy()
	runtimeClassName := runtimeClassName
	volumeMounts := []corev1.VolumeMount{{Name: tmpVolume, MountPath: tmpDirectory}}
	volumes := []corev1.Volume{
		{Name: tmpVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &tmpSizeLimit}}},
	}
	mountPathSet := map[string]struct{}{tmpDirectory: {}}
	if !config.DisableTLS {
		mountPathSet[certsDirectory] = struct{}{}
	}
	for i, mount := range workspace.GetMounts() {
		filesystem := filesystemNameToFilesystem[mount.GetFilesystem()]
		kind := filesystem.GetKind()
		if kind == pb.Filesystem_KIND_UNSPECIFIED {
			return nil, fmt.Errorf("no kind for filesystem %s", mount.GetFilesystem())
		}
		readOnly := mount.GetMode() == pb.Mount_MODE_READ_ONLY || OverQuota(filesystem)
		volume := corev1.Volume{
			Name: mountVolumePrefix + strconv.Itoa(i),
			VolumeSource: corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{
				Driver:   csiDriver,
				ReadOnly: &readOnly,
				VolumeAttributes: map[string]string{
					"filesystem": mount.GetFilesystem(),
					"kind":       strings.ToLower(strings.TrimPrefix(kind.String(), "KIND_")),
					"readOnly":   strconv.FormatBool(readOnly),
					"quotaBytes": strconv.FormatInt(filesystem.GetQuotaBytes(), 10),
				},
			}},
		}
		volumes = append(volumes, volume)
		volumeMounts = append(volumeMounts, corev1.VolumeMount{Name: volume.Name, MountPath: mount.GetPath(), ReadOnly: readOnly})
		mountPathSet[mount.GetPath()] = struct{}{}
	}
	if allowsCacheMounts(config, workspace.GetName()) {
		for i, cacheMount := range config.CacheMounts {
			if _, exists := mountPathSet[cacheMount.Path]; exists {
				continue
			}
			readOnly := false
			volume := corev1.Volume{
				Name: cacheVolumePrefix + strconv.Itoa(i),
				VolumeSource: corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{
					Driver:   csiDriver,
					ReadOnly: &readOnly,
					VolumeAttributes: map[string]string{
						"kind":  "cache",
						"cache": cacheMount.Name,
					},
				}},
			}
			volumes = append(volumes, volume)
			volumeMounts = append(volumeMounts, corev1.VolumeMount{Name: volume.Name, MountPath: cacheMount.Path})
			mountPathSet[cacheMount.Path] = struct{}{}
		}
	}

	// Commands start in the first mount, or `/tmp` with none.
	directory := tmpDirectory
	if len(workspace.GetMounts()) > 0 {
		directory = workspace.GetMounts()[0].GetPath()
	}
	env := []corev1.EnvVar{
		{Name: "WORKSPACE_SERVICE_DIRECTORY", Value: directory},
		{Name: "WORKSPACE_SERVICE_GRPC_PORT", Value: strconv.Itoa(port)},
		{Name: "WORKSPACE_SERVICE_GRPC_DISABLE_TLS", Value: strconv.FormatBool(config.DisableTLS)},
	}
	if !config.DisableTLS {
		certsMode := certsMode
		volumes = append(volumes, corev1.Volume{
			Name: certsVolume,
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: TLSSecretName(Name(workspace.GetName())), DefaultMode: &certsMode},
			},
		})
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      certsVolume,
			MountPath: certsDirectory,
			ReadOnly:  true,
		})
		env = append(env,
			corev1.EnvVar{Name: "CERTS_SERVER_CERT_FILE", Value: certsDirectory + "/tls.crt"},
			corev1.EnvVar{Name: "CERTS_SERVER_KEY_FILE", Value: certsDirectory + "/tls.key"},
		)
	}
	resources := *config.Resources.DeepCopy()
	if resourceRequests := workspace.GetResourceRequests(); resourceRequests != nil {
		if cpu := resourceRequests.GetCpu(); cpu != "" {
			parsed, err := resource.ParseQuantity(cpu)
			if err != nil {
				return nil, fmt.Errorf("parsing cpu request %q: %w", cpu, err)
			}
			if parsed.Sign() <= 0 {
				return nil, fmt.Errorf("cpu request %q must be positive", cpu)
			}
			if resources.Requests == nil {
				resources.Requests = corev1.ResourceList{}
			}
			resources.Requests[corev1.ResourceCPU] = parsed
			if limit, ok := resources.Limits[corev1.ResourceCPU]; ok && parsed.Cmp(limit) > 0 {
				resources.Limits[corev1.ResourceCPU] = parsed.DeepCopy()
			}
		}
		if memory := resourceRequests.GetMemory(); memory != "" {
			parsed, err := resource.ParseQuantity(memory)
			if err != nil {
				return nil, fmt.Errorf("parsing memory request %q: %w", memory, err)
			}
			if parsed.Sign() <= 0 {
				return nil, fmt.Errorf("memory request %q must be positive", memory)
			}
			if resources.Requests == nil {
				resources.Requests = corev1.ResourceList{}
			}
			resources.Requests[corev1.ResourceMemory] = parsed
			if limit, ok := resources.Limits[corev1.ResourceMemory]; ok && parsed.Cmp(limit) > 0 {
				resources.Limits[corev1.ResourceMemory] = parsed.DeepCopy()
			}
		}
	}
	if workspace.GetMemoryLimitBytes() > 0 {
		limit := resource.NewQuantity(workspace.GetMemoryLimitBytes(), resource.BinarySI)
		if resources.Limits == nil {
			resources.Limits = corev1.ResourceList{}
		}
		if current, ok := resources.Limits[corev1.ResourceMemory]; !ok || limit.Cmp(current) > 0 {
			resources.Limits[corev1.ResourceMemory] = *limit
		}
	}
	containers := []corev1.Container{{
		Name:         containerName,
		Image:        config.Image,
		Env:          append(env, config.Env...),
		Resources:    resources,
		Ports:        []corev1.ContainerPort{{Name: portName, ContainerPort: port}},
		VolumeMounts: volumeMounts,
		ReadinessProbe: &corev1.Probe{
			ProbeHandler:  corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromString(portName)}},
			PeriodSeconds: 1,
		},
	}}

	annotations := make(map[string]string, len(config.Annotations)+2)
	for key, value := range config.Annotations {
		annotations[key] = value
	}
	annotations[AnnotationWorkspace] = workspace.GetName()
	annotations[AnnotationMounts] = MountsHash(workspace.GetMounts())

	automountServiceAccountToken := false
	enableServiceLinks := false
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        Name(workspace.GetName()),
			Namespace:   config.Namespace,
			Labels:      map[string]string{LabelName: labelValue},
			Annotations: annotations,
			Finalizers:  []string{FinalizerSnapshot},
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                corev1.RestartPolicyNever,
			RuntimeClassName:             &runtimeClassName,
			AutomountServiceAccountToken: &automountServiceAccountToken,
			EnableServiceLinks:           &enableServiceLinks,
			Affinity:                     localNodeAffinity(workspace.GetMounts(), filesystemNameToFilesystem),
			Containers:                   containers,
			Volumes:                      volumes,
		},
	}
	return pod, nil
}

// MemoryLimitBytes returns the workspace-server container's memory limit in bytes, or 0 when unset.
func MemoryLimitBytes(pod *corev1.Pod) int64 {
	if pod == nil {
		return 0
	}
	for _, container := range pod.Spec.Containers {
		if container.Name == containerName {
			if limit, ok := container.Resources.Limits[corev1.ResourceMemory]; ok {
				return limit.Value()
			}
		}
	}
	return 0
}

// MemoryLimit formats the workspace-server container's memory limit (e.g. "2Gi"), or "" when unset.
func MemoryLimit(pod *corev1.Pod) string {
	limitBytes := MemoryLimitBytes(pod)
	if limitBytes <= 0 {
		return ""
	}
	return resource.NewQuantity(limitBytes, resource.BinarySI).String()
}

// MountsHash identifies a list of mounts: equal for the same mounts in the same order.
func MountsHash(mounts []*pb.Mount) string {
	hash := sha256.New()
	for _, mount := range mounts {
		fmt.Fprintf(hash, "%s\x00%s\x00%d\x00", mount.GetFilesystem(), mount.GetPath(), mount.GetMode())
	}
	return hex.EncodeToString(hash.Sum(nil))[:20]
}

// HasMounts reports whether a pod was built with those mounts.
func HasMounts(pod *corev1.Pod, mounts []*pb.Mount) bool {
	return pod.Annotations[AnnotationMounts] == MountsHash(mounts)
}

// ReadWriteSharedFilesystems returns the resource names of every SHARED filesystem mounted
// read-write by workspacePod.
func ReadWriteSharedFilesystems(workspacePod *corev1.Pod) []string {
	if workspacePod == nil {
		return nil
	}
	var filesystems []string
	for _, volume := range workspacePod.Spec.Volumes {
		if volume.CSI == nil || volume.CSI.Driver != csiDriver {
			continue
		}
		if volume.CSI.VolumeAttributes["kind"] != "shared" {
			continue
		}
		if volume.CSI.ReadOnly != nil && *volume.CSI.ReadOnly {
			continue
		}
		if volume.CSI.VolumeAttributes["readOnly"] == "true" {
			continue
		}
		if filesystem := volume.CSI.VolumeAttributes["filesystem"]; filesystem != "" {
			filesystems = append(filesystems, filesystem)
		}
	}
	return filesystems
}

// ClientOpts addresses a running pod's workspace-server by its IP, with the port and TLS its spec
// serves on, verified against its ServerName: pods have no DNS name.
func (c *Config) ClientOpts(pod *corev1.Pod) (*grpc.ClientOpts, error) {
	if pod.Status.PodIP == "" {
		return nil, fmt.Errorf("pod %s has no IP", pod.Name)
	}
	clientOpts := &grpc.ClientOpts{
		Host:       pod.Status.PodIP,
		Port:       port,
		DisableTLS: c.DisableTLS,
	}
	if !c.DisableTLS {
		clientOpts.TLSServerName = ServerName(pod.Name, pod.Namespace)
	}
	return clientOpts, nil
}

func allowsCacheMounts(config *Config, workspaceName string) bool {
	if len(config.CacheMounts) == 0 || len(config.CacheMountOrganizations) == 0 {
		return false
	}
	workspaceRn, err := pb.ParseWorkspaceRn(workspaceName)
	if err != nil {
		return false
	}
	return slices.Contains(config.CacheMountOrganizations, workspaceRn.OrganizationRn().String())
}

// localNodeAffinity prefers the nodes already holding the workspace's LOCAL mounts so resumes bind
// the local copy instead of restoring from object storage. SHARED mounts never affect placement,
// and the affinity is always preferred so a full node falls through to another node.
func localNodeAffinity(mounts []*pb.Mount, filesystemNameToFilesystem map[string]*pb.Filesystem) *corev1.Affinity {
	var nodes []string
	nodeToCount := map[string]int{}
	filesystemSet := map[string]struct{}{}
	maxCount := 0
	for _, mount := range mounts {
		filesystemName := mount.GetFilesystem()
		if _, seen := filesystemSet[filesystemName]; seen {
			continue
		}
		filesystem := filesystemNameToFilesystem[filesystemName]
		if filesystem.GetKind() != pb.Filesystem_KIND_LOCAL || filesystem.GetNode() == "" {
			continue
		}
		filesystemSet[filesystemName] = struct{}{}
		node := filesystem.GetNode()
		if nodeToCount[node] == 0 {
			nodes = append(nodes, node)
		}
		nodeToCount[node]++
		maxCount = max(maxCount, nodeToCount[node])
	}
	if len(nodes) == 0 {
		return nil
	}
	terms := make([]corev1.PreferredSchedulingTerm, 0, len(nodes))
	for _, node := range nodes {
		weight := max(int32(100*nodeToCount[node]/maxCount), 1)
		terms = append(terms, corev1.PreferredSchedulingTerm{
			Weight: weight,
			Preference: corev1.NodeSelectorTerm{
				MatchExpressions: []corev1.NodeSelectorRequirement{{
					Key:      corev1.LabelHostname,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{node},
				}},
			},
		})
	}
	return &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: terms,
		},
	}
}
