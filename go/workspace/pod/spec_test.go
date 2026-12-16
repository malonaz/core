package pod

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	pb "github.com/malonaz/core/genproto/workspace/v1"
	"github.com/malonaz/core/go/grpc"
)

const (
	testNamespace     = "workspaces"
	testWorkspaceName = "organizations/o/users/u/workspaces/w"
	repoFilesystem    = "organizations/o/users/u/filesystems/repo"
	sharedFilesystem  = "organizations/o/users/u/filesystems/shared"
)

func testConfig() *Config {
	return &Config{
		Namespace:  testNamespace,
		Image:      "workspace-server:1",
		DisableTLS: true,
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
		},
		Env: []corev1.EnvVar{{Name: "WORKSPACE_SERVICE_AUTHENTICATION", Value: "none"}},
	}
}

func testWorkspace() *pb.Workspace {
	return &pb.Workspace{
		Name: testWorkspaceName,
		Mounts: []*pb.Mount{
			{Filesystem: repoFilesystem, Path: "/workspace", Mode: pb.Mount_MODE_READ_WRITE},
			{Filesystem: sharedFilesystem, Path: "/shared/me", Mode: pb.Mount_MODE_READ_ONLY},
		},
	}
}

var testFilesystemNameToFilesystem = map[string]*pb.Filesystem{
	repoFilesystem:   {Name: repoFilesystem, Kind: pb.Filesystem_KIND_LOCAL, QuotaBytes: 10 << 30},
	sharedFilesystem: {Name: sharedFilesystem, Kind: pb.Filesystem_KIND_SHARED},
}

func TestName(t *testing.T) {
	name := Name(testWorkspaceName)
	require.Len(t, name, len("ws-")+20)
	require.Equal(t, name, Name(testWorkspaceName))
	require.NotEqual(t, name, Name("organizations/o/users/other/workspaces/w"))
}

func TestSpec(t *testing.T) {
	t.Run("mounts", func(t *testing.T) {
		pod, err := Spec(testConfig(), testWorkspace(), testFilesystemNameToFilesystem)
		require.NoError(t, err)

		readWrite, readOnly, disabled := false, true, false
		runtimeClassName := "gvisor"
		tmpSizeLimit := resource.MustParse("4Gi")
		expected := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        Name(testWorkspaceName),
				Namespace:   testNamespace,
				Labels:      map[string]string{LabelName: "workspace"},
				Annotations: map[string]string{AnnotationWorkspace: testWorkspaceName, AnnotationMounts: MountsHash(testWorkspace().GetMounts())},
				Finalizers:  []string{FinalizerSnapshot},
			},
			Spec: corev1.PodSpec{
				RestartPolicy:                corev1.RestartPolicyNever,
				RuntimeClassName:             &runtimeClassName,
				AutomountServiceAccountToken: &disabled,
				EnableServiceLinks:           &disabled,
				Containers: []corev1.Container{{
					Name:  "workspace-server",
					Image: "workspace-server:1",
					Env: []corev1.EnvVar{
						{Name: "WORKSPACE_SERVICE_DIRECTORY", Value: "/workspace"},
						{Name: "WORKSPACE_SERVICE_GRPC_PORT", Value: "9090"},
						{Name: "WORKSPACE_SERVICE_GRPC_DISABLE_TLS", Value: "true"},
						{Name: "WORKSPACE_SERVICE_AUTHENTICATION", Value: "none"},
					},
					Ports: []corev1.ContainerPort{{Name: "grpc", ContainerPort: 9090}},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
					},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "tmp", MountPath: "/tmp"},
						{Name: "mount-0", MountPath: "/workspace"},
						{Name: "mount-1", MountPath: "/shared/me", ReadOnly: true},
					},
					ReadinessProbe: &corev1.Probe{
						ProbeHandler:  corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromString("grpc")}},
						PeriodSeconds: 1,
					},
				}},
				Volumes: []corev1.Volume{
					{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &tmpSizeLimit}}},
					{Name: "mount-0", VolumeSource: corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{
						Driver:           "workspaces.onikisu",
						ReadOnly:         &readWrite,
						VolumeAttributes: map[string]string{"filesystem": repoFilesystem, "kind": "local", "readOnly": "false", "quotaBytes": "10737418240"},
					}}},
					{Name: "mount-1", VolumeSource: corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{
						Driver:           "workspaces.onikisu",
						ReadOnly:         &readOnly,
						VolumeAttributes: map[string]string{"filesystem": sharedFilesystem, "kind": "shared", "readOnly": "true", "quotaBytes": "0"},
					}}},
				},
			},
		}
		require.Equal(t, expected, pod)
	})

	t.Run("over-quota SHARED read-only", func(t *testing.T) {
		workspace := testWorkspace()
		workspace.Mounts[1].Mode = pb.Mount_MODE_READ_WRITE
		filesystemNameToFilesystem := map[string]*pb.Filesystem{
			repoFilesystem:   testFilesystemNameToFilesystem[repoFilesystem],
			sharedFilesystem: {Name: sharedFilesystem, Kind: pb.Filesystem_KIND_SHARED, QuotaBytes: 100, UsedBytes: 101},
		}
		pod, err := Spec(testConfig(), workspace, filesystemNameToFilesystem)
		require.NoError(t, err)

		readOnly := true
		expectedVolume := corev1.Volume{Name: "mount-1", VolumeSource: corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{
			Driver:           "workspaces.onikisu",
			ReadOnly:         &readOnly,
			VolumeAttributes: map[string]string{"filesystem": sharedFilesystem, "kind": "shared", "readOnly": "true", "quotaBytes": "100"},
		}}}
		require.Equal(t, expectedVolume, pod.Spec.Volumes[2])
		require.Equal(t, corev1.VolumeMount{Name: "mount-1", MountPath: "/shared/me", ReadOnly: true}, pod.Spec.Containers[0].VolumeMounts[2])
		// The pod still matches the workspace's own mounts, so the reconciler keeps it.
		require.True(t, HasMounts(pod, workspace.GetMounts()))
	})

	t.Run("no mounts runs in /tmp", func(t *testing.T) {
		workspace := &pb.Workspace{Name: testWorkspaceName}
		pod, err := Spec(testConfig(), workspace, nil)
		require.NoError(t, err)
		require.Equal(t, corev1.EnvVar{Name: "WORKSPACE_SERVICE_DIRECTORY", Value: "/tmp"}, pod.Spec.Containers[0].Env[0])
		require.Len(t, pod.Spec.Volumes, 1)
	})

	t.Run("unknown filesystem kind", func(t *testing.T) {
		_, err := Spec(testConfig(), testWorkspace(), map[string]*pb.Filesystem{repoFilesystem: testFilesystemNameToFilesystem[repoFilesystem]})
		require.ErrorContains(t, err, "no kind for filesystem "+sharedFilesystem)
	})

	t.Run("cache mounts", func(t *testing.T) {
		config := testConfig()
		config.CacheMounts = []CacheMount{
			{Name: "gomodcache", Path: "/go/pkg/mod"},
			// Collides with workspace mount /workspace and is skipped.
			{Name: "dup", Path: "/workspace"},
		}
		config.CacheMountOrganizations = []string{"organizations/o"}
		workspacePod, err := Spec(config, testWorkspace(), testFilesystemNameToFilesystem)
		require.NoError(t, err)

		readWrite := false
		expectedVolume := corev1.Volume{
			Name: "cache-0",
			VolumeSource: corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{
				Driver:   "workspaces.onikisu",
				ReadOnly: &readWrite,
				VolumeAttributes: map[string]string{
					"kind":  "cache",
					"cache": "gomodcache",
				},
			}},
		}
		require.Len(t, workspacePod.Spec.Volumes, 4)
		require.Equal(t, expectedVolume, workspacePod.Spec.Volumes[3])
		require.Equal(t, corev1.VolumeMount{Name: "cache-0", MountPath: "/go/pkg/mod"}, workspacePod.Spec.Containers[0].VolumeMounts[3])
		require.True(t, HasMounts(workspacePod, testWorkspace().GetMounts()))

		// Workspaces in other organizations receive no cache mounts.
		otherOrgWorkspace := testWorkspace()
		otherOrgWorkspace.Name = "organizations/other/users/u/workspaces/w"
		otherOrgPod, err := Spec(config, otherOrgWorkspace, testFilesystemNameToFilesystem)
		require.NoError(t, err)
		require.Len(t, otherOrgPod.Spec.Volumes, 3)

		// Empty allowlist fails closed.
		config.CacheMountOrganizations = nil
		noOrgPod, err := Spec(config, testWorkspace(), testFilesystemNameToFilesystem)
		require.NoError(t, err)
		require.Len(t, noOrgPod.Spec.Volumes, 3)
	})

	t.Run("local node affinity", func(t *testing.T) {
		secondRepo := "organizations/o/users/u/filesystems/repo-2"
		thirdRepo := "organizations/o/users/u/filesystems/repo-3"
		unplacedRepo := "organizations/o/users/u/filesystems/unplaced"

		term := func(node string, weight int32) corev1.PreferredSchedulingTerm {
			return corev1.PreferredSchedulingTerm{
				Weight: weight,
				Preference: corev1.NodeSelectorTerm{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key:      corev1.LabelHostname,
						Operator: corev1.NodeSelectorOpIn,
						Values:   []string{node},
					}},
				},
			}
		}
		affinity := func(terms ...corev1.PreferredSchedulingTerm) *corev1.Affinity {
			return &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					PreferredDuringSchedulingIgnoredDuringExecution: terms,
				},
			}
		}

		cases := []struct {
			name        string
			mounts      []*pb.Mount
			filesystems map[string]*pb.Filesystem
			expected    *corev1.Affinity
		}{
			{
				name:     "no mounts",
				expected: nil,
			},
			{
				name:   "only SHARED mount never affects placement",
				mounts: []*pb.Mount{{Filesystem: sharedFilesystem, Path: "/shared/me", Mode: pb.Mount_MODE_READ_WRITE}},
				filesystems: map[string]*pb.Filesystem{
					sharedFilesystem: {Name: sharedFilesystem, Kind: pb.Filesystem_KIND_SHARED, Node: "node-a"},
				},
				expected: nil,
			},
			{
				name:   "unplaced LOCAL mount",
				mounts: []*pb.Mount{{Filesystem: unplacedRepo, Path: "/workspace", Mode: pb.Mount_MODE_READ_WRITE}},
				filesystems: map[string]*pb.Filesystem{
					unplacedRepo: {Name: unplacedRepo, Kind: pb.Filesystem_KIND_LOCAL},
				},
				expected: nil,
			},
			{
				name: "one LOCAL mount alongside SHARED",
				mounts: []*pb.Mount{
					{Filesystem: repoFilesystem, Path: "/workspace", Mode: pb.Mount_MODE_READ_WRITE},
					{Filesystem: sharedFilesystem, Path: "/shared/me", Mode: pb.Mount_MODE_READ_WRITE},
				},
				filesystems: map[string]*pb.Filesystem{
					repoFilesystem:   {Name: repoFilesystem, Kind: pb.Filesystem_KIND_LOCAL, Node: "node-a"},
					sharedFilesystem: {Name: sharedFilesystem, Kind: pb.Filesystem_KIND_SHARED, Node: "node-b"},
				},
				expected: affinity(term("node-a", 100)),
			},
			{
				name: "several LOCAL mounts on the same node deduplicate",
				mounts: []*pb.Mount{
					{Filesystem: repoFilesystem, Path: "/workspace", Mode: pb.Mount_MODE_READ_WRITE},
					{Filesystem: secondRepo, Path: "/extra", Mode: pb.Mount_MODE_READ_ONLY},
				},
				filesystems: map[string]*pb.Filesystem{
					repoFilesystem: {Name: repoFilesystem, Kind: pb.Filesystem_KIND_LOCAL, Node: "node-a"},
					secondRepo:     {Name: secondRepo, Kind: pb.Filesystem_KIND_LOCAL, Node: "node-a"},
				},
				expected: affinity(term("node-a", 100)),
			},
			{
				name: "several LOCAL mounts on different nodes",
				mounts: []*pb.Mount{
					{Filesystem: repoFilesystem, Path: "/workspace", Mode: pb.Mount_MODE_READ_WRITE},
					{Filesystem: secondRepo, Path: "/extra", Mode: pb.Mount_MODE_READ_ONLY},
				},
				filesystems: map[string]*pb.Filesystem{
					repoFilesystem: {Name: repoFilesystem, Kind: pb.Filesystem_KIND_LOCAL, Node: "node-a"},
					secondRepo:     {Name: secondRepo, Kind: pb.Filesystem_KIND_LOCAL, Node: "node-b"},
				},
				expected: affinity(term("node-a", 100), term("node-b", 100)),
			},
			{
				name: "several LOCAL mounts weight the node holding more copies higher",
				mounts: []*pb.Mount{
					{Filesystem: repoFilesystem, Path: "/workspace", Mode: pb.Mount_MODE_READ_WRITE},
					{Filesystem: secondRepo, Path: "/second", Mode: pb.Mount_MODE_READ_ONLY},
					{Filesystem: thirdRepo, Path: "/third", Mode: pb.Mount_MODE_READ_ONLY},
					{Filesystem: unplacedRepo, Path: "/unplaced", Mode: pb.Mount_MODE_READ_WRITE},
					{Filesystem: sharedFilesystem, Path: "/shared/me", Mode: pb.Mount_MODE_READ_WRITE},
				},
				filesystems: map[string]*pb.Filesystem{
					repoFilesystem:   {Name: repoFilesystem, Kind: pb.Filesystem_KIND_LOCAL, Node: "node-a"},
					secondRepo:       {Name: secondRepo, Kind: pb.Filesystem_KIND_LOCAL, Node: "node-b"},
					thirdRepo:        {Name: thirdRepo, Kind: pb.Filesystem_KIND_LOCAL, Node: "node-a"},
					unplacedRepo:     {Name: unplacedRepo, Kind: pb.Filesystem_KIND_LOCAL},
					sharedFilesystem: {Name: sharedFilesystem, Kind: pb.Filesystem_KIND_SHARED},
				},
				expected: affinity(term("node-a", 100), term("node-b", 50)),
			},
			{
				name: "same LOCAL filesystem mounted twice counts once",
				mounts: []*pb.Mount{
					{Filesystem: repoFilesystem, Path: "/workspace", Mode: pb.Mount_MODE_READ_WRITE},
					{Filesystem: repoFilesystem, Path: "/workspace-ro", Mode: pb.Mount_MODE_READ_ONLY},
					{Filesystem: secondRepo, Path: "/second", Mode: pb.Mount_MODE_READ_ONLY},
				},
				filesystems: map[string]*pb.Filesystem{
					repoFilesystem: {Name: repoFilesystem, Kind: pb.Filesystem_KIND_LOCAL, Node: "node-a"},
					secondRepo:     {Name: secondRepo, Kind: pb.Filesystem_KIND_LOCAL, Node: "node-b"},
				},
				expected: affinity(term("node-a", 100), term("node-b", 100)),
			},
		}
		for _, testCase := range cases {
			t.Run(testCase.name, func(t *testing.T) {
				workspace := &pb.Workspace{Name: testWorkspaceName, Mounts: testCase.mounts}
				workspacePod, err := Spec(testConfig(), workspace, testCase.filesystems)
				require.NoError(t, err)
				require.Equal(t, testCase.expected, workspacePod.Spec.Affinity)
			})
		}
	})
}

func TestClientOpts(t *testing.T) {
	t.Run("plaintext", func(t *testing.T) {
		config := testConfig()
		workspacePod, err := Spec(config, testWorkspace(), testFilesystemNameToFilesystem)
		require.NoError(t, err)

		_, err = config.ClientOpts(workspacePod)
		require.ErrorContains(t, err, "has no IP")

		clientOpts, err := config.ClientOpts(running(workspacePod, time.Now()))
		require.NoError(t, err)
		require.Equal(t, &grpc.ClientOpts{Host: "10.0.0.7", Port: 9090, DisableTLS: true}, clientOpts)
	})

	t.Run("TLS verifies the pod's server name", func(t *testing.T) {
		config := testConfig()
		config.DisableTLS = false
		workspacePod, err := Spec(config, testWorkspace(), testFilesystemNameToFilesystem)
		require.NoError(t, err)

		clientOpts, err := config.ClientOpts(running(workspacePod, time.Now()))
		require.NoError(t, err)
		require.Equal(t, &grpc.ClientOpts{
			Host:          "10.0.0.7",
			Port:          9090,
			TLSServerName: Name(testWorkspaceName) + ".workspaces.workspace.internal",
		}, clientOpts)
	})
}

func TestSpecTLS(t *testing.T) {
	config := testConfig()
	config.DisableTLS = false
	workspacePod, err := Spec(config, testWorkspace(), testFilesystemNameToFilesystem)
	require.NoError(t, err)

	certsMode := int32(0o400)
	expected := corev1.PodSpec{
		Volumes: []corev1.Volume{{Name: "certs", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName:  Name(testWorkspaceName) + "-tls",
			DefaultMode: &certsMode,
		}}}},
		Containers: []corev1.Container{{
			Env: []corev1.EnvVar{
				{Name: "WORKSPACE_SERVICE_DIRECTORY", Value: "/workspace"},
				{Name: "WORKSPACE_SERVICE_GRPC_PORT", Value: "9090"},
				{Name: "WORKSPACE_SERVICE_GRPC_DISABLE_TLS", Value: "false"},
				{Name: "CERTS_SERVER_CERT_FILE", Value: "/etc/certs/tls.crt"},
				{Name: "CERTS_SERVER_KEY_FILE", Value: "/etc/certs/tls.key"},
				{Name: "WORKSPACE_SERVICE_AUTHENTICATION", Value: "none"},
			},
			VolumeMounts: []corev1.VolumeMount{{Name: "certs", MountPath: "/etc/certs", ReadOnly: true}},
		}},
	}
	actual := corev1.PodSpec{
		Volumes: workspacePod.Spec.Volumes[3:],
		Containers: []corev1.Container{{
			Env:          workspacePod.Spec.Containers[0].Env,
			VolumeMounts: workspacePod.Spec.Containers[0].VolumeMounts[3:],
		}},
	}
	require.Equal(t, expected, actual)

	// No cache mounts over the certificates.
	config.CacheMounts = []CacheMount{{Name: "certs", Path: "/etc/certs"}}
	config.CacheMountOrganizations = []string{"organizations/o"}
	cachedPod, err := Spec(config, testWorkspace(), testFilesystemNameToFilesystem)
	require.NoError(t, err)
	require.Equal(t, workspacePod, cachedPod)
}

func TestHasMounts(t *testing.T) {
	workspace := testWorkspace()
	pod, err := Spec(testConfig(), workspace, testFilesystemNameToFilesystem)
	require.NoError(t, err)
	require.True(t, HasMounts(pod, workspace.GetMounts()))
	require.False(t, HasMounts(pod, workspace.GetMounts()[:1]))
	require.False(t, HasMounts(pod, []*pb.Mount{workspace.GetMounts()[1], workspace.GetMounts()[0]}))
	require.False(t, HasMounts(&corev1.Pod{}, workspace.GetMounts()))
}

func TestSpecMemoryLimit(t *testing.T) {
	config := testConfig()
	config.Resources.Limits = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")}

	// Default limit when workspace.MemoryLimitBytes is unset or smaller than default.
	workspace := testWorkspace()
	workspacePod, err := Spec(config, workspace, testFilesystemNameToFilesystem)
	require.NoError(t, err)
	require.Equal(t, int64(2<<30), MemoryLimitBytes(workspacePod))
	require.Equal(t, "2Gi", MemoryLimit(workspacePod))

	workspace.MemoryLimitBytes = 1 << 30
	workspacePod, err = Spec(config, workspace, testFilesystemNameToFilesystem)
	require.NoError(t, err)
	require.Equal(t, "2Gi", MemoryLimit(workspacePod))

	// Raised limit when workspace.MemoryLimitBytes exceeds default.
	workspace.MemoryLimitBytes = 4 << 30
	workspacePod, err = Spec(config, workspace, testFilesystemNameToFilesystem)
	require.NoError(t, err)
	require.Equal(t, int64(4<<30), MemoryLimitBytes(workspacePod))
	require.Equal(t, "4Gi", MemoryLimit(workspacePod))

	require.Equal(t, int64(0), MemoryLimitBytes(nil))
	require.Equal(t, "", MemoryLimit(nil))
}

func TestSpecResourceRequests(t *testing.T) {
	config := testConfig()
	config.Resources = corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("250m"),
			corev1.ResourceMemory: resource.MustParse("512Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("2Gi"),
		},
	}

	t.Run("partial override keeps other defaults", func(t *testing.T) {
		workspace := testWorkspace()
		workspace.ResourceRequests = &pb.ResourceRequests{Cpu: "1"}
		workspacePod, err := Spec(config, workspace, testFilesystemNameToFilesystem)
		require.NoError(t, err)
		expected := corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("512Mi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("2Gi"),
			},
		}
		require.Equal(t, expected, workspacePod.Spec.Containers[0].Resources)
	})

	t.Run("request above default limit raises limit to match", func(t *testing.T) {
		workspace := testWorkspace()
		workspace.ResourceRequests = &pb.ResourceRequests{Cpu: "3", Memory: "4Gi"}
		workspacePod, err := Spec(config, workspace, testFilesystemNameToFilesystem)
		require.NoError(t, err)
		expected := corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("3"),
				corev1.ResourceMemory: resource.MustParse("4Gi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("3"),
				corev1.ResourceMemory: resource.MustParse("4Gi"),
			},
		}
		require.Equal(t, expected, workspacePod.Spec.Containers[0].Resources)
	})

	t.Run("OOM memory limit bump still applies above requested memory", func(t *testing.T) {
		workspace := testWorkspace()
		workspace.ResourceRequests = &pb.ResourceRequests{Memory: "3Gi"}
		workspace.MemoryLimitBytes = 6 << 30
		workspacePod, err := Spec(config, workspace, testFilesystemNameToFilesystem)
		require.NoError(t, err)
		expected := corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("250m"),
				corev1.ResourceMemory: resource.MustParse("3Gi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: *resource.NewQuantity(6<<30, resource.BinarySI),
			},
		}
		require.Equal(t, expected, workspacePod.Spec.Containers[0].Resources)
	})

	t.Run("invalid quantities return error", func(t *testing.T) {
		for _, resourceRequests := range []*pb.ResourceRequests{
			{Cpu: "not-a-qty"},
			{Cpu: "0"},
			{Memory: "not-a-qty"},
			{Memory: "0"},
		} {
			workspace := testWorkspace()
			workspace.ResourceRequests = resourceRequests
			_, err := Spec(config, workspace, testFilesystemNameToFilesystem)
			require.Error(t, err)
		}
	})

	t.Run("ephemeral storage preserved alongside resource overrides", func(t *testing.T) {
		ephemeralConfig := testConfig()
		ephemeralConfig.Resources = corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:              resource.MustParse("250m"),
				corev1.ResourceMemory:           resource.MustParse("512Mi"),
				corev1.ResourceEphemeralStorage: resource.MustParse("256Mi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:              resource.MustParse("2"),
				corev1.ResourceMemory:           resource.MustParse("2Gi"),
				corev1.ResourceEphemeralStorage: resource.MustParse("6Gi"),
			},
		}
		workspace := testWorkspace()
		workspace.ResourceRequests = &pb.ResourceRequests{Cpu: "1"}
		workspacePod, err := Spec(ephemeralConfig, workspace, testFilesystemNameToFilesystem)
		require.NoError(t, err)
		expected := corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:              resource.MustParse("1"),
				corev1.ResourceMemory:           resource.MustParse("512Mi"),
				corev1.ResourceEphemeralStorage: resource.MustParse("256Mi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:              resource.MustParse("2"),
				corev1.ResourceMemory:           resource.MustParse("2Gi"),
				corev1.ResourceEphemeralStorage: resource.MustParse("6Gi"),
			},
		}
		require.Equal(t, expected, workspacePod.Spec.Containers[0].Resources)
	})
}

func TestSpecAnnotations(t *testing.T) {
	config := testConfig()
	config.Annotations = map[string]string{
		"kubernetes.io/egress-bandwidth":  "50M",
		"kubernetes.io/ingress-bandwidth": "50M",
		AnnotationWorkspace:               "spoofed-workspace",
		AnnotationMounts:                  "spoofed-mounts",
	}
	workspace := testWorkspace()
	workspacePod, err := Spec(config, workspace, testFilesystemNameToFilesystem)
	require.NoError(t, err)

	// Mutating config after Spec must not affect the built pod.
	config.Annotations["kubernetes.io/egress-bandwidth"] = "999M"

	expectedAnnotations := map[string]string{
		"kubernetes.io/egress-bandwidth":  "50M",
		"kubernetes.io/ingress-bandwidth": "50M",
		AnnotationWorkspace:               testWorkspaceName,
		AnnotationMounts:                  MountsHash(workspace.GetMounts()),
	}
	require.Equal(t, expectedAnnotations, workspacePod.Annotations)
}

func TestReadWriteSharedFilesystems(t *testing.T) {
	require.Nil(t, ReadWriteSharedFilesystems(nil))

	secondShared := "organizations/o/users/u/filesystems/shared-2"
	overQuotaShared := "organizations/o/users/u/filesystems/shared-over"
	workspace := &pb.Workspace{
		Name: testWorkspaceName,
		Mounts: []*pb.Mount{
			{Filesystem: repoFilesystem, Path: "/workspace", Mode: pb.Mount_MODE_READ_WRITE},
			{Filesystem: sharedFilesystem, Path: "/shared/me", Mode: pb.Mount_MODE_READ_WRITE},
			{Filesystem: secondShared, Path: "/shared/ro", Mode: pb.Mount_MODE_READ_ONLY},
			{Filesystem: overQuotaShared, Path: "/shared/over", Mode: pb.Mount_MODE_READ_WRITE},
		},
	}
	filesystemNameToFilesystem := map[string]*pb.Filesystem{
		repoFilesystem:   {Name: repoFilesystem, Kind: pb.Filesystem_KIND_LOCAL},
		sharedFilesystem: {Name: sharedFilesystem, Kind: pb.Filesystem_KIND_SHARED, QuotaBytes: 1000, UsedBytes: 500},
		secondShared:     {Name: secondShared, Kind: pb.Filesystem_KIND_SHARED},
		overQuotaShared:  {Name: overQuotaShared, Kind: pb.Filesystem_KIND_SHARED, QuotaBytes: 100, UsedBytes: 200},
	}
	config := testConfig()
	config.CacheMounts = []CacheMount{{Name: "gomodcache", Path: "/go/pkg/mod"}}
	config.CacheMountOrganizations = []string{"organizations/o"}

	workspacePod, err := Spec(config, workspace, filesystemNameToFilesystem)
	require.NoError(t, err)
	require.Equal(t, []string{sharedFilesystem}, ReadWriteSharedFilesystems(workspacePod))

	// A CSI volume with nil ReadOnly and readOnly attribute "true" is treated as read-only;
	// nil ReadOnly without readOnly="true" is treated as read-write.
	workspacePod.Spec.Volumes = append(workspacePod.Spec.Volumes,
		corev1.Volume{
			Name: "mount-nil-ro-attr",
			VolumeSource: corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{
				Driver:           csiDriver,
				VolumeAttributes: map[string]string{"kind": "shared", "readOnly": "true", "filesystem": "organizations/o/users/u/filesystems/attr-ro"},
			}},
		},
		corev1.Volume{
			Name: "mount-nil-rw",
			VolumeSource: corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{
				Driver:           csiDriver,
				VolumeAttributes: map[string]string{"kind": "shared", "filesystem": secondShared},
			}},
		},
	)
	require.Equal(t, []string{sharedFilesystem, secondShared}, ReadWriteSharedFilesystems(workspacePod))
}
