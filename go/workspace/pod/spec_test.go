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
			},
			Spec: corev1.PodSpec{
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

	t.Run("local seeds", func(t *testing.T) {
		config := testConfig()
		config.LocalSeeds = []LocalSeed{
			{Name: "repos", Path: "/workspace"},
			// Shared mount at /shared/me never receives a seed.
			{Name: "ignored-shared", Path: "/shared/me"},
		}
		config.CacheMountOrganizations = []string{"organizations/o"}
		workspacePod, err := Spec(config, testWorkspace(), testFilesystemNameToFilesystem)
		require.NoError(t, err)

		require.Equal(t, "repos", workspacePod.Spec.Volumes[1].CSI.VolumeAttributes["seed"])
		require.NotContains(t, workspacePod.Spec.Volumes[2].CSI.VolumeAttributes, "seed")

		// Read-only LOCAL mounts are not seeded.
		readOnlyWorkspace := testWorkspace()
		readOnlyWorkspace.Mounts[0].Mode = pb.Mount_MODE_READ_ONLY
		readOnlyPod, err := Spec(config, readOnlyWorkspace, testFilesystemNameToFilesystem)
		require.NoError(t, err)
		require.NotContains(t, readOnlyPod.Spec.Volumes[1].CSI.VolumeAttributes, "seed")

		// Other organizations and empty allowlist receive no seed.
		otherOrgWorkspace := testWorkspace()
		otherOrgWorkspace.Name = "organizations/other/users/u/workspaces/w"
		otherOrgPod, err := Spec(config, otherOrgWorkspace, testFilesystemNameToFilesystem)
		require.NoError(t, err)
		require.NotContains(t, otherOrgPod.Spec.Volumes[1].CSI.VolumeAttributes, "seed")

		config.CacheMountOrganizations = nil
		noOrgPod, err := Spec(config, testWorkspace(), testFilesystemNameToFilesystem)
		require.NoError(t, err)
		require.NotContains(t, noOrgPod.Spec.Volumes[1].CSI.VolumeAttributes, "seed")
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
	config := testConfig()
	pod, err := Spec(config, testWorkspace(), testFilesystemNameToFilesystem)
	require.NoError(t, err)

	_, err = config.ClientOpts(pod)
	require.ErrorContains(t, err, "has no IP")

	clientOpts, err := config.ClientOpts(running(pod, time.Now()))
	require.NoError(t, err)
	require.Equal(t, &grpc.ClientOpts{Host: "10.0.0.7", Port: 9090, DisableTLS: true}, clientOpts)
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
