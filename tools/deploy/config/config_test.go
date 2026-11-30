package config

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	deploypb "github.com/malonaz/core/genproto/deploy/v1"
)

const testdata = "tools/deploy/testdata/"

func TestLoad(t *testing.T) {
	configuration, err := Load(testdata + "deploy.yaml")
	require.NoError(t, err)
	require.Equal(t, "us-west-2", Region(configuration))
	require.Equal(t, "app", RepositoryName(configuration))

	cluster, err := Cluster(configuration, "main")
	require.NoError(t, err)
	environment, ok := EnvironmentOfBranch(cluster, "production")
	require.True(t, ok)
	require.Equal(t, "production", environment)
	var names []string
	for _, service := range Services(configuration, "main", "staging") {
		names = append(names, service.GetName())
	}
	require.Equal(t, []string{"server", "web"}, names)
	require.Equal(t, "//infra/k8s:cluster_staging", Manifests(cluster.GetApplysets()[0], "staging"))
}

func TestValidate(t *testing.T) {
	valid, err := Load(testdata + "deploy.yaml")
	require.NoError(t, err)

	for name, test := range map[string]struct {
		mutate func(*deploypb.DeployConfig)
		err    string
	}{
		"duplicate cluster": {
			mutate: func(c *deploypb.DeployConfig) { c.Clusters = append(c.Clusters, c.Clusters[0]) },
			err:    "cluster main: declared twice",
		},
		"duplicate branch": {
			mutate: func(c *deploypb.DeployConfig) { c.Clusters[0].Environments["production"].Branch = "master" },
			err:    "cluster main: two environments deploy from branch master",
		},
		"duplicate service": {
			mutate: func(c *deploypb.DeployConfig) { c.Services = append(c.Services, c.Services[0]) },
			err:    "service server: declared twice",
		},
		"unknown cluster": {
			mutate: func(c *deploypb.DeployConfig) { c.Services[0].Cluster = "missing" },
			err:    "service server: unknown cluster missing",
		},
		"unknown environment": {
			mutate: func(c *deploypb.DeployConfig) { c.Services[3].Environments = []string{"production"} },
			err:    "service manager: cluster workers has no environment production",
		},
		"no workload": {
			mutate: func(c *deploypb.DeployConfig) { c.Services[0].Workloads = nil },
			err:    "service server: neither workloads nor env_pins run its image",
		},
		"bad regex": {
			mutate: func(c *deploypb.DeployConfig) { c.Services[0].Change.Targets = "(" },
			err:    "service server: targets: error parsing regexp: missing closing ): `(`",
		},
		"unit shadows an output": {
			mutate: func(c *deploypb.DeployConfig) { c.Units[0].Name = "main_eks" },
			err:    "unit main_eks: its output is taken",
		},
	} {
		t.Run(name, func(t *testing.T) {
			configuration := proto.Clone(valid).(*deploypb.DeployConfig)
			test.mutate(configuration)
			require.EqualError(t, Validate(configuration), test.err)
		})
	}
}
