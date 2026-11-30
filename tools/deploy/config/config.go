// Package config loads a DeployConfig and checks what protovalidate cannot: how its clusters,
// services and units refer to each other.
package config

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	deploypb "github.com/malonaz/core/genproto/deploy/v1"
	"github.com/malonaz/core/tools/onyx/manifest"
)

// defaultTimeout is a rollout's when its Workload sets none.
const defaultTimeout = 5 * time.Minute

// Load reads a YAML DeployConfig and validates it.
func Load(filename string) (*deploypb.DeployConfig, error) {
	configuration := &deploypb.DeployConfig{}
	if err := manifest.Load(filename, configuration); err != nil {
		return nil, err
	}
	if err := Validate(configuration); err != nil {
		return nil, fmt.Errorf("%s: %w", filename, err)
	}
	return configuration, nil
}

// Validate checks the references between the config's clusters, services and units.
func Validate(configuration *deploypb.DeployConfig) error {
	clusterNameToCluster := map[string]*deploypb.Cluster{}
	// Every `deploy changes` output, so a unit cannot shadow a cluster's.
	outputSet := map[string]struct{}{"matrix": {}}
	for _, cluster := range configuration.GetClusters() {
		if _, ok := clusterNameToCluster[cluster.GetName()]; ok {
			return fmt.Errorf("cluster %s: declared twice", cluster.GetName())
		}
		clusterNameToCluster[cluster.GetName()] = cluster
		outputSet[cluster.GetName()+"_services"] = struct{}{}
		outputSet[cluster.GetName()+"_eks"] = struct{}{}
		branchSet := map[string]struct{}{}
		for _, environment := range cluster.GetEnvironments() {
			if _, ok := branchSet[environment.GetBranch()]; ok {
				return fmt.Errorf("cluster %s: two environments deploy from branch %s", cluster.GetName(), environment.GetBranch())
			}
			branchSet[environment.GetBranch()] = struct{}{}
		}
		applySetNameSet := map[string]struct{}{}
		for _, applySet := range cluster.GetApplysets() {
			if _, ok := applySetNameSet[applySet.GetName()]; ok {
				return fmt.Errorf("cluster %s: applyset %s declared twice", cluster.GetName(), applySet.GetName())
			}
			applySetNameSet[applySet.GetName()] = struct{}{}
		}
		if err := validateChange(cluster.GetChange()); err != nil {
			return fmt.Errorf("cluster %s: %w", cluster.GetName(), err)
		}
	}

	serviceNameSet := map[string]struct{}{}
	for _, service := range configuration.GetServices() {
		if _, ok := serviceNameSet[service.GetName()]; ok {
			return fmt.Errorf("service %s: declared twice", service.GetName())
		}
		serviceNameSet[service.GetName()] = struct{}{}
		cluster, ok := clusterNameToCluster[service.GetCluster()]
		if !ok {
			return fmt.Errorf("service %s: unknown cluster %s", service.GetName(), service.GetCluster())
		}
		for _, environment := range service.GetEnvironments() {
			if _, ok := cluster.GetEnvironments()[environment]; !ok {
				return fmt.Errorf("service %s: cluster %s has no environment %s", service.GetName(), cluster.GetName(), environment)
			}
		}
		if len(service.GetWorkloads()) == 0 && len(service.GetEnvPins()) == 0 {
			return fmt.Errorf("service %s: neither workloads nor env_pins run its image", service.GetName())
		}
		if err := validateChange(service.GetChange()); err != nil {
			return fmt.Errorf("service %s: %w", service.GetName(), err)
		}
	}

	for _, unit := range configuration.GetUnits() {
		if _, ok := outputSet[unit.GetName()]; ok {
			return fmt.Errorf("unit %s: its output is taken", unit.GetName())
		}
		outputSet[unit.GetName()] = struct{}{}
		if err := validateChange(unit.GetChange()); err != nil {
			return fmt.Errorf("unit %s: %w", unit.GetName(), err)
		}
	}
	return nil
}

func validateChange(change *deploypb.Change) error {
	if change.GetTargets() == "" {
		return nil
	}
	if _, err := regexp.Compile(change.GetTargets()); err != nil {
		return fmt.Errorf("targets: %w", err)
	}
	return nil
}

// Cluster returns the named cluster.
func Cluster(configuration *deploypb.DeployConfig, name string) (*deploypb.Cluster, error) {
	for _, cluster := range configuration.GetClusters() {
		if cluster.GetName() == name {
			return cluster, nil
		}
	}
	return nil, fmt.Errorf("unknown cluster %s", name)
}

// Environment returns the cluster's named environment.
func Environment(cluster *deploypb.Cluster, name string) (*deploypb.Environment, error) {
	environment, ok := cluster.GetEnvironments()[name]
	if !ok {
		return nil, fmt.Errorf("cluster %s has no environment %s", cluster.GetName(), name)
	}
	return environment, nil
}

// EnvironmentOfBranch returns the name of the cluster's environment the branch deploys, if any.
func EnvironmentOfBranch(cluster *deploypb.Cluster, branch string) (string, bool) {
	for name, environment := range cluster.GetEnvironments() {
		if environment.GetBranch() == branch {
			return name, true
		}
	}
	return "", false
}

// Services returns the services the cluster runs in the environment, in config order.
func Services(configuration *deploypb.DeployConfig, cluster, environment string) []*deploypb.Service {
	var services []*deploypb.Service
	for _, service := range configuration.GetServices() {
		if service.GetCluster() != cluster {
			continue
		}
		for _, serviceEnvironment := range service.GetEnvironments() {
			if serviceEnvironment == environment {
				services = append(services, service)
				break
			}
		}
	}
	return services
}

// Service returns the named service.
func Service(configuration *deploypb.DeployConfig, name string) (*deploypb.Service, error) {
	for _, service := range configuration.GetServices() {
		if service.GetName() == name {
			return service, nil
		}
	}
	return nil, fmt.Errorf("unknown service %s", name)
}

// Region returns the AWS region of the config's ECR repository.
func Region(configuration *deploypb.DeployConfig) string {
	// <account>.dkr.ecr.<region>.amazonaws.com/<name>, as validated.
	host, _, _ := strings.Cut(configuration.GetRepository(), "/")
	return strings.Split(host, ".")[3]
}

// RepositoryName returns the ECR repository's name, without its registry.
func RepositoryName(configuration *deploypb.DeployConfig) string {
	_, name, _ := strings.Cut(configuration.GetRepository(), "/")
	return name
}

// Manifests returns the applyset's manifests label in the environment.
func Manifests(applySet *deploypb.ApplySet, environment string) string {
	return strings.ReplaceAll(applySet.GetManifests(), "{env}", environment)
}

// Timeout returns how long the workload's rollout may take.
func Timeout(workload *deploypb.Workload) time.Duration {
	if workload.GetTimeout() == nil {
		return defaultTimeout
	}
	return workload.GetTimeout().AsDuration()
}
