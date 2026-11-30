// Deploy detects what changed since each deployed tag, pushes service images, applies EKS clusters
// with their services' images pinned by digest, and records what is live, from a repository's
// malonaz.deploy.v1.DeployConfig.
package main

import (
	"context"
	"log/slog"
	"os"
	"strings"

	"github.com/malonaz/core/go/flags"
	"github.com/malonaz/core/tools/deploy/config"
	"github.com/malonaz/core/tools/deploy/pipeline"
	"github.com/malonaz/core/tools/deploy/runner"
)

var log = slog.Default().With("package", "main")

var opts struct {
	Config string `long:"config" description:"The DeployConfig yaml." required:"true"`

	Validate        validateCommand        `command:"validate" description:"Validate the config."`
	Changes         changesCommand         `command:"changes" description:"Write what a branch deploys to $GITHUB_OUTPUT."`
	Image           imageCommand           `command:"image" description:"Push a service's image and tag it <name>-<sha>."`
	Apply           applyCommand           `command:"apply" description:"Apply a cluster's environment at a commit."`
	Record          recordCommand          `command:"record" description:"Move the deployed tags of an applied cluster and its services."`
	CheckSuperseded checkSupersededCommand `command:"check-superseded" description:"Fail if a newer commit is already deployed."`
}

func main() {
	// Without the program name, which go-flags would take for the command.
	if err := flags.ParseArgs(&opts, os.Args[1:]); err != nil {
		os.Exit(1)
	}
}

// newDeployer returns the Deployer of --config.
func newDeployer(ctx context.Context) (*pipeline.Deployer, error) {
	configuration, err := config.Load(opts.Config)
	if err != nil {
		return nil, err
	}
	registry, err := pipeline.NewECR(ctx, config.Region(configuration), config.RepositoryName(configuration))
	if err != nil {
		return nil, err
	}
	return pipeline.New(configuration, runner.Exec{}, registry), nil
}

// list splits a comma or space separated list.
func list(values []string) []string {
	var items []string
	for _, value := range values {
		items = append(items, strings.FieldsFunc(value, func(r rune) bool { return r == ',' || r == ' ' })...)
	}
	return items
}

type validateCommand struct{}

func (c *validateCommand) Execute([]string) error {
	_, err := config.Load(opts.Config)
	return err
}

type changesCommand struct {
	Branch string   `long:"branch" description:"The branch deploying." required:"true"`
	Force  []string `long:"force" description:"Services deployed whatever changed, comma or space separated."`
	Output string   `long:"output" env:"GITHUB_OUTPUT" description:"The file the outputs are appended to. Defaults to stdout."`
}

func (c *changesCommand) Execute([]string) error {
	ctx := context.Background()
	deployer, err := newDeployer(ctx)
	if err != nil {
		return err
	}
	outputs, err := deployer.Changes(ctx, c.Branch, list(c.Force))
	if err != nil {
		return err
	}
	return pipeline.WriteOutputs(c.Output, outputs)
}

type imageCommand struct {
	Service string `long:"service" description:"The service." required:"true"`
	SHA     string `long:"sha" description:"The commit the image is built at." required:"true"`
}

func (c *imageCommand) Execute([]string) error {
	ctx := context.Background()
	deployer, err := newDeployer(ctx)
	if err != nil {
		return err
	}
	return deployer.Image(ctx, c.Service, c.SHA)
}

type applyCommand struct {
	Cluster     string `long:"cluster" description:"The cluster." required:"true"`
	Environment string `long:"env" description:"The cluster's environment." required:"true"`
	SHA         string `long:"sha" description:"The commit deployed." required:"true"`
	DryRun      bool   `long:"dry-run" description:"Print the pinned manifests and apply them with --dry-run=server."`
}

func (c *applyCommand) Execute([]string) error {
	ctx := context.Background()
	deployer, err := newDeployer(ctx)
	if err != nil {
		return err
	}
	applyRequest := pipeline.ApplyRequest{Cluster: c.Cluster, Environment: c.Environment, SHA: c.SHA, DryRun: c.DryRun}
	return deployer.Apply(ctx, applyRequest)
}

type recordCommand struct {
	Cluster     string   `long:"cluster" description:"The cluster." required:"true"`
	Environment string   `long:"env" description:"The cluster's environment." required:"true"`
	SHA         string   `long:"sha" description:"The commit deployed." required:"true"`
	Services    []string `long:"services" description:"The services the deploy rolled, comma or space separated."`
}

func (c *recordCommand) Execute([]string) error {
	ctx := context.Background()
	deployer, err := newDeployer(ctx)
	if err != nil {
		return err
	}
	recordRequest := pipeline.RecordRequest{Cluster: c.Cluster, Environment: c.Environment, SHA: c.SHA, Services: list(c.Services)}
	if err := deployer.Record(ctx, recordRequest); err != nil {
		return err
	}
	log.InfoContext(ctx, "recorded", "cluster", c.Cluster, "environment", c.Environment, "sha", c.SHA, "services", recordRequest.Services)
	return nil
}

type checkSupersededCommand struct {
	Cluster     string `long:"cluster" description:"The cluster." required:"true"`
	Environment string `long:"env" description:"The cluster's environment." required:"true"`
	SHA         string `long:"sha" description:"The commit about to deploy." required:"true"`
}

func (c *checkSupersededCommand) Execute([]string) error {
	ctx := context.Background()
	deployer, err := newDeployer(ctx)
	if err != nil {
		return err
	}
	return deployer.CheckSuperseded(ctx, c.Cluster, c.Environment, c.SHA)
}
