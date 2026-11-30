package pipeline

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ecr"
	ecrtypes "github.com/aws/aws-sdk-go-v2/service/ecr/types"
)

// Registry looks up the images pushed to the config's repository.
type Registry interface {
	// Digest returns the digest of the image tagged tag, and false if there is none.
	Digest(ctx context.Context, tag string) (string, bool, error)
}

// ECR is the Registry of an ECR repository.
type ECR struct {
	client     *ecr.Client
	repository string
}

// NewECR returns the Registry of the ECR repository in the region.
func NewECR(ctx context.Context, region, repository string) (*ECR, error) {
	awsConfig, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
	if err != nil {
		return nil, fmt.Errorf("loading AWS config: %w", err)
	}
	return &ECR{client: ecr.NewFromConfig(awsConfig), repository: repository}, nil
}

// Digest implements Registry.
func (e *ECR) Digest(ctx context.Context, tag string) (string, bool, error) {
	describeImagesInput := &ecr.DescribeImagesInput{
		RepositoryName: aws.String(e.repository),
		ImageIds:       []ecrtypes.ImageIdentifier{{ImageTag: aws.String(tag)}},
	}
	describeImagesOutput, err := e.client.DescribeImages(ctx, describeImagesInput)
	if err != nil {
		if _, ok := errors.AsType[*ecrtypes.ImageNotFoundException](err); ok {
			return "", false, nil
		}
		return "", false, fmt.Errorf("describing image %s: %w", tag, err)
	}
	if len(describeImagesOutput.ImageDetails) == 0 {
		return "", false, nil
	}
	return aws.ToString(describeImagesOutput.ImageDetails[0].ImageDigest), true, nil
}
