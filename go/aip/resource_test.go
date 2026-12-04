package aip

import (
	"testing"

	"github.com/stretchr/testify/require"
	annotationspb "google.golang.org/genproto/googleapis/api/annotations"
)

func TestParseResourceMultiPatternSingleton(t *testing.T) {
	t.Run("Valid", func(t *testing.T) {
		descriptor := &annotationspb.ResourceDescriptor{
			Type: "agent.ai.malonaz.com/SpendLimit",
			Pattern: []string{
				"organizations/{organization}/spendLimit",
				"organizations/{organization}/users/{user}/spendLimit",
			},
			Singular: "spendLimit",
			Plural:   "spendLimits",
		}
		parsed, err := ParseResource(descriptor)
		require.NoError(t, err)
		require.Equal(t, &ParsedResource{
			Desc:             descriptor,
			Type:             "agent.ai.malonaz.com/SpendLimit",
			Pattern:          "organizations/{organization}/spendLimit",
			Patterns:         descriptor.Pattern,
			Singular:         "spendLimit",
			Plural:           "spendLimits",
			Singleton:        true,
			HasParent:        true,
			PatternVariables: []string{"organization", "user"},
		}, parsed)
	})

	t.Run("MixedSingletonAndCollectionRejected", func(t *testing.T) {
		descriptor := &annotationspb.ResourceDescriptor{
			Type: "agent.ai.malonaz.com/SpendLimit",
			Pattern: []string{
				"organizations/{organization}/spendLimit",
				"organizations/{organization}/spendLimits/{spend_limit}",
			},
			Singular: "spendLimit",
			Plural:   "spendLimits",
		}
		_, err := ParseResource(descriptor)
		require.ErrorContains(t, err, "mixes singleton and collection patterns")
	})
}
