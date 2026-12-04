package postgres

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.einride.tech/aip/filtering"
)

func TestBuildJSONBTypedExpr_Double(t *testing.T) {
	got := buildJSONBTypedExpr("metadata", []string{"summary", "total"}, filtering.TypeFloat)
	require.Equal(t, rawSQL("(COALESCE(metadata->'summary'->'total'->>'value', metadata->'summary'->>'total'))::double precision"), got)
}
