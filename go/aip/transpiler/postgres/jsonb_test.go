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

func TestBuildJSONBPath_Quotes(t *testing.T) {
	path := []string{"owner's", "it's"}
	require.Equal(t, "labels->'owner''s'->>'it''s'", buildJSONBTextPath("labels", path))
	require.Equal(t, "labels->'owner''s'->'it''s'", buildJSONBObjectPath("labels", path))
}
