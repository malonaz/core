package ai

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTruncateRunes(t *testing.T) {
	require.Equal(t, "héll", TruncateRunes("héllo", 4))
	require.Equal(t, "héllo", TruncateRunes("héllo", 5))
	require.Equal(t, "", TruncateRunes("héllo", 0))
}
