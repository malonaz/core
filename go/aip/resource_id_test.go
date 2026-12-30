package aip

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/malonaz/core/go/uuid"
)

func TestResourceIDCreateTime(t *testing.T) {
	before := time.Now().Truncate(time.Millisecond)
	for _, resourceID := range []string{NewSystemGeneratedResourceID(), NewSystemGeneratedBase32ResourceID()} {
		createTime, ok := ResourceIDCreateTime(resourceID)
		require.True(t, ok, resourceID)
		require.WithinRange(t, createTime, before, time.Now(), resourceID)
	}
	for _, resourceID := range []string{
		"", "42", "my-book",
		NewDeterministicBase32ResourceID(uuid.MustNewV7(), "book"),
		uuid.NewV5(uuid.MustNewV7(), "book").String(),
		NewSystemGeneratedBase32ResourceID() + "aa",
	} {
		_, ok := ResourceIDCreateTime(resourceID)
		require.False(t, ok, resourceID)
	}
}
