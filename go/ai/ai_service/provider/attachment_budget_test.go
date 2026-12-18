package provider

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAttachmentBudget(t *testing.T) {
	type result struct {
		Fits      []bool
		Exhausted bool
		Err       string
	}
	for _, testCase := range []struct {
		name     string
		sizes    []int
		expected result
	}{
		{
			name:     "all fit",
			sizes:    []int{1 << 20, 1 << 20},
			expected: result{Fits: []bool{true, true}},
		},
		{
			name:  "older attachments dropped once one does not fit",
			sizes: []int{1 << 20, 2 << 20, 1},
			expected: result{
				Fits:      []bool{true, false, false},
				Exhausted: true,
				Err:       "this message's attachments exceed the 2 MiB a message may carry; send fewer or smaller files",
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			budget := NewAttachmentBudget(2 << 20)
			var actual result
			for _, size := range testCase.sizes {
				actual.Fits = append(actual.Fits, budget.Spend(size))
			}
			actual.Exhausted = budget.Exhausted()
			if err := budget.CheckNewestMessage(); err != nil {
				actual.Err = err.Error()
			}
			require.Equal(t, testCase.expected, actual)
		})
	}
}
