package pipeline

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRun(t *testing.T) {
	var ran atomic.Int32
	succeed := func(name string) Step {
		return Task(name, func(context.Context) (string, error) {
			ran.Add(1)
			return name + " done", nil
		})
	}
	fail := Task("fail", func(context.Context) (string, error) {
		ran.Add(1)
		return "", errors.New("first line\nsecond line")
	})

	var output strings.Builder
	step := Parallel(Sequence(fail, succeed("skipped")), succeed("sibling"))
	err := step.run(context.Background(), &printer{writer: &output})

	require.ErrorIs(t, err, ErrFailed)
	require.EqualValues(t, 2, ran.Load(), "a failure stops its sequence, never its siblings")
	require.Contains(t, output.String(), "✓ sibling")
	require.Contains(t, output.String(), "sibling done")
	require.Contains(t, output.String(), "✗ fail")
	require.Contains(t, output.String(), "  │ first line\n  │ second line\n")
	require.NotContains(t, output.String(), "skipped")
}

func TestWarnTaskDoesNotFail(t *testing.T) {
	var output strings.Builder
	warn := WarnTask("advisory", func(context.Context) (string, error) {
		return "", errors.New("breaking change")
	})
	after := Task("after", func(context.Context) (string, error) {
		return "ok", nil
	})
	err := Sequence(warn, after).run(context.Background(), &printer{writer: &output})
	require.NoError(t, err)
	require.Contains(t, output.String(), "! advisory")
	require.Contains(t, output.String(), "  │ breaking change\n")
	require.Contains(t, output.String(), "✓ after")
}
