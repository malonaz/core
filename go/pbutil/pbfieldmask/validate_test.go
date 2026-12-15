package pbfieldmask

import (
	"testing"

	"github.com/stretchr/testify/require"

	pb "github.com/malonaz/core/genproto/test/library/v1"
)

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		paths   []string
		wantErr bool
	}{
		{"valid single", []string{"name"}, false},
		{"valid enum", []string{"genre"}, false},
		{"valid nested", []string{"metadata.capacity"}, false},
		{"valid multiple", []string{"name", "display_name", "genre"}, false},
		{"valid map", []string{"labels"}, false},
		{"valid map key", []string{"labels.my_key"}, false},
		{"valid map backtick key", []string{"labels.`my key`"}, false},
		{"valid map backtick key with dots", []string{"labels.`my.dotted.key`"}, false},
		{"valid map message value subfield", []string{"metadata.author_to_note.`a.b`.content"}, false},
		{"valid wildcard", []string{"*"}, false},
		{"valid repeated element subfield", []string{"metadata.notes.*.content"}, false},
		{"valid repeated wildcard", []string{"metadata.notes.*"}, false},
		{"invalid wildcard after scalar", []string{"metadata.capacity.*"}, true},
		{"invalid wildcard after singular message", []string{"metadata.*.capacity"}, true},
		{"invalid leading wildcard", []string{"*.name"}, true},
		{"invalid double wildcard", []string{"metadata.notes.*.*"}, true},
		{"invalid wildcard over map values", []string{"metadata.author_to_note.*.content"}, true},
		{"invalid field", []string{"nonexistent"}, true},
		{"invalid nested", []string{"metadata.nonexistent"}, true},
		{"invalid deep", []string{"metadata.capacity.foo"}, true},
		{"wildcard with others", []string{"*", "name"}, true},
		{"invalid map value subfield on string map", []string{"labels.my_key.foo"}, true},
		{"invalid backticked top-level field", []string{"`display_name`"}, true},
		{"invalid backticked map field", []string{"`labels`.my_key"}, true},
		{"invalid backticked nested field", []string{"metadata.`capacity`"}, true},
		{"invalid backticked map value subfield", []string{"metadata.author_to_note.`a.b`.`content`"}, true},
		{"invalid trailing dot", []string{"display_name."}, true},
		{"invalid leading dot", []string{".display_name"}, true},
		{"invalid empty segment", []string{"metadata..capacity"}, true},
		{"invalid empty path", []string{""}, true},
		{"invalid unclosed backtick", []string{"labels.`my key"}, true},
		{"invalid trailing dot after backtick", []string{"labels.`my key`."}, true},
		{"invalid text after backtick", []string{"labels.`my key`extra"}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := FromPaths(tc.paths...).Validate(&pb.Shelf{})
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
