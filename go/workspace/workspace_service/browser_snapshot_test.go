package workspace_service

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/chromedp/cdproto/accessibility"
	"github.com/chromedp/cdproto/cdp"
	"github.com/chromedp/cdproto/cdp/jsonv2"
	"github.com/stretchr/testify/require"
)

func axVal(value any) *accessibility.Value {
	encoded, _ := json.Marshal(value)
	return &accessibility.Value{Value: jsonv2.Value(encoded)}
}

func TestFormatAccessibilitySnapshot(t *testing.T) {
	nodes := []*accessibility.Node{
		{
			NodeID:   "root",
			Role:     axVal("RootWebArea"),
			Name:     axVal("Demo App"),
			ChildIDs: []accessibility.NodeID{"ignored-wrapper", "generic-wrapper", "main"},
		},
		{
			// Ignored wrapper whose non-ignored child must still be promoted.
			NodeID:   "ignored-wrapper",
			ParentID: "root",
			Ignored:  true,
			Role:     axVal("generic"),
			ChildIDs: []accessibility.NodeID{"heading-1"},
		},
		{
			NodeID:           "heading-1",
			ParentID:         "ignored-wrapper",
			Role:             axVal("heading"),
			Name:             axVal("Welcome"),
			BackendDOMNodeID: 101,
			Properties: []*accessibility.Property{
				{Name: accessibility.PropertyNameLevel, Value: axVal(1)},
			},
			ChildIDs: []accessibility.NodeID{"heading-text"},
		},
		{
			// Duplicate StaticText matching parent heading name must be pruned.
			NodeID:   "heading-text",
			ParentID: "heading-1",
			Role:     axVal("StaticText"),
			Name:     axVal("Welcome"),
			ChildIDs: []accessibility.NodeID{"inline-box"},
		},
		{
			NodeID:   "inline-box",
			ParentID: "heading-text",
			Role:     axVal("InlineTextBox"),
			Name:     axVal("Welcome"),
		},
		{
			// Empty generic wrapper must be pruned and its children promoted.
			NodeID:   "generic-wrapper",
			ParentID: "root",
			Role:     axVal("generic"),
			ChildIDs: []accessibility.NodeID{"empty-text", "paragraph-text"},
		},
		{
			NodeID:   "empty-text",
			ParentID: "generic-wrapper",
			Role:     axVal("StaticText"),
			Name:     axVal("   "),
		},
		{
			NodeID:   "paragraph-text",
			ParentID: "generic-wrapper",
			Role:     axVal("StaticText"),
			Name:     axVal("Status: ready"),
		},
		{
			NodeID:           "main",
			ParentID:         "root",
			Role:             axVal("main"),
			BackendDOMNodeID: 102,
			ChildIDs:         []accessibility.NodeID{"email-input", "remember-check", "submit-btn", "docs-link"},
		},
		{
			NodeID:           "email-input",
			ParentID:         "main",
			Role:             axVal("textbox"),
			Name:             axVal("Email"),
			Value:            axVal("alice@example.com"),
			BackendDOMNodeID: 201,
			Properties: []*accessibility.Property{
				{Name: accessibility.PropertyNameRequired, Value: axVal(true)},
				{Name: accessibility.PropertyNameFocused, Value: axVal(true)},
			},
		},
		{
			NodeID:           "remember-check",
			ParentID:         "main",
			Role:             axVal("checkbox"),
			Name:             axVal("Remember me"),
			BackendDOMNodeID: 202,
			Properties: []*accessibility.Property{
				{Name: accessibility.PropertyNameChecked, Value: axVal("true")},
			},
		},
		{
			NodeID:           "submit-btn",
			ParentID:         "main",
			Role:             axVal("button"),
			Name:             axVal("Sign in"),
			BackendDOMNodeID: 203,
			Properties: []*accessibility.Property{
				{Name: accessibility.PropertyNameDisabled, Value: axVal(true)},
			},
			ChildIDs: []accessibility.NodeID{"submit-text"},
		},
		{
			NodeID:   "submit-text",
			ParentID: "submit-btn",
			Role:     axVal("StaticText"),
			Name:     axVal("Sign in"),
		},
		{
			NodeID:           "docs-link",
			ParentID:         "main",
			Role:             axVal("link"),
			Name:             axVal("Docs"),
			BackendDOMNodeID: 204,
			Properties: []*accessibility.Property{
				{Name: accessibility.PropertyNameURL, Value: axVal("https://example.com/docs")},
			},
		},
	}

	t.Run("full tree prunes wrappers and assigns deterministic element IDs", func(t *testing.T) {
		snapshot := formatAccessibilitySnapshot(nodes, defaultSnapshotMaxBytes)
		expected := formattedSnapshot{
			text: strings.Join([]string{
				`heading "Welcome" [e1] (level=1)`,
				`StaticText "Status: ready"`,
				`main [e2]`,
				`  textbox "Email" [e3] (value="alice@example.com", required, focused)`,
				`  checkbox "Remember me" [e4] (checked)`,
				`  button "Sign in" [e5] (disabled)`,
				`  link "Docs" [e6] (url="https://example.com/docs")`,
			}, "\n"),
			nodeCount: 7,
			truncated: false,
			elementIDToBackendNodeID: map[string]cdp.BackendNodeID{
				"e1": 101,
				"e2": 102,
				"e3": 201,
				"e4": 202,
				"e5": 203,
				"e6": 204,
			},
		}
		require.Equal(t, expected, snapshot)
	})

	t.Run("max_bytes truncates cleanly without recording unemitted element IDs", func(t *testing.T) {
		firstTwoLines := strings.Join([]string{
			`heading "Welcome" [e1] (level=1)`,
			`StaticText "Status: ready"`,
		}, "\n")
		snapshot := formatAccessibilitySnapshot(nodes, len(firstTwoLines)+2)
		expected := formattedSnapshot{
			text:      firstTwoLines,
			nodeCount: 2,
			truncated: true,
			elementIDToBackendNodeID: map[string]cdp.BackendNodeID{
				"e1": 101,
			},
		}
		require.Equal(t, expected, snapshot)
	})

	t.Run("empty tree", func(t *testing.T) {
		snapshot := formatAccessibilitySnapshot(nil, defaultSnapshotMaxBytes)
		require.Equal(t, formattedSnapshot{elementIDToBackendNodeID: map[string]cdp.BackendNodeID{}}, snapshot)
	})
}
