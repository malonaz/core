package workspace_service

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/chromedp/cdproto/accessibility"
	"github.com/chromedp/cdproto/cdp"
)

const (
	defaultSnapshotMaxBytes = 32768
	maxSnapshotMaxBytes     = 65536
	maxSnapshotNodeTextLen  = 500
)

var wrapperRoleSet = map[string]struct{}{
	"generic":              {},
	"none":                 {},
	"presentation":         {},
	"LayoutTable":          {},
	"LayoutTableRow":       {},
	"LayoutTableCell":      {},
	"LineBreak":            {},
	"IframePresentational": {},
}

type formattedSnapshot struct {
	text                     string
	nodeCount                int32
	truncated                bool
	elementIDToBackendNodeID map[string]cdp.BackendNodeID
}

// formatAccessibilitySnapshot turns CDP's flat accessibility tree into a compact
// indented text representation with deterministic `[e1]`, `[e2]`, ... element IDs.
func formatAccessibilitySnapshot(nodes []*accessibility.Node, maxBytes int) formattedSnapshot {
	if maxBytes <= 0 {
		maxBytes = defaultSnapshotMaxBytes
	}
	result := formattedSnapshot{
		elementIDToBackendNodeID: map[string]cdp.BackendNodeID{},
	}
	if len(nodes) == 0 {
		return result
	}

	nodeIDToNode := make(map[accessibility.NodeID]*accessibility.Node, len(nodes))
	for _, node := range nodes {
		if node != nil {
			nodeIDToNode[node.NodeID] = node
		}
	}

	var roots []*accessibility.Node
	for _, node := range nodes {
		if node == nil {
			continue
		}
		if node.ParentID == "" {
			roots = append(roots, node)
		} else if _, ok := nodeIDToNode[node.ParentID]; !ok {
			roots = append(roots, node)
		}
	}
	if len(roots) == 0 && nodes[0] != nil {
		roots = []*accessibility.Node{nodes[0]}
	}

	var (
		builder           strings.Builder
		nextElementNumber int
		visitedNodeSet    = make(map[accessibility.NodeID]struct{}, len(nodes))
	)

	var visit func(node *accessibility.Node, depth int, parentName string)
	visit = func(node *accessibility.Node, depth int, parentName string) {
		if node == nil || result.truncated {
			return
		}
		if _, visited := visitedNodeSet[node.NodeID]; visited {
			return
		}
		visitedNodeSet[node.NodeID] = struct{}{}

		role := axValueString(node.Role)
		if role == "InlineTextBox" {
			return
		}

		// Ignored wrappers frequently contain visible interactive descendants in Chromium's AX tree.
		if node.Ignored || role == "" || role == "RootWebArea" {
			for _, childID := range node.ChildIDs {
				visit(nodeIDToNode[childID], depth, parentName)
			}
			return
		}

		name := truncateSnapshotText(strings.TrimSpace(axValueString(node.Name)))
		if role == "StaticText" && (name == "" || (parentName != "" && name == parentName)) {
			return
		}
		if _, isWrapper := wrapperRoleSet[role]; isWrapper && name == "" && len(collectSnapshotAttributes(node)) == 0 {
			for _, childID := range node.ChildIDs {
				visit(nodeIDToNode[childID], depth, parentName)
			}
			return
		}

		candidateNumber := 0
		if node.BackendDOMNodeID != 0 && role != "StaticText" {
			candidateNumber = nextElementNumber + 1
		}
		line, elementID := formatSnapshotLine(role, name, node, depth, candidateNumber)
		if !appendSnapshotLine(&builder, line, maxBytes) {
			result.truncated = true
			return
		}
		result.nodeCount++
		if elementID != "" {
			nextElementNumber++
			result.elementIDToBackendNodeID[elementID] = node.BackendDOMNodeID
		}

		childParentName := name
		if childParentName == "" {
			childParentName = parentName
		}
		for _, childID := range node.ChildIDs {
			visit(nodeIDToNode[childID], depth+1, childParentName)
		}
	}

	for _, root := range roots {
		visit(root, 0, "")
	}

	result.text = builder.String()
	return result
}

func formatSnapshotLine(role string, name string, node *accessibility.Node, depth int, elementNumber int) (string, string) {
	var line strings.Builder
	for range depth {
		line.WriteString("  ")
	}
	line.WriteString(role)
	if name != "" {
		line.WriteByte(' ')
		line.WriteString(strconv.Quote(name))
	}
	elementID := ""
	if elementNumber > 0 && node.BackendDOMNodeID != 0 {
		elementID = fmt.Sprintf("e%d", elementNumber)
		line.WriteString(" [")
		line.WriteString(elementID)
		line.WriteByte(']')
	}
	if attributes := collectSnapshotAttributes(node); len(attributes) > 0 {
		line.WriteString(" (")
		line.WriteString(strings.Join(attributes, ", "))
		line.WriteByte(')')
	}
	return line.String(), elementID
}

func appendSnapshotLine(builder *strings.Builder, line string, maxBytes int) bool {
	needed := len(line)
	if builder.Len() > 0 {
		needed++
	}
	if builder.Len()+needed > maxBytes {
		return false
	}
	if builder.Len() > 0 {
		builder.WriteByte('\n')
	}
	builder.WriteString(line)
	return true
}

func collectSnapshotAttributes(node *accessibility.Node) []string {
	var attributes []string
	if value := truncateSnapshotText(strings.TrimSpace(axValueString(node.Value))); value != "" {
		attributes = append(attributes, "value="+strconv.Quote(value))
	}
	for _, property := range node.Properties {
		if property == nil || property.Value == nil {
			continue
		}
		rawValue := axValueString(property.Value)
		switch property.Name {
		case accessibility.PropertyNameLevel:
			if rawValue != "" && rawValue != "0" {
				attributes = append(attributes, "level="+rawValue)
			}
		case accessibility.PropertyNameChecked:
			if rawValue == "true" {
				attributes = append(attributes, "checked")
			} else if rawValue == "mixed" {
				attributes = append(attributes, "checked=mixed")
			}
		case accessibility.PropertyNameSelected:
			if rawValue == "true" {
				attributes = append(attributes, "selected")
			}
		case accessibility.PropertyNameDisabled:
			if rawValue == "true" {
				attributes = append(attributes, "disabled")
			}
		case accessibility.PropertyNameExpanded:
			if rawValue == "true" {
				attributes = append(attributes, "expanded")
			} else if rawValue == "false" {
				attributes = append(attributes, "collapsed")
			}
		case accessibility.PropertyNameFocused:
			if rawValue == "true" {
				attributes = append(attributes, "focused")
			}
		case accessibility.PropertyNameRequired:
			if rawValue == "true" {
				attributes = append(attributes, "required")
			}
		case accessibility.PropertyNameReadonly:
			if rawValue == "true" {
				attributes = append(attributes, "readonly")
			}
		case accessibility.PropertyNamePressed:
			if rawValue == "true" {
				attributes = append(attributes, "pressed")
			}
		case accessibility.PropertyNameURL:
			if trimmed := truncateSnapshotText(strings.TrimSpace(rawValue)); trimmed != "" {
				attributes = append(attributes, "url="+strconv.Quote(trimmed))
			}
		}
	}
	return attributes
}

func axValueString(value *accessibility.Value) string {
	if value == nil || len(value.Value) == 0 {
		return ""
	}
	var stringValue string
	if err := json.Unmarshal(value.Value, &stringValue); err == nil {
		return stringValue
	}
	var boolValue bool
	if err := json.Unmarshal(value.Value, &boolValue); err == nil {
		return strconv.FormatBool(boolValue)
	}
	var floatValue float64
	if err := json.Unmarshal(value.Value, &floatValue); err == nil {
		return strconv.FormatFloat(floatValue, 'f', -1, 64)
	}
	return string(value.Value)
}

func truncateSnapshotText(text string) string {
	text = strings.ReplaceAll(text, "\r\n", " ")
	text = strings.ReplaceAll(text, "\n", " ")
	runes := []rune(text)
	if len(runes) <= maxSnapshotNodeTextLen {
		return text
	}
	return string(runes[:maxSnapshotNodeTextLen]) + "..."
}
