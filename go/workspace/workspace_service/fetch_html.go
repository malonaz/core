package workspace_service

import (
	"fmt"
	"strings"
	"unicode"

	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"
)

const (
	minPrimaryRootChars = 40
	thinContentMinChars = 200
	thinContentMinWords = 30
)

type extractedHTML struct {
	title    string
	markdown string
	outline  []string
}

var skippedTagSet = map[atom.Atom]bool{
	atom.Script:   true,
	atom.Style:    true,
	atom.Noscript: true,
	atom.Svg:      true,
	atom.Template: true,
	atom.Iframe:   true,
	atom.Head:     true,
}

var boilerplateTagSet = map[atom.Atom]bool{
	atom.Nav:    true,
	atom.Footer: true,
	atom.Aside:  true,
}

func extractHTMLToMarkdown(rawHTML string) (extractedHTML, error) {
	document, err := html.Parse(strings.NewReader(rawHTML))
	if err != nil {
		return extractedHTML{}, fmt.Errorf("parsing html: %w", err)
	}

	title := extractDocumentTitle(document)
	contentRoot, skipBoilerplate := selectContentRoot(document)

	renderer := &markdownRenderer{
		skipBoilerplate: skipBoilerplate,
	}
	renderer.renderChildren(contentRoot)

	return extractedHTML{
		title:    title,
		markdown: normalizeMarkdown(renderer.builder.String()),
		outline:  renderer.outline,
	}, nil
}

func extractDocumentTitle(root *html.Node) string {
	var title string
	var walk func(node *html.Node)
	walk = func(node *html.Node) {
		if title != "" {
			return
		}
		if node.Type == html.ElementNode && node.DataAtom == atom.Title {
			title = collapseWhitespace(collectPlainText(node))
			return
		}
		for child := node.FirstChild; child != nil; child = child.NextSibling {
			walk(child)
		}
	}
	walk(root)
	return title
}

func selectContentRoot(document *html.Node) (*html.Node, bool) {
	var bodyNode *html.Node
	var mainNode *html.Node
	var articleNodes []*html.Node

	var walk func(node *html.Node)
	walk = func(node *html.Node) {
		if node.Type == html.ElementNode {
			if skippedTagSet[node.DataAtom] {
				return
			}
			switch node.DataAtom {
			case atom.Body:
				if bodyNode == nil {
					bodyNode = node
				}
			case atom.Main:
				if mainNode == nil {
					mainNode = node
				}
			case atom.Article:
				articleNodes = append(articleNodes, node)
			}
		}
		for child := node.FirstChild; child != nil; child = child.NextSibling {
			walk(child)
		}
	}
	walk(document)

	if mainNode != nil && meaningfulTextLength(mainNode) >= minPrimaryRootChars {
		return mainNode, false
	}
	if len(articleNodes) == 1 && meaningfulTextLength(articleNodes[0]) >= minPrimaryRootChars {
		return articleNodes[0], false
	}
	if bodyNode != nil {
		return bodyNode, true
	}
	return document, true
}

func meaningfulTextLength(node *html.Node) int {
	count := 0
	var walk func(current *html.Node)
	walk = func(current *html.Node) {
		if current.Type == html.ElementNode && skippedTagSet[current.DataAtom] {
			return
		}
		if current.Type == html.TextNode {
			for _, character := range current.Data {
				if !unicode.IsSpace(character) {
					count++
				}
			}
			return
		}
		for child := current.FirstChild; child != nil; child = child.NextSibling {
			walk(child)
		}
	}
	walk(node)
	return count
}

type markdownRenderer struct {
	builder         strings.Builder
	outline         []string
	skipBoilerplate bool
}

func (r *markdownRenderer) renderChildren(parent *html.Node) {
	for child := parent.FirstChild; child != nil; child = child.NextSibling {
		r.renderNode(child)
	}
}

func (r *markdownRenderer) renderNode(node *html.Node) {
	switch node.Type {
	case html.TextNode:
		r.writeInlineText(node.Data)
		return
	case html.DocumentNode:
		r.renderChildren(node)
		return
	case html.ElementNode:
	default:
		return
	}

	if skippedTagSet[node.DataAtom] {
		return
	}
	if r.skipBoilerplate && boilerplateTagSet[node.DataAtom] {
		return
	}

	switch node.DataAtom {
	case atom.H1, atom.H2, atom.H3, atom.H4, atom.H5, atom.H6:
		r.renderHeading(node)
	case atom.P, atom.Div, atom.Section, atom.Header, atom.Figure, atom.Figcaption, atom.Dt, atom.Dd, atom.Address, atom.Main, atom.Article:
		r.ensureBlockBreak()
		r.renderChildren(node)
		r.ensureBlockBreak()
	case atom.Br:
		r.builder.WriteByte('\n')
	case atom.Hr:
		r.ensureBlockBreak()
		r.builder.WriteString("---")
		r.ensureBlockBreak()
	case atom.Ul:
		r.ensureBlockBreak()
		r.renderList(node, false, 0)
		r.ensureBlockBreak()
	case atom.Ol:
		r.ensureBlockBreak()
		r.renderList(node, true, 0)
		r.ensureBlockBreak()
	case atom.Blockquote:
		r.renderBlockquote(node)
	case atom.Pre:
		r.renderCodeBlock(node)
	case atom.Code:
		r.renderInlineCode(node)
	case atom.A:
		r.renderLink(node)
	case atom.Strong, atom.B:
		r.renderWrappedInline(node, "**")
	case atom.Em, atom.I:
		r.renderWrappedInline(node, "*")
	case atom.Table:
		r.renderTable(node)
	default:
		r.renderChildren(node)
	}
}

func (r *markdownRenderer) renderHeading(node *html.Node) {
	level := headingLevel(node.DataAtom)
	text := collapseWhitespace(r.renderInlineSubtree(node))
	if text == "" {
		return
	}
	headingLine := strings.Repeat("#", level) + " " + text
	r.outline = append(r.outline, headingLine)
	r.ensureBlockBreak()
	r.builder.WriteString(headingLine)
	r.ensureBlockBreak()
}

func headingLevel(tag atom.Atom) int {
	switch tag {
	case atom.H1:
		return 1
	case atom.H2:
		return 2
	case atom.H3:
		return 3
	case atom.H4:
		return 4
	case atom.H5:
		return 5
	default:
		return 6
	}
}

func (r *markdownRenderer) renderList(listNode *html.Node, ordered bool, depth int) {
	itemIndex := 0
	indent := strings.Repeat("  ", depth)
	for child := listNode.FirstChild; child != nil; child = child.NextSibling {
		if child.Type != html.ElementNode || child.DataAtom != atom.Li {
			continue
		}
		itemIndex++
		marker := "- "
		if ordered {
			marker = fmt.Sprintf("%d. ", itemIndex)
		}

		// Render non-list content of the item first, then any nested lists indented below.
		itemRenderer := &markdownRenderer{skipBoilerplate: r.skipBoilerplate}
		var nestedLists []*html.Node
		for itemChild := child.FirstChild; itemChild != nil; itemChild = itemChild.NextSibling {
			if itemChild.Type == html.ElementNode && (itemChild.DataAtom == atom.Ul || itemChild.DataAtom == atom.Ol) {
				nestedLists = append(nestedLists, itemChild)
				continue
			}
			itemRenderer.renderNode(itemChild)
		}
		r.outline = append(r.outline, itemRenderer.outline...)

		itemText := strings.TrimSpace(collapseInlineLines(itemRenderer.builder.String()))
		if itemText != "" || len(nestedLists) > 0 {
			r.ensureLineBreak()
			r.builder.WriteString(indent)
			r.builder.WriteString(marker)
			r.builder.WriteString(itemText)
			r.builder.WriteByte('\n')
		}
		for _, nestedList := range nestedLists {
			r.renderList(nestedList, nestedList.DataAtom == atom.Ol, depth+1)
		}
	}
}

func (r *markdownRenderer) renderBlockquote(node *html.Node) {
	subRenderer := &markdownRenderer{skipBoilerplate: r.skipBoilerplate}
	subRenderer.renderChildren(node)
	r.outline = append(r.outline, subRenderer.outline...)

	quoted := strings.TrimSuffix(normalizeMarkdown(subRenderer.builder.String()), "\n")
	if quoted == "" {
		return
	}
	r.ensureBlockBreak()
	for index, line := range strings.Split(quoted, "\n") {
		if index > 0 {
			r.builder.WriteByte('\n')
		}
		if line == "" {
			r.builder.WriteByte('>')
		} else {
			r.builder.WriteString("> ")
			r.builder.WriteString(line)
		}
	}
	r.ensureBlockBreak()
}

func (r *markdownRenderer) renderCodeBlock(node *html.Node) {
	language := detectCodeLanguage(node)
	rawCode := collectPreformattedText(node)
	rawCode = strings.TrimPrefix(rawCode, "\n")
	rawCode = strings.TrimSuffix(rawCode, "\n")

	fence := "```"
	for strings.Contains(rawCode, fence) {
		fence += "`"
	}
	r.ensureBlockBreak()
	r.builder.WriteString(fence)
	r.builder.WriteString(language)
	r.builder.WriteByte('\n')
	r.builder.WriteString(rawCode)
	if rawCode != "" {
		r.builder.WriteByte('\n')
	}
	r.builder.WriteString(fence)
	r.ensureBlockBreak()
}

func detectCodeLanguage(preNode *html.Node) string {
	for child := preNode.FirstChild; child != nil; child = child.NextSibling {
		if child.Type == html.ElementNode && child.DataAtom == atom.Code {
			classValue := elementAttribute(child, "class")
			for _, token := range strings.Fields(classValue) {
				if language, ok := strings.CutPrefix(token, "language-"); ok && language != "" {
					return language
				}
				if language, ok := strings.CutPrefix(token, "lang-"); ok && language != "" {
					return language
				}
			}
		}
	}
	return ""
}

func (r *markdownRenderer) renderInlineCode(node *html.Node) {
	code := strings.TrimSpace(collectPlainText(node))
	if code == "" {
		return
	}
	if strings.Contains(code, "`") {
		r.builder.WriteString("`` ")
		r.builder.WriteString(code)
		r.builder.WriteString(" ``")
		return
	}
	r.builder.WriteByte('`')
	r.builder.WriteString(code)
	r.builder.WriteByte('`')
}

func (r *markdownRenderer) renderLink(node *html.Node) {
	href := strings.TrimSpace(elementAttribute(node, "href"))
	text := collapseWhitespace(r.renderInlineSubtree(node))
	if text == "" {
		return
	}
	lowerHref := strings.ToLower(href)
	if href == "" || href == "#" || strings.HasPrefix(lowerHref, "javascript:") {
		r.builder.WriteString(text)
		return
	}
	r.builder.WriteByte('[')
	r.builder.WriteString(text)
	r.builder.WriteString("](")
	r.builder.WriteString(href)
	r.builder.WriteByte(')')
}

func (r *markdownRenderer) renderWrappedInline(node *html.Node, delimiter string) {
	text := collapseWhitespace(r.renderInlineSubtree(node))
	if text == "" {
		return
	}
	r.builder.WriteString(delimiter)
	r.builder.WriteString(text)
	r.builder.WriteString(delimiter)
}

func (r *markdownRenderer) renderTable(tableNode *html.Node) {
	var rows [][]string
	maxColumns := 0

	var collectRows func(node *html.Node)
	collectRows = func(node *html.Node) {
		for child := node.FirstChild; child != nil; child = child.NextSibling {
			if child.Type != html.ElementNode {
				continue
			}
			switch child.DataAtom {
			case atom.Tr:
				var cells []string
				for cell := child.FirstChild; cell != nil; cell = cell.NextSibling {
					if cell.Type == html.ElementNode && (cell.DataAtom == atom.Th || cell.DataAtom == atom.Td) {
						cellText := collapseWhitespace(r.renderInlineSubtree(cell))
						cellText = strings.ReplaceAll(cellText, "|", `\|`)
						cells = append(cells, cellText)
					}
				}
				if len(cells) > 0 {
					rows = append(rows, cells)
					if len(cells) > maxColumns {
						maxColumns = len(cells)
					}
				}
			case atom.Thead, atom.Tbody, atom.Tfoot:
				collectRows(child)
			}
		}
	}
	collectRows(tableNode)

	if len(rows) == 0 || maxColumns == 0 {
		return
	}

	r.ensureBlockBreak()
	writeRow := func(cells []string) {
		r.builder.WriteByte('|')
		for columnIndex := range maxColumns {
			r.builder.WriteByte(' ')
			if columnIndex < len(cells) {
				r.builder.WriteString(cells[columnIndex])
			}
			r.builder.WriteString(" |")
		}
		r.builder.WriteByte('\n')
	}

	writeRow(rows[0])
	r.builder.WriteByte('|')
	for range maxColumns {
		r.builder.WriteString(" --- |")
	}
	r.builder.WriteByte('\n')
	for _, row := range rows[1:] {
		writeRow(row)
	}
	r.ensureBlockBreak()
}

func (r *markdownRenderer) renderInlineSubtree(parent *html.Node) string {
	subRenderer := &markdownRenderer{skipBoilerplate: r.skipBoilerplate}
	subRenderer.renderChildren(parent)
	return subRenderer.builder.String()
}

func (r *markdownRenderer) writeInlineText(text string) {
	collapsed := collapseInlineTextPreserveEdges(text)
	if collapsed == "" {
		return
	}
	if collapsed == " " {
		current := r.builder.String()
		if current == "" || strings.HasSuffix(current, " ") || strings.HasSuffix(current, "\n") {
			return
		}
		r.builder.WriteByte(' ')
		return
	}
	if strings.HasPrefix(collapsed, " ") {
		current := r.builder.String()
		if current == "" || strings.HasSuffix(current, " ") || strings.HasSuffix(current, "\n") {
			collapsed = collapsed[1:]
		}
	}
	r.builder.WriteString(collapsed)
}

func (r *markdownRenderer) ensureLineBreak() {
	current := r.builder.String()
	if current == "" || strings.HasSuffix(current, "\n") {
		return
	}
	r.builder.WriteByte('\n')
}

func (r *markdownRenderer) ensureBlockBreak() {
	current := r.builder.String()
	if current == "" || strings.HasSuffix(current, "\n\n") {
		return
	}
	if strings.HasSuffix(current, "\n") {
		r.builder.WriteByte('\n')
		return
	}
	r.builder.WriteString("\n\n")
}

func elementAttribute(node *html.Node, name string) string {
	for _, attribute := range node.Attr {
		if attribute.Key == name {
			return attribute.Val
		}
	}
	return ""
}

func collectPlainText(node *html.Node) string {
	var builder strings.Builder
	var walk func(current *html.Node)
	walk = func(current *html.Node) {
		if current.Type == html.ElementNode && skippedTagSet[current.DataAtom] {
			return
		}
		if current.Type == html.TextNode {
			builder.WriteString(current.Data)
			return
		}
		for child := current.FirstChild; child != nil; child = child.NextSibling {
			walk(child)
		}
	}
	walk(node)
	return builder.String()
}

func collectPreformattedText(node *html.Node) string {
	var builder strings.Builder
	var walk func(current *html.Node)
	walk = func(current *html.Node) {
		if current.Type == html.ElementNode && skippedTagSet[current.DataAtom] {
			return
		}
		if current.Type == html.TextNode {
			builder.WriteString(current.Data)
			return
		}
		if current.Type == html.ElementNode && current.DataAtom == atom.Br {
			builder.WriteByte('\n')
			return
		}
		for child := current.FirstChild; child != nil; child = child.NextSibling {
			walk(child)
		}
	}
	walk(node)
	return strings.ReplaceAll(builder.String(), "\r\n", "\n")
}

func collapseInlineTextPreserveEdges(text string) string {
	var builder strings.Builder
	inSpace := false
	for _, character := range text {
		if unicode.IsSpace(character) {
			if !inSpace {
				builder.WriteByte(' ')
				inSpace = true
			}
			continue
		}
		builder.WriteRune(character)
		inSpace = false
	}
	return builder.String()
}

func collapseWhitespace(text string) string {
	return strings.TrimSpace(collapseInlineTextPreserveEdges(text))
}

func collapseInlineLines(text string) string {
	lines := strings.Split(text, "\n")
	parts := make([]string, 0, len(lines))
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			parts = append(parts, trimmed)
		}
	}
	return strings.Join(parts, " ")
}

func normalizeMarkdown(raw string) string {
	lines := strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n")
	var builder strings.Builder
	consecutiveBlankLines := 0
	for _, line := range lines {
		trimmed := strings.TrimRight(line, " \t")
		if trimmed == "" {
			if builder.Len() == 0 || consecutiveBlankLines >= 1 {
				continue
			}
			consecutiveBlankLines++
			builder.WriteByte('\n')
			continue
		}
		consecutiveBlankLines = 0
		builder.WriteString(trimmed)
		builder.WriteByte('\n')
	}
	result := strings.TrimSpace(builder.String())
	if result == "" {
		return ""
	}
	return result + "\n"
}

// shouldFallbackToBrowser returns true when a 2xx static HTML response extracted to
// very little text and the raw HTML looks like a client-side JavaScript shell.
func shouldFallbackToBrowser(statusCode int, extractedMarkdown string, rawHTML string) bool {
	if statusCode < 200 || statusCode >= 300 {
		return false
	}
	if !isThinExtractedContent(extractedMarkdown) {
		return false
	}
	return hasJSShellIndicators(rawHTML)
}

func isThinExtractedContent(markdown string) bool {
	nonWhitespaceCount := 0
	for _, character := range markdown {
		if !unicode.IsSpace(character) {
			nonWhitespaceCount++
		}
	}
	if nonWhitespaceCount < thinContentMinChars {
		return true
	}
	return len(strings.Fields(markdown)) < thinContentMinWords
}

func hasJSShellIndicators(rawHTML string) bool {
	lowerHTML := strings.ToLower(rawHTML)
	indicators := []string{
		"<script",
		`id="root"`,
		`id='root'`,
		`id="app"`,
		`id='app'`,
		`id="__next"`,
		`id='__next'`,
		`id="__nuxt"`,
		`id='__nuxt'`,
	}
	for _, indicator := range indicators {
		if strings.Contains(lowerHTML, indicator) {
			return true
		}
	}
	if noscriptStart := strings.Index(lowerHTML, "<noscript"); noscriptStart >= 0 {
		noscriptSegment := lowerHTML[noscriptStart:]
		if noscriptEnd := strings.Index(noscriptSegment, "</noscript>"); noscriptEnd >= 0 {
			noscriptSegment = noscriptSegment[:noscriptEnd]
		}
		if strings.Contains(noscriptSegment, "javascript") {
			return true
		}
	}
	return false
}
