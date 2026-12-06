package hands

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"html"
	"io"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

func evalSetupHash(q wire.EvalSetupRequest) string {
	q.Directories = slices.Clone(q.Directories)
	slices.Sort(q.Directories)
	body, _ := json.Marshal(q)
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func validateEvalSetup(q wire.EvalSetupRequest) error {
	if q.SWE != nil && !q.SWE.Valid() {
		return api.ErrInvalid
	}
	if len(q.Files) > wire.MaxEvalFiles || len(q.Directories) > wire.MaxEvalDirectories {
		return api.ErrInvalid
	}
	total := 0
	dirs, err := evalDirectories(q.Files, q.Directories)
	if err != nil {
		return err
	}
	if q.App != "" && (q.Page != "" || q.SWE != nil) {
		return api.ErrInvalid
	}
	switch q.App {
	case "":
		if q.Open != "" {
			return api.ErrInvalid
		}
	case "file_manager":
		if q.Open != "" && !dirs[q.Open] {
			return api.ErrInvalid
		}
	case "text_editor":
		if q.Open != "" {
			if _, ok := q.Files[q.Open]; !ok {
				return api.ErrInvalid
			}
		}
	default:
		return api.ErrInvalid
	}
	for p, text := range q.Files {
		if !wire.ValidEvalPath(p) || !utf8.ValidString(text) || len(text) > wire.MaxEvalFileBytes {
			return api.ErrInvalid
		}
		total += len(text)
	}
	if total > wire.MaxEvalBytes {
		return api.ErrInvalid
	}
	if q.Page != "" {
		body, ok := q.Files[q.Page]
		if !ok {
			return api.ErrInvalid
		}
		if _, err := staticPage(body); err != nil {
			return err
		}
	}
	return nil
}

// Track implicit parents as well as explicitly declared empty directories.
func evalDirectories(files map[string]string, declared []string) (map[string]bool, error) {
	dirs := map[string]bool{}
	add := func(dir string) error {
		for dir != "" {
			if !wire.ValidEvalDirectory(dir) {
				return api.ErrInvalid
			}
			if _, conflict := files[dir]; conflict {
				return api.ErrInvalid
			}
			if dirs[dir] {
				break
			}
			dirs[dir] = true
			if len(dirs) > wire.MaxEvalDirectories {
				return api.ErrInvalid
			}
			dir = evalParent(dir)
		}
		return nil
	}
	for _, dir := range declared {
		if !wire.ValidEvalDirectory(dir) {
			return nil, api.ErrInvalid
		}
		if err := add(dir); err != nil {
			return nil, err
		}
	}
	for name := range files {
		if err := add(evalParent(name)); err != nil {
			return nil, err
		}
	}
	return dirs, nil
}

func evalParent(p string) string {
	if i := strings.LastIndexByte(p, '/'); i >= 0 {
		return p[:i]
	}
	return ""
}

// Parse and re-serialize a passive subset. Raw fixture markup never reaches
// the browser. The same tree backs the explicit in-memory fixture.
type evalNode struct {
	tag      string
	attr     map[string]string
	text     string
	children []*evalNode
}

func staticPage(raw string) (*evalNode, error) {
	dec := xml.NewDecoder(strings.NewReader(raw))
	dec.Strict = false
	dec.AutoClose = xml.HTMLAutoClose
	dec.Entity = xml.HTMLEntity
	root := &evalNode{}
	stack := []*evalNode{root}
	nodes := 0
	for {
		token, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil || nodes > 2048 || len(stack) > 64 {
			return nil, api.ErrInvalid
		}
		parent := stack[len(stack)-1]
		switch x := token.(type) {
		case xml.StartElement:
			name := strings.ToLower(x.Name.Local)
			switch name {
			case "html", "head", "title", "body", "main", "section", "article", "div", "span", "p", "label", "button", "input", "textarea", "select", "option", "h1", "h2", "h3", "h4", "b", "em", "strong", "ul", "ol", "li", "br", "pre", "table", "thead", "tbody", "th", "tr", "td":
			default:
				return nil, api.ErrInvalid
			}
			if x.Name.Space != "" {
				return nil, api.ErrInvalid
			}
			n := &evalNode{tag: name, attr: map[string]string{}}
			for _, a := range x.Attr {
				k := strings.ToLower(a.Name.Local)
				if a.Name.Space != "" || len(a.Value) > 1024 || !slices.Contains([]string{"id", "class", "type", "value", "name", "for", "placeholder", "aria-label", "lang", "selected"}, k) {
					return nil, api.ErrInvalid
				}
				if k == "type" && !slices.Contains([]string{"text", "button", "checkbox"}, a.Value) {
					return nil, api.ErrInvalid
				}
				if _, ok := n.attr[k]; ok {
					return nil, api.ErrInvalid
				}
				n.attr[k] = a.Value
			}
			parent.children = append(parent.children, n)
			stack = append(stack, n)
			nodes++
		case xml.EndElement:
			if len(stack) <= 1 {
				return nil, api.ErrInvalid
			}
			stack = stack[:len(stack)-1]
		case xml.CharData:
			parent.children = append(parent.children, &evalNode{text: string(x)})
			nodes++
		case xml.Comment:
		case xml.Directive:
			if !strings.EqualFold(strings.TrimSpace(string(x)), "DOCTYPE html") {
				return nil, api.ErrInvalid
			}
		default:
			return nil, api.ErrInvalid
		}
	}
	return root, nil
}

func (n *evalNode) render(b *strings.Builder) {
	if n.tag != "" {
		b.WriteString("<" + n.tag)
		for k, v := range n.attr {
			b.WriteString(" " + k + "=\"" + html.EscapeString(v) + "\"")
		}
		b.WriteByte('>')
		if n.tag == "input" || n.tag == "br" {
			return
		}
	}
	b.WriteString(html.EscapeString(n.text))
	for _, child := range n.children {
		child.render(b)
	}
	if n.tag != "" {
		b.WriteString("</" + n.tag + ">")
	}
}

func (n *evalNode) find(sel string) *evalNode {
	if n.tag != "" && (sel == n.tag || strings.HasPrefix(sel, "#") && n.attr["id"] == sel[1:] || strings.HasPrefix(sel, ".") && slices.Contains(strings.Fields(n.attr["class"]), sel[1:])) {
		return n
	}
	for _, c := range n.children {
		if match := c.find(sel); match != nil {
			return match
		}
	}
	return nil
}
func (n *evalNode) contents() string {
	var b strings.Builder
	b.WriteString(n.text)
	for _, child := range n.children {
		b.WriteString(child.contents())
	}
	return b.String()
}

func (n *evalNode) observedText() string {
	if n.tag == "input" {
		return n.attr["value"]
	}
	if n.tag == "select" {
		if value, ok := n.attr["value"]; ok {
			return value
		}
		first := (*evalNode)(nil)
		for _, node := range n.children {
			if node.tag == "option" {
				if _, selected := node.attr["selected"]; selected {
					return evalOptionValue(node)
				}
				if first == nil {
					first = node
				}
			}
		}
		if first != nil {
			return evalOptionValue(first)
		}
		return ""
	}
	if n.tag == "textarea" {
		if text, ok := n.attr["typed-value"]; ok {
			return text
		}
	}
	return n.contents()
}
