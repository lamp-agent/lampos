package guestd

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/coder/websocket"
	flow "github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/guestd/recorder"
)

const browserMarkLimit = 96

type groundingCDP struct {
	ctx    context.Context
	page   *websocket.Conn
	window *recorder.Window
	next   int
}

func (c *groundingCDP) call(session, method string, params any, out any) error {
	c.next++
	raw, err := json.Marshal(params)
	if err != nil {
		return err
	}
	if params == nil {
		raw = nil
	}
	result, err := observedBrowserCall(c.ctx, c.page, cdpCommand{ID: 1000 + c.next, Method: method, Params: raw, SessionID: session}, c.window)
	if err != nil {
		return err
	}
	if out != nil && json.Unmarshal(result.Result, out) != nil {
		return errBrowser
	}
	return nil
}

type cdpFrame struct {
	ID       string
	LoaderID string
	URL      string
}

type cdpFrameTree struct {
	Frame       cdpFrame
	ChildFrames []cdpFrameTree
}

type groundingFrame struct {
	cdpFrame
	session string
	path    []string
	x, y    float64
	clip    wire.BrowserBox
}

type groundingPage struct {
	*groundingCDP
	viewport wire.BrowserViewport
	frames   []groundingFrame
}

func (c *groundingCDP) pageGrounding(needFrames bool) (*groundingPage, error) {
	var metrics struct {
		CSSVisualViewport struct{ ClientWidth, ClientHeight float64 }
		VisualViewport    struct{ ClientWidth, ClientHeight float64 }
	}
	if err := c.call("", "Page.getLayoutMetrics", nil, &metrics); err != nil {
		return nil, err
	}
	w, h := metrics.CSSVisualViewport.ClientWidth, metrics.CSSVisualViewport.ClientHeight
	if w <= 0 || h <= 0 {
		w, h = metrics.VisualViewport.ClientWidth, metrics.VisualViewport.ClientHeight
	}
	if w <= 0 || h <= 0 || w > 32768 || h > 32768 {
		return nil, errBrowser
	}
	var data struct{ FrameTree cdpFrameTree }
	if err := c.call("", "Page.getFrameTree", nil, &data); err != nil {
		return nil, err
	}
	if !browserID.MatchString(data.FrameTree.Frame.ID) {
		return nil, errBrowser
	}
	p := &groundingPage{groundingCDP: c, viewport: wire.BrowserViewport{Width: w, Height: h}}
	root := groundingFrame{cdpFrame: data.FrameTree.Frame, path: []string{data.FrameTree.Frame.ID}, clip: wire.BrowserBox{Width: w, Height: h}}
	p.addTree(root, data.FrameTree, needFrames)
	if needFrames {
		p.attachFrames()
	}
	return p, nil
}

func (p *groundingPage) addTree(frame groundingFrame, tree cdpFrameTree, children bool) {
	if len(p.frames) >= 24 || len(frame.path) > 8 {
		return
	}
	p.frames = append(p.frames, frame)
	if !children {
		return
	}
	for _, child := range tree.ChildFrames {
		owner, ok := p.frameOwner(frame, child.Frame.ID)
		if ok {
			p.addTree(groundingFrame{cdpFrame: child.Frame, session: frame.session, path: append(slices.Clone(frame.path), child.Frame.ID),
				x: frame.x, y: frame.y, clip: intersectBox(frame.clip, owner)}, child, true)
		}
	}
}

// OOPIF targets are attached only after a session-scoped DOM command confirms
// that their frame is owned by a document in this tab.
func (p *groundingPage) attachFrames() {
	var result struct {
		TargetInfos []struct{ TargetID, Type string }
	}
	if p.call("", "Target.getTargets", map[string]any{"filter": []map[string]string{{"type": "iframe"}}}, &result) != nil {
		return
	}
	for i := 0; i < len(p.frames) && len(p.frames) < 24; i++ {
		parent := p.frames[i]
		if len(parent.path) >= 8 {
			continue
		}
		for _, target := range result.TargetInfos {
			if len(p.frames) >= 24 || target.Type != "iframe" || !browserID.MatchString(target.TargetID) {
				continue
			}
			if slices.ContainsFunc(p.frames, func(f groundingFrame) bool { return f.ID == target.TargetID }) {
				continue
			}
			owner, ok := p.frameOwner(parent, target.TargetID)
			if !ok {
				continue
			}
			var attached struct{ SessionID string }
			if p.call(parent.session, "Target.attachToTarget", map[string]any{"targetId": target.TargetID, "flatten": true}, &attached) != nil ||
				!browserID.MatchString(attached.SessionID) {
				continue
			}
			var info struct{ FrameTree cdpFrameTree }
			if p.call(attached.SessionID, "Page.getFrameTree", nil, &info) != nil || info.FrameTree.Frame.ID != target.TargetID {
				continue
			}
			p.addTree(groundingFrame{cdpFrame: info.FrameTree.Frame, session: attached.SessionID, path: append(slices.Clone(parent.path), target.TargetID),
				x: owner.X, y: owner.Y, clip: intersectBox(parent.clip, owner)}, info.FrameTree, true)
		}
	}
}

func (p *groundingPage) frameOwner(parent groundingFrame, id string) (wire.BrowserBox, bool) {
	var owner struct{ BackendNodeID int }
	if p.call(parent.session, "DOM.getFrameOwner", map[string]string{"frameId": id}, &owner) != nil || owner.BackendNodeID <= 0 {
		return wire.BrowserBox{}, false
	}
	var model struct{ Model struct{ Content [8]float64 } }
	if p.call(parent.session, "DOM.getBoxModel", map[string]int{"backendNodeId": owner.BackendNodeID}, &model) != nil {
		return wire.BrowserBox{}, false
	}
	box := quadBox(model.Model.Content, parent.x, parent.y)
	return box, box.Width > 0 && box.Height > 0
}

func quadBox(q [8]float64, x, y float64) wire.BrowserBox {
	left, right, top, bottom := q[0], q[0], q[1], q[1]
	for i := 2; i < 8; i += 2 {
		left, right = min(left, q[i]), max(right, q[i])
		top, bottom = min(top, q[i+1]), max(bottom, q[i+1])
	}
	return wire.BrowserBox{X: left + x, Y: top + y, Width: right - left, Height: bottom - top}
}

func intersectBox(a, b wire.BrowserBox) wire.BrowserBox {
	x, y := max(a.X, b.X), max(a.Y, b.Y)
	return wire.BrowserBox{X: x, Y: y, Width: max(0, min(a.X+a.Width, b.X+b.Width)-x), Height: max(0, min(a.Y+a.Height, b.Y+b.Height)-y)}
}

func (p *groundingPage) box(frame groundingFrame, backend int) wire.BrowserBox {
	var reply struct{ Quads [][8]float64 }
	if p.call(frame.session, "DOM.getContentQuads", map[string]int{"backendNodeId": backend}, &reply) != nil {
		return wire.BrowserBox{}
	}
	var best wire.BrowserBox
	for _, quad := range reply.Quads {
		candidate := intersectBox(frame.clip, quadBox(quad, frame.x, frame.y))
		if candidate.Width*candidate.Height > best.Width*best.Height {
			best = candidate
		}
	}
	return best
}

type axValue struct {
	Value string `json:"value"`
}
type groundingAXNode struct {
	Role   axValue `json:"role"`
	Name   axValue `json:"name,omitzero"`
	Ref    string  `json:"ref,omitempty"`
	Parent *int    `json:"parent,omitempty"`
}

type axProperty struct {
	Name  string
	Value struct{ Value json.RawMessage }
}

type cdpAXNode struct {
	NodeID, ParentID string
	Role, Name       axValue
	Ignored          bool
	BackendDOMNodeID int
	Properties       []axProperty
}

var interactiveAXRoles = strings.Fields("button link checkbox radio switch textbox searchbox combobox listbox option menuitem menuitemcheckbox menuitemradio tab slider spinbutton scrollbar treeitem gridcell disclosuretriangle canvas colorwell date datetime time")

func (p *groundingPage) ax(frame groundingFrame) []cdpAXNode {
	var values struct{ Nodes []cdpAXNode }
	if p.call(frame.session, "Accessibility.getFullAXTree", map[string]any{"frameId": frame.ID, "depth": 32}, &values) != nil {
		return nil
	}
	return values.Nodes
}

func shortAX(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	value := []rune(s)
	if len(value) > 160 {
		s = string(value[:160])
	}
	return s
}

type groundedNode struct {
	frame, loader string
	backend       int
	role, name    string
}

type groundingSnapshot struct {
	Nodes     []groundingAXNode              `json:"nodes"`
	Elements  map[string]wire.BrowserElement `json:"elements"`
	Viewport  wire.BrowserViewport           `json:"viewport"`
	Truncated bool                           `json:"truncated,omitempty"`
}

type browserGrounding struct {
	agent        string
	version      int
	root, loader string
	refs         map[string]groundedNode
}

func (b *browserTabs) getGrounding(q wire.DesktopRequest, root cdpFrame) (browserGrounding, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	value, ok := b.grounding[q.SessionID]
	return value, ok && value.agent == q.AgentID && value.version == q.AgentVersion && value.root == root.ID && value.loader == root.LoaderID
}

func (b *browserTabs) setGrounding(q wire.DesktopRequest, refs browserGrounding) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.grounding == nil {
		b.grounding = make(map[string]browserGrounding)
	}
	b.grounding[q.SessionID] = refs
}

func (p *groundingPage) snapshot(q wire.DesktopRequest) (groundingSnapshot, browserGrounding) {
	result := groundingSnapshot{Nodes: []groundingAXNode{}, Elements: map[string]wire.BrowserElement{}, Viewport: p.viewport}
	refs := browserGrounding{agent: q.AgentID, version: q.AgentVersion, root: p.frames[0].ID, loader: p.frames[0].LoaderID, refs: map[string]groundedNode{}}
	for _, frame := range p.frames {
		seen := map[int]bool{}
		rows := map[string]int{}
		for _, node := range p.ax(frame) {
			role, name := shortAX(node.Role.Value), shortAX(node.Name.Value)
			if node.Ignored || role == "" {
				continue
			}
			compact := groundingAXNode{Role: axValue{role}, Name: axValue{name}}
			mark := slices.Contains(interactiveAXRoles, strings.ToLower(role)) || slices.ContainsFunc(node.Properties, func(prop axProperty) bool { return prop.Name == "focusable" && string(prop.Value.Value) == "true" })
			if mark && node.BackendDOMNodeID > 0 && !seen[node.BackendDOMNodeID] {
				seen[node.BackendDOMNodeID] = true
				if len(refs.refs) == browserMarkLimit {
					result.Truncated = true
					continue
				}
				ref := fmt.Sprintf("@e%d", len(refs.refs)+1)
				target := groundedNode{frame: frame.ID, loader: frame.LoaderID, backend: node.BackendDOMNodeID, role: role, name: name}
				box := p.box(frame, target.backend)
				meta, err := p.targetInfo(frame, target.backend, 0, "", false)
				if err != nil || meta.Sensitive {
					continue
				}
				result.Elements[ref] = wire.BrowserElement{Role: role, Name: name, BBox: box, FramePath: frame.path, ShadowPath: meta.ShadowPath, Visible: box.Width > 0 && box.Height > 0 && meta.Visible}
				refs.refs[ref] = target
				compact.Ref = ref
			}
			if compact.Ref == "" {
				if name == "" || !slices.Contains([]string{"RootWebArea", "heading", "navigation", "main", "StaticText"}, role) {
					continue
				}
				if len(result.Nodes)-len(refs.refs) >= 44 {
					result.Truncated = true
					continue
				}
			}
			if parent, ok := rows[node.ParentID]; ok {
				compact.Parent = &parent
			}
			if node.NodeID != "" {
				rows[node.NodeID] = len(result.Nodes)
			}
			result.Nodes = append(result.Nodes, compact)
		}
	}
	return result, refs
}

func normalizedBox(box wire.BrowserBox, viewport wire.BrowserViewport) [4]float64 {
	if box.Width <= 0 || box.Height <= 0 {
		return [4]float64{}
	}
	rounded := func(v float64) float64 { return math.Floor(v*10000) / 10000 }
	out := [4]float64{rounded(box.X / viewport.Width), rounded(box.Y / viewport.Height), rounded(box.Width / viewport.Width), rounded(box.Height / viewport.Height)}
	if out[2] == 0 || out[3] == 0 {
		return [4]float64{}
	}
	return out
}

type groundedMetadata struct {
	Visible, Sensitive, Disabled, TextInput bool
	OptionIndex, SelectedIndex              int
	Selector                                flow.SelectorBundle
	ShadowPath                              []string
}

const inspectGroundedNode = `function(option, scroll) {
 const el=this, tag=el.localName, attr=k=>(el.getAttribute(k)||"").trim().slice(0,128);
 const sensitive=el.matches('input[type="password"],input[type="hidden"]')||
  /password|passwd|secret|cookie|token|csrf|xsrf|session[-_]?id|api[-_]?key|credit[-_]?card|cc-number|cc-csc|one-time-code|otp|authorization/i.test(["type","name","id","autocomplete","aria-label"].map(attr).join(" "));
 if(sensitive||!el.isConnected)return {sensitive:true};
 if(scroll)el.scrollIntoView({block:"nearest",inline:"nearest",behavior:"instant"});
 const r=el.getBoundingClientRect(), css=getComputedStyle(el);
 const text=n=>(n?.innerText||"").trim().replace(/\s+/g," ").slice(0,80);
 const path=e=>{
  const parts=[];
  for(let n=e;n&&n!==document.body&&parts.length<5;n=n.parentElement) {
   let i=1;for(let p=n.previousElementSibling;p;p=p.previousElementSibling)if(p.localName===n.localName)i++;
   parts.unshift(n.localName+":nth-of-type("+i+")");
  }
  return parts.join(" > ");
 };
 const shadowPath=[];
 for(let n=el;n.getRootNode().host&&shadowPath.length<8;n=n.getRootNode().host) shadowPath.unshift(path(n.getRootNode().host));
 const label=text(el.labels?.[0]), role=attr("role")||({button:"button",select:"combobox",textarea:"textbox",a:"link",canvas:"canvas"})[tag]||
  (tag==="input"?({button:"button",submit:"button",reset:"button",checkbox:"checkbox",radio:"radio",search:"searchbox",number:"spinbutton"}[el.type]||"textbox"):"");
 const caption=(tag==="button"||tag==="a"||role==="button")?text(el):"";
 const name=attr("aria-label")||attr("aria-labelledby").split(/\s+/).filter(Boolean).map(id=>text(el.getRootNode().getElementById(id))).join(" ")||label||caption;
 return {visible:r.width>0&&r.height>0&&css.visibility==="visible",sensitive:false,disabled:el.matches(":disabled")||!!el.closest("[inert]"),
  textInput:!el.readOnly&&(el.isContentEditable||el.matches('textarea,input:not([type]),input[type="text"],input[type="search"],input[type="email"],input[type="url"],input[type="tel"],input[type="number"],input[type="date"]')),
  optionIndex:tag==="select"&&!el.multiple?Array.from(el.options).filter(o=>!o.disabled&&!o.parentElement.disabled).findIndex(o=>o.value===option):-1,
  selectedIndex:tag==="select"&&!el.multiple?Array.from(el.options).filter(o=>!o.disabled&&!o.parentElement.disabled).findIndex(o=>o.selected):-1,
  shadowPath,selector:{role,name,id:attr("id"),field_name:attr("name"),test_id:attr("data-testid"),qa:attr("data-qa"),label,text:caption,css:path(el)}};
}`

func (p *groundingPage) object(frame groundingFrame, backend, world int) (string, error) {
	params := map[string]int{"backendNodeId": backend}
	if world > 0 {
		params["executionContextId"] = world
	}
	var resolved struct{ Object struct{ ObjectID string } }
	if err := p.call(frame.session, "DOM.resolveNode", params, &resolved); err != nil {
		return "", err
	}
	if resolved.Object.ObjectID == "" {
		return "", errBrowserTarget
	}
	return resolved.Object.ObjectID, nil
}

func (p *groundingPage) world(frame groundingFrame) (int, error) {
	var result struct{ ExecutionContextID int }
	if err := p.call(frame.session, "Page.createIsolatedWorld", map[string]string{"frameId": frame.ID, "worldName": "lamp.browser.grounding"}, &result); err != nil {
		return 0, err
	}
	if result.ExecutionContextID <= 0 {
		return 0, errBrowserTarget
	}
	return result.ExecutionContextID, nil
}

func (p *groundingPage) targetInfo(frame groundingFrame, backend, world int, option string, scroll bool) (groundedMetadata, error) {
	var result struct {
		Result struct{ Value *groundedMetadata }
	}
	var err error
	if world <= 0 {
		world, err = p.world(frame)
		if err != nil {
			return groundedMetadata{}, err
		}
	}
	object, err := p.object(frame, backend, world)
	if err != nil {
		return groundedMetadata{}, err
	}
	err = p.call(frame.session, "Runtime.callFunctionOn", map[string]any{"objectId": object, "functionDeclaration": inspectGroundedNode,
		"arguments": []map[string]any{{"value": option}, {"value": scroll}}, "returnByValue": true}, &result)
	if err != nil || result.Result.Value == nil {
		return groundedMetadata{}, errBrowserTarget
	}
	return *result.Result.Value, nil
}

const findGroundedSelector = `(selector=>{
 const roots=[document];
 for(let i=0;i<roots.length&&i<128;i++) {
  const root=roots[i], match=root.querySelector(selector);
  if(match)return match;
  const nodes=root.querySelectorAll("*");
  for(let j=0;j<nodes.length&&j<20000&&roots.length<128;j++)if(nodes[j].shadowRoot)roots.push(nodes[j].shadowRoot);
 }
 return null;
})`

func (p *groundingPage) selector(raw string) (groundingFrame, groundedNode, error) {
	value, _ := json.Marshal(raw)
	for _, frame := range p.frames {
		if name, ok := strings.CutPrefix(raw, "aria="); ok {
			var target groundedNode
			for _, node := range p.ax(frame) {
				if !node.Ignored && node.BackendDOMNodeID > 0 && node.Name.Value == name &&
					(slices.Contains(interactiveAXRoles, strings.ToLower(node.Role.Value)) || slices.ContainsFunc(node.Properties, func(prop axProperty) bool { return prop.Name == "focusable" && string(prop.Value.Value) == "true" })) {
					if target.backend != 0 {
						return groundingFrame{}, groundedNode{}, errBrowserTarget
					}
					target = groundedNode{frame: frame.ID, loader: frame.LoaderID, backend: node.BackendDOMNodeID, role: shortAX(node.Role.Value), name: shortAX(name)}
				}
			}
			if target.backend != 0 {
				return frame, target, nil
			}
			continue
		}
		world, err := p.world(frame)
		if err != nil {
			continue
		}
		var evaluation struct{ Result struct{ ObjectID string } }
		if p.call(frame.session, "Runtime.evaluate", map[string]any{"contextId": world, "expression": findGroundedSelector + "(" + string(value) + ")"}, &evaluation) != nil ||
			evaluation.Result.ObjectID == "" {
			continue
		}
		var described struct{ Node struct{ BackendNodeID int } }
		if p.call(frame.session, "DOM.describeNode", map[string]string{"objectId": evaluation.Result.ObjectID}, &described) == nil && described.Node.BackendNodeID > 0 {
			return frame, groundedNode{frame: frame.ID, loader: frame.LoaderID, backend: described.Node.BackendNodeID}, nil
		}
	}
	return groundingFrame{}, groundedNode{}, errBrowserTarget
}

func (p *groundingPage) hit(x, y float64) (groundingFrame, groundedNode, error) {
	root := p.frames[0]
	var node struct {
		BackendNodeID int
		FrameID       string
	}
	if p.call("", "DOM.getNodeForLocation", map[string]any{"x": int(x), "y": int(y)}, &node) != nil || node.BackendNodeID <= 0 {
		return root, groundedNode{}, errBrowserTarget
	}
	for _, frame := range p.frames {
		if node.FrameID == frame.ID {
			if frame.session != "" {
				if p.call(frame.session, "DOM.getNodeForLocation", map[string]any{"x": int(x - frame.x), "y": int(y - frame.y)}, &node) != nil || node.BackendNodeID <= 0 {
					return frame, groundedNode{}, errBrowserTarget
				}
			}
			return frame, groundedNode{frame: frame.ID, loader: frame.LoaderID, backend: node.BackendNodeID}, nil
		}
	}
	return root, groundedNode{}, errBrowserTarget
}

func (p *groundingPage) verifyHit(frame groundingFrame, backend int, x, y float64) bool {
	var hit struct {
		BackendNodeID int
		FrameID       string
	}
	err := p.call(frame.session, "DOM.getNodeForLocation", map[string]int{"x": int(x - frame.x), "y": int(y - frame.y)}, &hit)
	if err == nil && hit.FrameID == frame.ID && hit.BackendNodeID == backend {
		return true
	}
	world, err := p.world(frame)
	if err != nil {
		return false
	}
	object, err := p.object(frame, backend, world)
	if err != nil {
		return false
	}
	var result struct{ Result struct{ Value bool } }
	if len(frame.path) == 1 {
		// Some Chromium builds reject getNodeForLocation after a scroll.
		// Root-frame coordinates also admit a direct isolated-world hit test.
		const atPoint = `function(x,y){for(let n=this;n;){const root=n.getRootNode(),hit=root.elementFromPoint(x,y);if(!hit||!n.contains(hit))return false;n=root.host;}return true;}`
		err = p.call(frame.session, "Runtime.callFunctionOn", map[string]any{"objectId": object, "functionDeclaration": atPoint,
			"arguments": []map[string]float64{{"value": x}, {"value": y}}, "returnByValue": true}, &result)
		return err == nil && result.Result.Value
	}
	if hit.FrameID != frame.ID || hit.BackendNodeID <= 0 {
		return false
	}
	child, err := p.object(frame, hit.BackendNodeID, world)
	if err != nil {
		return false
	}
	const contains = `function(node){for(let n=node;n;n=n.parentElement||n.getRootNode().host)if(n===this)return true;return false;}`
	err = p.call(frame.session, "Runtime.callFunctionOn", map[string]any{"objectId": object, "functionDeclaration": contains,
		"arguments": []map[string]string{{"objectId": child}}, "returnByValue": true}, &result)
	return err == nil && result.Result.Value
}

func (p *groundingPage) locate(q wire.DesktopRequest, tabs *browserTabs) (groundingFrame, groundedNode, error) {
	switch {
	case q.Ref != "":
		snapshot, ok := tabs.getGrounding(q, p.frames[0].cdpFrame)
		node, exists := snapshot.refs[q.Ref]
		if ok && exists {
			for _, f := range p.frames {
				if f.ID == node.frame && f.LoaderID == node.loader {
					return f, node, nil
				}
			}
		}
	case q.Selector != "":
		return p.selector(q.Selector)
	case q.X != nil:
		return p.hit(*q.X, *q.Y)
	}
	return groundingFrame{}, groundedNode{}, errBrowserTarget
}

func (c *groundingCDP) mouse(event string, x, y float64, options map[string]any) error {
	params := map[string]any{"type": event, "x": x, "y": y}
	for key, value := range options {
		params[key] = value
	}
	return c.call("", "Input.dispatchMouseEvent", params, nil)
}

func (c *groundingCDP) click(x, y float64) error {
	if err := c.mouse("mouseMoved", x, y, nil); err != nil {
		return err
	}
	if err := c.mouse("mousePressed", x, y, map[string]any{"button": "left", "buttons": 1, "clickCount": 1}); err != nil {
		return err
	}
	return c.mouse("mouseReleased", x, y, map[string]any{"button": "left", "buttons": 0, "clickCount": 1})
}

func (c *groundingCDP) key(key, code string, virtual, modifiers int) error {
	for _, event := range []string{"keyDown", "keyUp"} {
		if err := c.call("", "Input.dispatchKeyEvent", map[string]any{"type": event, "key": key, "code": code, "windowsVirtualKeyCode": virtual, "modifiers": modifiers}, nil); err != nil {
			return err
		}
	}
	return nil
}

func (c *groundingCDP) press(key string) error {
	code := key
	if key == "Space" {
		key = " "
	}
	return c.key(key, code, keyCodes[code], 0)
}

func (p *groundingPage) selectOption(frame groundingFrame, backend int, metadata groundedMetadata, option string) error {
	if metadata.OptionIndex == metadata.SelectedIndex {
		return nil
	}
	if metadata.OptionIndex < 0 || metadata.OptionIndex > 128 {
		return errBrowserTarget
	}
	// Open the native popup before moving its selection, then commit once.
	if err := p.key("ArrowDown", "ArrowDown", 40, 1); err != nil {
		return err
	}
	if err := p.key("Home", "Home", 36, 0); err != nil {
		return err
	}
	for range metadata.OptionIndex {
		if err := p.press("ArrowDown"); err != nil {
			return err
		}
	}
	if err := p.press("Enter"); err != nil {
		return err
	}
	after, err := p.targetInfo(frame, backend, 0, option, false)
	if err != nil || after.SelectedIndex != metadata.OptionIndex {
		// A change listener may already have observed the selection.
		return errBrowser
	}
	return nil
}

func hybridBrowserAction(ctx context.Context, page *websocket.Conn, q wire.DesktopRequest, tabs *browserTabs, window *recorder.Window) (json.RawMessage, observedElement, error) {
	c := &groundingCDP{ctx: ctx, page: page, window: window}
	if q.Action == "press" && q.X == nil && q.Ref == "" && q.Selector == "" {
		_, url, err := browserFrame(ctx, page, window)
		if err != nil {
			return nil, observedElement{}, err
		}
		err = c.press(q.Text)
		return json.RawMessage(`{"ok":true}`), observedElement{URL: url}, err
	}
	p, err := c.pageGrounding(true)
	if err != nil {
		return nil, observedElement{}, err
	}
	var x, y float64
	coordinate := q.X != nil
	if coordinate {
		x, y = *q.X, *q.Y
		if x >= p.viewport.Width || y >= p.viewport.Height {
			return nil, observedElement{}, errBrowserTarget
		}
	}
	f, target, err := p.locate(q, tabs)
	if err != nil && (!coordinate || q.Action == "select" || q.Action == "press") {
		return nil, observedElement{}, err
	}
	observed := observedElement{URL: p.frames[0].URL, Contextual: coordinate || len(f.path) > 1}
	var metadata groundedMetadata
	var box wire.BrowserBox
	if target.backend > 0 {
		metadata, err = p.targetInfo(f, target.backend, 0, q.Text, !coordinate && q.Action != "scroll")
		if err != nil && !coordinate || metadata.Sensitive || metadata.Disabled && q.Action != "hover" && q.Action != "scroll" {
			return nil, observed, errBrowserTarget
		}
		box = p.box(f, target.backend)
		observed.Selector = metadata.Selector
		if target.role != "" {
			observed.Selector.Role = target.role
		}
		if target.name != "" {
			observed.Selector.Name = target.name
		}
		observed.Selector.BBoxRatio = normalizedBox(box, p.viewport)
		observed.Contextual = observed.Contextual || len(metadata.ShadowPath) > 0
	}
	if !coordinate {
		if !metadata.Visible || box.Width <= 0 || box.Height <= 0 {
			return nil, observed, errBrowserTarget
		}
		x, y = box.X+box.Width/2, box.Y+box.Height/2
		if (q.Action == "click" || q.Action == "hover" || q.Action == "scroll") && !p.verifyHit(f, target.backend, x, y) {
			return nil, observed, errBrowserTarget
		}
	}
	switch q.Action {
	case "click":
		err = p.click(x, y)
		return json.RawMessage(`{"clicked":true}`), observed, err
	case "hover":
		err = p.mouse("mouseMoved", x, y, nil)
	case "scroll":
		err = p.mouse("mouseWheel", x, y, map[string]any{"deltaX": q.DeltaX, "deltaY": q.DeltaY})
	case "type", "fill":
		if !coordinate && !metadata.TextInput {
			return nil, observed, errBrowserTarget
		}
		if coordinate {
			err = p.click(x, y)
		} else {
			err = p.call(f.session, "DOM.focus", map[string]int{"backendNodeId": target.backend}, nil)
		}
		if err == nil && (!coordinate || metadata.TextInput) {
			err = p.key("a", "KeyA", 65, 2)
		}
		if err == nil {
			if q.Text == "" && (!coordinate || metadata.TextInput) {
				err = p.key("Backspace", "Backspace", 8, 0)
			} else if q.Text != "" {
				err = p.call("", "Input.insertText", map[string]string{"text": q.Text}, nil)
			}
		}
	case "press", "select":
		if q.Action == "select" && metadata.OptionIndex < 0 {
			return nil, observed, errBrowserTarget
		}
		err = p.call(f.session, "DOM.focus", map[string]int{"backendNodeId": target.backend}, nil)
		if err == nil && q.Action == "select" {
			err = p.selectOption(f, target.backend, metadata, q.Text)
		} else if err == nil {
			err = p.press(q.Text)
		}
	}
	return json.RawMessage(`{"ok":true}`), observed, err
}
