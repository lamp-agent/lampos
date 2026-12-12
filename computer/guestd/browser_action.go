package guestd

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/coder/websocket"
	flow "github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/guestd/recorder"
)

type browserDomainKey struct{}

type browserDomain struct {
	host  string
	world int
}

func withBrowserDomain(ctx context.Context, domain string, world int) context.Context {
	return context.WithValue(ctx, browserDomainKey{}, browserDomain{domain, world})
}

var (
	errBrowserTarget = errors.New("browser action target unavailable")
	keyCodes         = map[string]int{"Enter": 13, "Tab": 9, "Escape": 27, "Space": 32, "ArrowLeft": 37, "ArrowUp": 38, "ArrowRight": 39, "ArrowDown": 40}
)

// Arguments are JSON literals. Resolve, check and act in the same browser task
// so a later change of focus cannot redirect a fill to an unrelated field.
// Never request a form's current value, HTML, storage or authentication data.
const elementActionJS = `((sel,action,value,domain)=>{
 if(domain && (location.host!==domain || (location.protocol!=="https:" && !(location.protocol==="http:" && location.hostname==="127.0.0.1"))))return null;
 const items=document.querySelectorAll(sel),el=items[0];
 if(!el||(domain && items.length!==1)||el.disabled||el.closest("[inert]"))return null;
 if(domain&&sel!==":focus"){
  const matched=globalThis.__lampReplayTarget===el;
  delete globalThis.__lampReplayTarget;
  if(!matched)return null;
 }
 if(domain&&["click","download","press"].includes(action)){
  const link=el.closest("a[href],area[href]"),form=el.form||el.closest("form");
  const base=document.querySelector("base[target]")?.getAttribute("target");
  for(const t of [link?.getAttribute("target")??base,el.getAttribute("formtarget")??form?.getAttribute("target")??base]){
   if(t&&t.toLowerCase()!=="_self")return null;
  }
  for(const raw of [link?.getAttribute("href"),el.getAttribute("formaction"),form?.getAttribute("action")]){
   if(raw==null)continue;
   const u=new URL(raw,document.baseURI);
   if(u.origin!==location.origin||u.username||u.password||(u.protocol!==location.protocol&&!(action==="download"&&u.protocol==="blob:")))return null;
  }
 }
 const tag=el.localName,attr=k=>(el.getAttribute(k)||"").trim().slice(0,128);
 if(el.matches('input[type="password"],input[type="hidden"]')||/password|passwd|secret|cookie|token|csrf|xsrf|session[-_]?id|api[-_]?key|credit[-_]?card|cc-number|cc-csc|one-time-code|otp|authorization/i.test(["type","name","id","autocomplete","aria-label"].map(attr).join(" ")))return null;
 const text=n=>(n?.innerText||"").trim().replace(/\s+/g," ").slice(0,80);
 const label=text(el.labels?.[0]),role=attr("role")||({button:"button",select:"combobox",textarea:"textbox",a:"link",main:"main",nav:"navigation",h1:"heading",h2:"heading",h3:"heading",h4:"heading",h5:"heading",h6:"heading"})[tag]||
  (tag==="input"?({button:"button",submit:"button",reset:"button",checkbox:"checkbox",radio:"radio",search:"searchbox",number:"spinbutton"}[el.type]||"textbox"):"");
 const caption=(tag==="button"||tag==="a"||role==="button")?text(el):"";
 const name=attr("aria-label")||attr("aria-labelledby").split(/\s+/).filter(Boolean).map(id=>text(document.getElementById(id))).join(" ")||label||caption;
 const path=[];
 for(let n=el;n&&n!==document.body&&path.length<5;n=n.parentElement){
  let i=1;for(let p=n.previousElementSibling;p;p=p.previousElementSibling)if(p.localName===n.localName)i++;
  path.unshift(n.localName+":nth-of-type("+i+")");
 }
 const result={ok:true,url:location.href,selector:{role,name,id:attr("id"),field_name:attr("name"),test_id:attr("data-testid"),qa:attr("data-qa"),label,text:caption,css:path.join(" > ")}};
 if(action==="click"||action==="download"){
  if(action==="download" && !(tag==="a" && el.hasAttribute("download")) && role!=="button")return null;
  el.click();
 } else if(action==="fill"||action==="select"){
  const select=action==="select";
  if(el.readOnly|| (select ? tag!=="select" : !(tag==="textarea"||el.matches('input:not([type]),input[type="text"],input[type="search"],input[type="date"],input[type="number"],input[type="url"],input[type="email"]'))))return null;
  if(select && !Array.from(el.options).some(o=>!o.disabled&&o.value===value))return null;
  const proto=select?HTMLSelectElement.prototype:(tag==="textarea"?HTMLTextAreaElement.prototype:HTMLInputElement.prototype);
  Object.getOwnPropertyDescriptor(proto,"value").set.call(el,value);
  el.dispatchEvent(new Event("input",{bubbles:true}));
  el.dispatchEvent(new Event("change",{bubbles:true}));
 } else if(action==="press"){
  el.focus();if(document.activeElement!==el)return null;
 } else if(action==="extract"){
  if(el.matches("input,textarea,select")||el.querySelector('input[type="password"],input[type="hidden"]'))return null;
  result.text=(el.innerText||"").slice(0,16384);
 } else return null;
 return result;
})`

func elementCommand(q wire.DesktopRequest, domain string, world int) cdpCommand {
	action := q.Action
	if action == "press" && q.Selector == "" {
		q.Selector = ":focus"
	}
	if action == "type" {
		action = "fill"
	}
	value := ""
	if action == "fill" || action == "select" {
		value = q.Text
	}
	args, _ := json.Marshal([]string{q.Selector, action, value, domain})
	expression := elementActionJS + "(" + string(args[1:len(args)-1]) + ")"
	params, _ := json.Marshal(map[string]any{"expression": expression, "returnByValue": true, "contextId": world})
	return cdpCommand{ID: 1, Method: "Runtime.evaluate", Params: params}
}

type observedElement struct {
	OK         bool
	URL, Text  string
	Selector   flow.SelectorBundle
	Contextual bool
}

func elementResult(ctx context.Context, page *websocket.Conn, q wire.DesktopRequest, out cdpResult, window *recorder.Window) (json.RawMessage, observedElement, error) {
	var response struct {
		Result struct{ Value observedElement }
	}
	if json.Unmarshal(out.Result, &response) != nil || !response.Result.Value.OK {
		return nil, observedElement{}, errBrowserTarget
	}
	e := response.Result.Value
	switch q.Action {
	case "click":
		return json.RawMessage(`{"clicked":true}`), e, nil
	case "extract":
		data, err := json.Marshal(map[string]string{"text": e.Text})
		return data, e, err
	case "press":
		key := q.Text
		if key == "Space" {
			key = " "
		}
		for i, event := range []string{"keyDown", "keyUp"} {
			params, _ := json.Marshal(map[string]any{"type": event, "key": key, "code": q.Text, "windowsVirtualKeyCode": keyCodes[q.Text]})
			if _, err := observedBrowserCall(ctx, page, cdpCommand{ID: 2 + i, Method: "Input.dispatchKeyEvent", Params: params}, window); err != nil {
				return nil, e, err
			}
		}
	}
	return json.RawMessage(`{"ok":true}`), e, nil
}

func browserFrame(ctx context.Context, page *websocket.Conn, w *recorder.Window) (string, string, error) {
	result, err := observedBrowserCall(ctx, page, cdpCommand{ID: 41, Method: "Page.getFrameTree"}, w)
	var frame struct {
		FrameTree struct{ Frame struct{ ID, URL string } }
	}
	if err != nil || json.Unmarshal(result.Result, &frame) != nil || frame.FrameTree.Frame.ID == "" {
		return "", "", errBrowser
	}
	return frame.FrameTree.Frame.ID, frame.FrameTree.Frame.URL, nil
}

func elementWorld(ctx context.Context, page *websocket.Conn) (int, error) {
	frame, _, err := browserFrame(ctx, page, nil)
	if err != nil {
		return 0, err
	}
	params, _ := json.Marshal(map[string]string{"frameId": frame, "worldName": "lamp.browser.action"})
	out, err := browserCall(ctx, page, cdpCommand{ID: 42, Method: "Page.createIsolatedWorld", Params: params})
	var world struct{ ExecutionContextID int }
	if err != nil || json.Unmarshal(out.Result, &world) != nil || world.ExecutionContextID <= 0 {
		return 0, errBrowser
	}
	return world.ExecutionContextID, nil
}

func settledURL(ctx context.Context, page *websocket.Conn, window *recorder.Window) (string, string) {
	// Sample the main frame directly, without evaluating page-defined code. A
	// navigation can replace its context, so retry only the read on a blank page.
	for i := range 8 {
		select {
		case <-ctx.Done():
			return "", ""
		case <-time.After(50 * time.Millisecond):
		}
		_, raw, err := browserFrame(ctx, page, window)
		if err == nil && raw != "" && raw != "about:blank" {
			domain, template := recorder.URLTemplate(raw)
			if i == 7 || !window.Pending(domain) {
				return domain, template
			}
		}
	}
	return "", ""
}

// browserAction is also the execution primitive for verified workflow steps.
// The replay driver commits only after checking its additional assertions.
func (s *Server) browserAction(ctx context.Context, page *websocket.Conn, q wire.DesktopRequest) (json.RawMessage, *flow.BrowserActionTrace, error) {
	started := time.Now()
	cmd, ok := desktopBrowserCommand(q)
	if !ok {
		return nil, nil, errBrowserTarget
	}
	if q.Action == "snapshot" || q.Action == "screenshot" || q.Action == "cdp" {
		data, err := s.browserObservation(ctx, page, q, cmd)
		return data, nil, err
	}
	binding, _ := ctx.Value(browserDomainKey{}).(browserDomain)
	domain := binding.host
	hybrid := domain == "" && q.Action != "navigate" && q.Action != "download" && q.Action != "extract"
	if q.Action == "navigate" {
		if domain != "" && !flow.ValidURL(q.URL, domain) {
			return nil, nil, errBrowserTarget
		}
	} else if !hybrid {
		world := binding.world
		if world <= 0 {
			var err error
			world, err = elementWorld(ctx, page)
			if err != nil {
				return nil, nil, err
			}
		}
		cmd = elementCommand(q, domain, world)
	}
	var window *recorder.Window
	if q.RunID != "" {
		if traceScope(q).TraceID(q.OperationID) == "" {
			return nil, nil, errBrowserTarget
		}
		if s.traces == nil {
			return nil, nil, errBrowser
		}
		if err := s.traces.CheckOperation(ctx, traceScope(q), q.OperationID); err != nil {
			return nil, nil, err
		}
		if _, err := browserCall(ctx, page, cdpCommand{ID: 8, Method: "Network.enable", Params: json.RawMessage(`{"maxPostDataSize":0}`)}); err != nil {
			return nil, nil, err
		}
		window = &recorder.Window{}
		defer func() { _, _ = browserCall(ctx, page, cdpCommand{ID: 9, Method: "Network.disable"}) }()
	}
	var element observedElement
	var data json.RawMessage
	var err error
	if hybrid {
		var unlock func()
		unlock, err = s.tabs.lockCapture(ctx)
		if err != nil {
			return nil, nil, err
		}
		defer unlock()
		if _, err = observedBrowserCall(ctx, page, cdpCommand{ID: 3, Method: "Page.bringToFront", Params: json.RawMessage("{}")}, window); err != nil {
			return nil, nil, err
		}
		data, element, err = hybridBrowserAction(ctx, page, q, &s.tabs, window)
	} else {
		out, err := observedBrowserCall(ctx, page, cmd, window)
		if err != nil {
			return nil, nil, err
		}
		if q.Action == "navigate" {
			var nav struct{ ErrorText string }
			if json.Unmarshal(out.Result, &nav) != nil || nav.ErrorText != "" {
				return nil, nil, errBrowserTarget
			}
			element.URL = q.URL
			data = out.Result
		} else {
			data, element, err = elementResult(ctx, page, q, out, window)
			if err != nil {
				return nil, nil, err
			}
		}
	}
	if err != nil {
		return nil, nil, err
	}
	if window == nil {
		return data, nil, nil
	}
	source, before := recorder.URLTemplate(element.URL)
	afterDomain, after := settledURL(ctx, page, window)
	if source == "" || source != afterDomain || domain != "" && domain != source {
		return data, nil, nil
	}
	t := &flow.BrowserActionTrace{TraceID: traceScope(q).TraceID(q.OperationID), RunID: q.RunID, OperationID: q.OperationID, SessionID: q.SessionID,
		Step: 1, Action: q.Action, TargetDomain: source, Selector: recorder.Selector(element.Selector, q.Action, q.Text), Ref: q.Ref, Contextual: element.Contextual,
		PostCondition: flow.PostCondition{URLPattern: after}, Success: true, DurationMS: time.Since(started).Milliseconds(),
		CorrelatedNetworkCalls: window.Calls(source)}
	if len(t.CorrelatedNetworkCalls) == 1 {
		t.PostCondition.Status = t.CorrelatedNetworkCalls[0].Status
	}
	switch q.Action {
	case "navigate":
		if strings.Contains(before, "/:id") {
			return data, nil, nil
		}
		t.URL = before
	case "type", "fill", "select":
		if q.Action == "type" {
			t.Action = "fill"
		}
		t.ValueHash = flow.HashValue(q.RunID, q.Text)
	case "press":
		t.Key = q.Text
	}
	// An unrepresentable page must not cause a just-completed click to be
	// dispatched again. Such actions cannot be used as replay evidence.
	if t.Validate() != nil {
		return data, nil, nil
	}
	return data, t, nil
}
