package guestd

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api/browserflow"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/computer/guestd/recorder"
)

// Select one visible, unambiguous element at the strongest available rank.
// This runs in an isolated world. Return only a generated structural path or
// quantized rectangles. Page text, field content and markup stay in the tab.
const replayProbe = `((domain,b,layout,action)=>{
 delete globalThis.__lampReplayTarget;
 if(location.host!==domain)return {};
 const visible=e=>{const r=e.getBoundingClientRect();return r.width>0&&r.height>0&&getComputedStyle(e).visibility==="visible"};
 if(layout){
  const boxes=[];
  for(const e of document.querySelectorAll("button,input,textarea,select,a,main,form,nav,header,[role]")){
   const r=e.getBoundingClientRect();
   if(r.bottom<=0||r.right<=0||r.x>=innerWidth||r.y>=innerHeight||!visible(e))continue;
   boxes.push([Math.floor(32*r.x/innerWidth),Math.floor(18*r.y/innerHeight),Math.ceil(32*r.right/innerWidth),Math.ceil(18*r.bottom/innerHeight)]);
   if(boxes.length===64)break;
  }
  return {boxes};
 }
 if(!b)return {};
 const clean=s=>(s||"").trim().replace(/\s+/g," ");
 const role=e=>e.getAttribute("role")||({BUTTON:"button",A:"link",TEXTAREA:"textbox",SELECT:"combobox",H1:"heading",H2:"heading",H3:"heading",H4:"heading",H5:"heading",H6:"heading",MAIN:"main",NAV:"navigation"}[e.tagName])||
  (e.tagName==="INPUT"?({button:"button",submit:"button",reset:"button",checkbox:"checkbox",radio:"radio",search:"searchbox",number:"spinbutton"}[e.type]||"textbox"):"");
 const label=e=>clean(e.getAttribute("aria-label")||(e.getAttribute("aria-labelledby")||"").split(/\s+/).map(id=>document.getElementById(id)?.innerText).join(" ").trim()||e.labels?.[0]?.innerText);
 const name=e=>label(e)||clean(e.innerText)||clean(e.getAttribute("title"))||clean(e.getAttribute("alt"));
 const all=document.querySelectorAll("*");
 if(all.length>30000)return {};
 const candidates=Array.from(all);
 const ranks=[];
 if(b.role&&b.name)ranks.push(e=>role(e)===b.role&&name(e)===clean(b.name));
 for(const [key,attr] of [["test_id","data-testid"],["qa","data-qa"],["id","id"],["field_name","name"]]){
  if(b[key])ranks.push(e=>e.getAttribute(attr)===b[key]);
 }
 if(b.label)ranks.push(e=>label(e)===clean(b.label));
 if(b.text)ranks.push(e=>clean(e.innerText)===clean(b.text));
 // Structural fallback cannot overrule a conflicting accessible caption.
 // The site may have put an unrelated control at the previous CSS path.
 const near=e=>{
  if(!b.bbox_ratio)return true;
  const r=e.getBoundingClientRect(),x=Math.max(0,r.x),y=Math.max(0,r.y);
  const w=Math.min(innerWidth,r.right)-x,h=Math.min(innerHeight,r.bottom)-y;
  if(w<=0||h<=0)return false;
  const [bx,by,bw,bh]=b.bbox_ratio;
  return Math.abs((x+w/2)/innerWidth-bx-bw/2)<=0.15&&Math.abs((y+h/2)/innerHeight-by-bh/2)<=0.15;
 };
 if(b.css)ranks.push(e=>e.matches(b.css)&&(!b.role||role(e)===b.role)&&
  (!b.name||!name(e)||name(e)===clean(b.name))&&(!b.label||!label(e)||label(e)===clean(b.label))&&
  (!b.text||!clean(e.innerText)||clean(e.innerText)===clean(b.text))&&near(e));
 for(const rank of ranks){
  let target=null;
  for(const e of candidates){
   if(!rank(e)||!visible(e))continue;
   if(target){target=null;break}
   target=e;
  }
  if(!target)continue;
  const parts=[];
  for(let e=target;e&&e.parentElement;e=e.parentElement){
   if(parts.length>64)return {};
   const n=Array.prototype.indexOf.call(e.parentElement.children,e)+1;
   parts.unshift(":nth-child("+n+")");
  }
  if(action)globalThis.__lampReplayTarget=target;
  return {path:["html",...parts].join(">")};
 }
 return {};
})`

type replayObservation struct {
	worldID int
	path    string
	boxes   [][4]int
	url     string
}

func (rs *replaySession) observe(ctx context.Context, b *browserflow.SelectorBundle, layout, action bool) (replayObservation, error) {
	var obs replayObservation
	domain := rs.plan.manifest.TargetDomains[0]
	res, err := browserCall(ctx, rs.page, cdpCommand{ID: 520, Method: "Page.getFrameTree"})
	var frame struct {
		FrameTree struct{ Frame struct{ ID, URL string } }
	}
	if err != nil || json.Unmarshal(res.Result, &frame) != nil || frame.FrameTree.Frame.ID == "" {
		return obs, errBrowser
	}
	raw := frame.FrameTree.Frame.URL
	if !replayAllowed(raw, []string{domain}) {
		return obs, nil
	}
	u, _ := url.Parse(raw)
	obs.url = u.Scheme + "://" + u.Host + u.EscapedPath()
	if b == nil && !layout {
		return obs, nil
	}
	params, _ := json.Marshal(map[string]string{"frameId": frame.FrameTree.Frame.ID, "worldName": "lamp.workflow.probe"})
	res, err = browserCall(ctx, rs.page, cdpCommand{ID: 521, Method: "Page.createIsolatedWorld", Params: params})
	var world struct{ ExecutionContextID int }
	if err != nil || json.Unmarshal(res.Result, &world) != nil || world.ExecutionContextID <= 0 {
		return obs, errBrowser
	}
	data, _ := json.Marshal(b)
	host, _ := json.Marshal(domain)
	obs.worldID = world.ExecutionContextID
	expr := replayProbe + "(" + string(host) + "," + string(data) + "," + strconv.FormatBool(layout) + "," + strconv.FormatBool(action) + ")"
	params, _ = json.Marshal(map[string]any{"expression": expr, "contextId": world.ExecutionContextID, "returnByValue": true})
	res, err = browserCall(ctx, rs.page, cdpCommand{ID: 522, Method: "Runtime.evaluate", Params: params})
	var out struct {
		Result struct {
			Value *struct {
				Path  string
				Boxes [][4]int
			}
		}
	}
	if err != nil || json.Unmarshal(res.Result, &out) != nil || out.Result.Value == nil {
		return obs, errBrowser
	}
	obs.path, obs.boxes = out.Result.Value.Path, out.Result.Value.Boxes
	return obs, nil
}

// A redacted :id placeholder covers exactly one non-empty path segment.
// Receipt URLs come only from the validated manifest or the approved origin.
func replayURLMatches(expected, actual string) bool {
	if expected == "" || actual == "" {
		return false
	}
	lhs, rhs := strings.Split(strings.TrimSuffix(expected, "/"), "/"), strings.Split(strings.TrimSuffix(actual, "/"), "/")
	if len(lhs) != len(rhs) {
		return false
	}
	for i, v := range lhs {
		if v != rhs[i] && !(v == ":id" && rhs[i] != "" && !strings.Contains(rhs[i], "%")) {
			return false
		}
	}
	return true
}

func (rs *replaySession) updateURL(raw string) {
	if raw == "" {
		return
	}
	for _, step := range rs.plan.manifest.Steps {
		for _, expected := range []string{step.PostCondition.URLPattern, step.URL} {
			if replayURLMatches(expected, raw) {
				rs.receipt.CurrentURL = expected
				return
			}
		}
	}
	if u, err := url.Parse(raw); err == nil && replayAllowed(raw, rs.plan.manifest.TargetDomains) {
		rs.receipt.CurrentURL = u.Scheme + "://" + u.Host + "/"
	}
}

func (rs *replaySession) waitFor(ctx context.Context, selector *browserflow.SelectorBundle, expected string, action bool) (replayObservation, bool, error) {
	deadline := time.Now().Add(850 * time.Millisecond)
	for {
		obs, err := rs.observe(ctx, selector, false, action)
		if err != nil {
			return obs, false, err
		}
		rs.updateURL(obs.url)
		if obs.url != "" && (expected == "" || replayURLMatches(expected, obs.url)) && (selector == nil || obs.path != "") {
			return obs, true, nil
		}
		if time.Now().After(deadline) {
			return obs, false, nil
		}
		select {
		case <-ctx.Done():
			return obs, false, ctx.Err()
		case <-time.After(35 * time.Millisecond):
		}
	}
}

func (rs *replaySession) runStep(ctx context.Context, n int) (string, error) {
	st := rs.plan.manifest.Steps[n-1]
	q := rs.request
	domain := rs.plan.manifest.TargetDomains[0]
	worldID := 0
	d := wire.DesktopRequest{AgentID: q.AgentID, AgentVersion: q.AgentVersion, SessionID: q.SessionID, SessionKind: q.SessionKind, SessionTitle: q.SessionTitle, RunID: q.RunID,
		OperationID: browserflow.StepOperationID(q.OperationID, n), Action: st.Action}
	if st.Action == "navigate" {
		if !browserflow.ValidURL(st.URL, domain) {
			return "", errBrowser
		}
		d.URL = st.URL
	} else {
		selector := &st.Selector
		if st.Action == "press" && st.Selector == (browserflow.SelectorBundle{}) {
			selector = nil
		}
		expected := st.URL
		if expected == "" && n > 1 {
			expected = rs.plan.manifest.Steps[n-2].PostCondition.URLPattern
		}
		obs, ok, err := rs.waitFor(ctx, selector, expected, true)
		if err != nil {
			return "", err
		}
		if !ok {
			return "Element unavailable or page changed", nil
		}
		d.Selector = obs.path
		worldID = obs.worldID
		if st.Parameter != "" {
			d.Text = rs.plan.inputs[st.Parameter]
		}
		if st.Action == "press" {
			d.Text = st.Key
		}
	}
	_, trace, err := rs.server.browserAction(withBrowserDomain(ctx, domain, worldID), rs.page, d)
	if errors.Is(err, errBrowserTarget) {
		// A redirected navigation can have reached the original destination.
		rs.receipt.ActionUnconfirmed = st.Action == "navigate"
		return "Page target unavailable", nil
	}
	if err != nil {
		return "", err
	}
	// A click or submission can already have taken effect even when the
	// resulting page has changed. Recovery must inspect it before retrying.
	rs.receipt.ActionUnconfirmed = true
	if trace == nil || !trace.Success || trace.TargetDomain != domain {
		return "Page action could not be confirmed", nil
	}
	pc := st.PostCondition
	_, ok, err := rs.waitFor(ctx, pc.Landmark, pc.URLPattern, false)
	if err != nil {
		return "", err
	}
	if !ok {
		return "Expected page or landmark missing", nil
	}
	if trace.PostCondition.Status >= 400 || pc.Status != 0 && trace.PostCondition.Status != pc.Status {
		return "Unexpected response status", nil
	}
	if pc.Landmark != nil {
		trace.PostCondition.Landmark = pc.Landmark
	}
	if pc.URLPattern != "" {
		trace.PostCondition.URLPattern = pc.URLPattern
	}
	// The private job receipt must remain complete if the optional exploration
	// journal reaches its limit. Never skip an identity or storage error.
	if rs.journalFull {
		trace.Step = rs.receipt.Trace[len(rs.receipt.Trace)-1].Step + 1
		recorder.RedactInputEchoes(trace, rs.receipt.Trace)
	} else if err = rs.server.recordBrowserTrace(ctx, d, trace); errors.Is(err, recorder.ErrFull) {
		rs.journalFull = true
	} else if err != nil {
		return "", err
	}
	if trace.Validate() != nil || trace.TraceID != traceScope(d).TraceID(d.OperationID) || trace.OperationID != d.OperationID {
		return "", errBrowser
	}
	rs.receipt.ActionUnconfirmed = false
	rs.receipt.Trace = append(rs.receipt.Trace, *trace)
	return "", nil
}
