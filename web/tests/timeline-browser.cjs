// Exercise the production workbench with deterministic owner streams and timeline preconditions.
const assert = require("node:assert/strict");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

async function main() {
  const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost","127.0.0.1","[::1]"].includes(origin.hostname));
  const browser = await chromium.launch({channel:process.env.LAMP_UI_BROWSER_CHANNEL || "chrome"});
  const page = await browser.newPage(); page.setDefaultTimeout(8000);
  const button = name => page.getByRole("button",{name,exact:true});
  const txt = name => page.getByText(name,{exact:true});
  const root = {id:"source",title:"Study",agent_id:"dot-default",agent_version:1,kind:"PRIMARY_DOT",dot_id:"dot",status:"ACTIVE",active_head_seq_no:2,last_seq_no:2,lineage_revision:0};
  const branch = {...root,id:"branch",title:"Alternate",kind:"TASK_SUBSESSION",forked_from_session_id:"source",fork_point_seq_no:1,active_head_seq_no:1,last_seq_no:1};
  const nested={...branch,id:"nested",title:"Nested",forked_from_session_id:"branch"};
  const secondary={...root,id:"secondary",agent_id:"research-companion"};
  const secondaryBranch={...branch,id:"secondary-branch",agent_id:secondary.agent_id,title:"Research branch",forked_from_session_id:secondary.id};
  const sessions={source:root,branch,nested,secondary,"secondary-branch":secondaryBranch}; let forked=false, nestedFork=false, needsAnswer=true, needsApproval=true, missionStreams=0, inFleet=false;
  let sessionStreamsInFleet=0; const errors=[], operations=[], hints=[];
  const checkpoint = {id:"checkpoint",session_id:"source",seq_no:1,kind:"STEP",target_id:"mount-a",target_kind:"CLIENT_EDGE",files_changed_count:1,modified_paths:["notes.txt"]};
  const safety = {...checkpoint,id:"before-restore",seq_no:2,kind:"PRE_REWIND_SAFETY"}; let pendingRestore, staleRequest, stalePreviewRevision;
  let savedOnLostDevice=false, detached=false, recoveryAcknowledgements=0, interruptedCloudRequest;
  let cloudCase="", cloudStops=0;
  const egress = {kind:"hitl_required", interaction_id:"approval-id", call_id:"tool-id", tool_name:"publish",
    risk_reason:"TAINTED_UNTRUSTED_EGRESS_EXFILTRATION_RISK", allowed_decisions:["REJECT"]};
  let needsRetry = true;
  const retry = { ...egress, interaction_id: "retry-id", risk_reason: "uncertain_side_effect_recovery",
    allowed_decisions: ["APPROVE", "REJECT"] };
  function snapshot(pageKey) {
    if (pageKey === "next") return {cursor:"page-two",active_fleet:[],recent_runs:[{run_id:"older",session_id:"source",agent_id:"dot-default",title:"Older run",status:"COMPLETED"}],action_inbox:[]};
    const inbox=[];
    if(needsAnswer)inbox.push({session_id:"source",run_id:"ask",agent_id:"dot-default",interaction:{kind:"ask_user",interaction_id:"i",call_id:"c",question:"Which evidence?",allow_freeform:true}});
    if(needsApproval)inbox.push({session_id:"source",run_id:"approve",agent_id:"dot-default",interaction:egress,args_omitted:true});
    else if (needsRetry) inbox.push({ session_id: "source", run_id: "retry", agent_id: "dot-default",
      interaction: retry, args_omitted: true });
    return {cursor:"cursor-"+inbox.length,active_fleet:[{run_id:"ask",session_id:"source",agent_id:"dot-default",title:"Study",topology:"DIRECT",status:"RUNNING",plan:{completed:2,total:3},tokens_used:12,token_quota:100}],recent_runs:[],action_inbox:inbox,next_page:"next"};
  }
  await page.route("**/bff/v1/**",async route=>{
    try{
      const req=route.request(),u=new URL(req.url()),p=u.pathname.slice(7),m=req.method(),j=v=>route.fulfill({json:v});
      if(p==="/auth/passwordless")return j({access_token:"timeline-test",refresh_token:"refresh"});
      if(p==="/auth/oidc/providers")return j({providers:[]});
      assert.equal(req.headers().authorization,"Bearer timeline-test");
      if(p==="/me")return j({user:{id:"reader",tenant_id:"org"},dot:{id:"dot"},primary_session:root});
      if(p==="/agents")return j([{agent_id:"dot-default",latest_version:1,archetype:"COMPANION"}]);
      if(p==="/agents/dot-default" || p==="/agents/research-companion"){const a=p.split("/").at(-1);return j({definition:{agent_id:a,latest_version:1},version:{agent_id:a,version:1,sandbox_policy:"PERSONAL_COMPUTER"}});}
      if(p==="/me/agents")return j([]);
      if(p==="/inbox")return j({items:[]});
      if(p==="/computer")return j({id:"computer",state:"COLD"});
      if(p==="/subsessions")return j([secondaryBranch,...nestedFork?[branch,nested]:forked?[branch]:[]]);
      if(p==="/mission-control"){inFleet=true;return j(snapshot(u.searchParams.get("page")));}
      if(p==="/mission-control/stream"){
        missionStreams++;const s=snapshot(u.searchParams.get("page"));assert.equal(req.headers()["last-event-id"],s.cursor);
        return route.fulfill({contentType:"text/event-stream",body:"id: "+s.cursor+"\nevent: mission.snapshot\ndata: "+JSON.stringify(s)+"\n\n"});
      }
      if(p==="/runs/ask/respond"){const q=req.postDataJSON();assert.equal(q.call_id,"c");assert.equal(q.freeform,"Use A");needsAnswer=false;return j({});}
      if(p==="/runs/approve")return j({id:"approve",session_id:"source",status:"WAITING_APPROVAL",interaction:{...egress,proposed_args:{scope:"study"}}});
      if(p==="/runs/approve/hitl"){const q=req.postDataJSON();assert.equal(q.interaction_id,"approval-id");assert.equal(q.call_id,"tool-id");assert.equal(q.decision,"REJECT");needsApproval=false;return j({});}
      if (p === "/runs/retry") return j({ id: "retry", session_id: "source", status: "WAITING_APPROVAL",
        interaction: { ...retry, proposed_args: { title: "Study" } } });
      if (p === "/runs/retry/hitl") {
        assert.deepEqual(req.postDataJSON(), { interaction_id: "retry-id", call_id: "tool-id", decision: "REJECT", feedback: "" });
        needsRetry = false;
        return j({});
      }
      const match=p.match(/^\/sessions\/(source|branch|nested|secondary-branch|secondary)(.*)$/);
      if(!match)throw Error("Unexpected "+p);
      const [,sid,sub]=match,s=sessions[sid];
      if(sub==="/prewarm"){hints.push([sid,req.postDataJSON().draft_text]);return route.fulfill({status:204});}
      if(sub===""){inFleet=false;return j(s);}
      if(sub==="/runs"||sub==="/queue")return j([]);
      if(sub==="/edge-mount")return j(detached?{}:{target_mount_id:checkpoint.target_id});
      if(sub==="/im"){
        const rows=[{id:"a",role:"user",modality:"TEXT",text:"First decision",seq_no:1,session_id:sid},
          {id:"b",role:"user",modality:"TEXT",text:"Discarded decision",seq_no:2,session_id:sid}];
        const visible=rows.filter(e=>e.seq_no<=s.active_head_seq_no);
        const after=Number(u.searchParams.get("after_seq"));
        const messages=visible.map((e,i)=>({...e,im_seq:i+1,message_id:"lm_"+sid+"_"+e.id,display:"text"}));
        return j({session_id:sid,lineage_revision:s.lineage_revision,cursor:visible.length,
          more:false,messages:messages.slice(after)});
      }
      if(sub==="/snapshot"){
        const after=Number(u.searchParams.get("after_seq"));const stale=sid==="source"?[
          {session_id:sid,run_id:"old-run",seq_no:1,type:"ui.tool.completed",data:{call_id:"old-call",tool_name:"terminal_discarded_future",result:{status:"OK"}}},
          {session_id:sid,run_id:"old-run",seq_no:2,type:"ui.run.completed",data:{event_id:"old-event"}}]:[];
        return j({events:stale.filter(e=>e.seq_no>after),cursor:stale.at(-1)?.seq_no||0,after_seq:after,more:false});
      }
      if(sub==="/stream"){if(inFleet) sessionStreamsInFleet++;return route.fulfill({contentType:"text/event-stream",body:": ready\n\n"});}
      if(sub==="/rewind/preview"||sub==="/checkpoints"){
        const visible=sid==="source"?checkpoint:{...checkpoint,target_kind:"CLOUD_COMPUTER"};
        const saved=cloudCase==="restore-stop"?{...safety,seq_no:s.active_head_seq_no,session_id:sid,target_kind:"CLOUD_COMPUTER"}:safety;
        const revision=sid==="source" ? stalePreviewRevision ?? s.lineage_revision : s.lineage_revision;
        return j({active_head_seq_no:s.active_head_seq_no,last_seq_no:s.last_seq_no,lineage_revision:revision,items:[visible,saved],workspace_checkpoint:visible});
      }
      if(pendingRestore && sub==="/timeline-operations/"+pendingRestore.operation_id){
        if(cloudCase){
          if(m==="DELETE"){
            assert.equal(u.searchParams.get("acknowledge_uncertain_workspace"),"true");cloudStops++;
            if(cloudCase==="clone-stop" && cloudStops===1)return route.fulfill({status:503,json:{code:"computer_unavailable"}});
            pendingRestore.stage=cloudCase==="clone-completed"?"COMPLETED":"ABORTED";
          }
          return j(pendingRestore);
        }
        if(pendingRestore.kind==="FORK")return j(pendingRestore);
        if(m==="DELETE"){
          if(pendingRestore.stage==="SAFETY_SAVED"){assert(detached);assert.equal(u.searchParams.get("acknowledge_uncertain_workspace"),"true");recoveryAcknowledgements++;}
          pendingRestore.stage="ABORTED";
        }
        return j({...pendingRestore,stage:savedOnLostDevice||pendingRestore.stage==="ABORTED"?pendingRestore.stage:"COMPLETED",safety_checkpoint_id:pendingRestore.stage==="ABORTED"&&!savedOnLostDevice?undefined:safety.id});
      }
      if(staleRequest && sub==="/timeline-operations/"+staleRequest)return route.fulfill({status:404,json:{code:"not_recorded"}});
      if(sub==="/fork"||sub==="/rewind"){
        const q=req.postDataJSON();assert.equal(m,"POST");assert(q.operation_id);
        if(cloudCase){
          assert.equal(sid,"branch");const clone=sub==="/fork";
          pendingRestore={...q,kind:clone?"FORK":"REWIND",session_id:sid,target_seq_no:clone?q.seq_no:q.target_seq_no,stage:clone?"FORKED":"SAFETY_SAVED",checkpoint:{...checkpoint,target_kind:"CLOUD_COMPUTER"},
            child_session_id:clone?(cloudCase==="clone-completed"?"nested":"damaged-clone"):undefined,safety_checkpoint_id:clone?undefined:safety.id};
          return route.fulfill({status:503,json:{code:"computer_interrupted"}});
        }
        if(interruptedCloudRequest && interruptedCloudRequest.operation_id===q.operation_id){
          assert.deepEqual(q,interruptedCloudRequest);return j({...pendingRestore,stage:"COMPLETED",child_session_id:"nested"});
        }
        if(q.expected_revision!==s.lineage_revision || q.expected_head_seq_no!==s.active_head_seq_no){
          assert.equal(staleRequest,undefined,"stale operation was retried");
          assert.equal(q.expected_revision,s.lineage_revision-1);
          assert.equal(q.expected_head_seq_no,s.active_head_seq_no);
          staleRequest=q.operation_id;return route.fulfill({status:409,json:{code:"timeline_changed"}});
        }
        operations.push(q);
        if(q.mode==="WORKSPACE_ONLY" && q.checkpoint_id===checkpoint.id){
          pendingRestore={...q,kind:"REWIND",session_id:sid,stage:savedOnLostDevice?"SAFETY_SAVED":"PENDING",checkpoint};
          if(savedOnLostDevice)pendingRestore.safety_checkpoint_id=safety.id;
          return j(pendingRestore);
        }
        if(sub==="/fork" && sid==="branch" && q.fork_workspace && !interruptedCloudRequest){
          interruptedCloudRequest=q;pendingRestore={...q,target_seq_no:q.seq_no,kind:"FORK",session_id:sid,stage:"FORKED",checkpoint:{...checkpoint,target_kind:"CLOUD_COMPUTER"}};
          nestedFork=true;return route.fulfill({status:503,json:{code:"interrupted"}});
        }
        if(sub==="/fork"){forked=true;if(sid==="branch"){assert.equal(q.fork_workspace,true);nestedFork=true;}}else if(q.mode!=="WORKSPACE_ONLY"){s.lineage_revision++;s.active_head_seq_no=q.target_seq_no;}
        return j({operation_id:q.operation_id,session_id:sid,target_seq_no:q.seq_no??q.target_seq_no,stage:"COMPLETED",child_session_id:sub==="/fork"?(sid==="branch"?"nested":"branch"):undefined});
      }
      throw Error("Unexpected "+p);
    }catch(e){if(/closed|already handled/.test(e.message))return;errors.push(e.message);await route.abort().catch(()=>{});}
  });
  try {
    await page.clock.install();
    await page.goto(origin.href);await page.getByLabel("Workspace handle").fill("mission");await button("Enter workspace").click();
    await txt("First decision").waitFor(); await button("Mission Control").click();await txt("2/3 steps").waitFor();
    await require("./trace-tree.cjs")(page);
    await page.getByLabel("Additional answer").fill("Use A");await button("Send answer").click();await txt("Which evidence?").waitFor({state:"detached"});
    const warning=page.locator(".fleet-inbox .security-warning[role=alert]");
    await warning.waitFor();
    assert.match(await warning.innerText(),/Check the destination/);
    assert.equal(await button("Reject").count(),0);
    await button("Review request").click();
    await txt("Review publish").waitFor();
    assert.match(await warning.innerText(),/SECURITY WARNING/);
    assert.equal(await button("Approve").count(),0);
    assert.match(await page.getByLabel("Proposed arguments").innerText(),/study/);
    await button("Reject").click();
    await page.locator(".fleet-inbox .recovery-warning[role=alert]").waitFor();
    assert.equal(await button("Approve retry").count(), 0);
    await button("Review request").click();
    await button("Approve retry").waitFor();
    assert(await button("Approve retry").isDisabled());
    assert.equal(await button("Edit arguments").count(), 0);
    await button("Reject").click();await txt("No pending decisions.").waitFor();assert(missionStreams>=1);assert.equal(sessionStreamsInFleet,0);
    await button("Next page").click();await txt("Older run").waitFor();await button("Previous page").click();await txt("2/3 steps").waitFor();
    await button("Open session").click();await txt("First decision").waitFor();
    await button("Fork from here").first().click();const fork=page.getByRole("dialog",{name:"Fork branch"});
    await fork.getByRole("button",{name:"Fork branch"}).click();await page.getByRole("heading",{name:"Alternate"}).waitFor();
    await button("Fork from here").first().click();await fork.getByLabel("Include isolated cloud workspace").check();await fork.getByLabel("Copy the checkpoint into the new branch.").check();
    await fork.getByRole("button",{name:"Fork branch"}).click();await fork.getByRole("button",{name:"Check status"}).click();await fork.getByRole("button",{name:"Resume operation"}).click();
    await page.getByRole("heading",{name:"Nested"}).waitFor();
    await page.getByLabel("Switch branch").selectOption("source");await txt("Discarded decision").waitFor();
    await button("Rewind to here").first().click();const rewind=page.getByRole("dialog",{name:"Rewind session"});
    await rewind.getByText("notes.txt",{exact:true}).waitFor(); await rewind.getByLabel("Files only").check();
    assert.equal(await rewind.getByRole("button",{name:"Rewind session"}).isEnabled(),false);
    await rewind.getByLabel("Conversation only").check();await rewind.getByRole("button",{name:"Rewind session"}).click();
    await button("Redo").waitFor();await txt("Discarded decision").waitFor({state:"detached"});
    await button("Computer").click();await page.getByLabel("Cloud computer").getByText("Computer actions from this conversation appear here.").waitFor();
    assert.equal(await page.getByText(/terminal discarded future/i).count(),0);await button("Close cloud computer").click();
    await button("Redo").click();await page.getByRole("dialog").getByRole("button",{name:"Redo conversation"}).click();
    await txt("Discarded decision").waitFor();assert.deepEqual(operations.map(x=>x.mode||"fork"),["fork","fork","CONVERSATION_ONLY","CONVERSATION_ONLY"]);
    await button("Rewind to here").first().click();await rewind.getByLabel("Files only").check();
    await rewind.getByLabel("Request a local restore for review on my paired device.").check();await rewind.getByRole("button",{name:"Rewind session"}).click();
    await txt("Confirm on your paired device").waitFor();await rewind.getByRole("button",{name:"Close"}).click();
    await button("Last timeline operation").click();await button("Check status").click();await button("Undo file restore").click();
    const undo=page.getByRole("dialog",{name:"Restore pre-rewind files"});
    await undo.getByLabel("Request a local restore for review on my paired device.").check();
    await undo.getByRole("button",{name:"Restore pre-rewind files"}).click();await undo.waitFor({state:"detached"});
    assert.equal(operations.at(-1).target_seq_no,safety.seq_no);assert.equal(operations.at(-1).checkpoint_id,safety.id);
    await button("Rewind to here").first().click();await rewind.getByLabel("Files only").check();await rewind.getByLabel("Request a local restore for review on my paired device.").check();
    await rewind.getByRole("button",{name:"Rewind session"}).click();await button("Cancel pending operation").click();
    await txt("This operation was aborted.").waitFor();await rewind.getByRole("button",{name:"Close"}).click();
    // Serve one consistent but outdated preview. Changing the session itself
    // would also remount the thread when the independent session poll runs.
    assert(root.lineage_revision>0);
    stalePreviewRevision=root.lineage_revision-1;
    await button("Rewind to here").first().click();await rewind.getByLabel("Conversation only").waitFor();
    stalePreviewRevision=undefined;
    await rewind.getByRole("button",{name:"Rewind session"}).click();await page.getByRole("alert").filter({hasText:"timeline_changed"}).waitFor();
    await button("Check status").click();
    await rewind.getByLabel("Conversation only").waitFor();await rewind.getByRole("button",{name:"Close"}).click();
    assert.equal(operations.length,7,"stale request did not apply or retry");
    savedOnLostDevice=true;
    await button("Rewind to here").first().click();await rewind.getByLabel("Files only").check();await rewind.getByLabel("Request a local restore for review on my paired device.").check();
    await rewind.getByRole("button",{name:"Rewind session"}).click();await txt("Confirm on your paired device").waitFor();
    assert.equal(await button("Abandon restore").count(),0);detached=true;await button("Check status").click();
    await txt("Original mount detached").waitFor();assert.equal(await button("Abandon restore").isEnabled(),false);
    await rewind.getByLabel("I understand the local disk state is unknown.").check();await button("Abandon restore").click();
    await txt("Operation abandoned. The local disk state is unknown.").waitFor();assert.equal(recoveryAcknowledgements,1);await rewind.getByRole("button",{name:"Close"}).click();
    const composer=page.getByLabel("Message",{exact:true});
    // Switch just before the 350 ms debounce, even on a busy browser host.
    // Playwright's own time to locate and click a branch is not typing time.
    const now = await page.evaluate(() => Date.now());
    await page.clock.pauseAt(new Date(now + 5000));
    await composer.fill("Abandoned on source");
    await page.clock.fastForward(349);
    await page.getByRole("button",{name:/Research branch/}).click();
    await page.getByRole("heading",{name:"Research branch"}).waitFor();
    assert.equal(await composer.inputValue(),"");
    await page.clock.fastForward(1);
    assert.deepEqual(hints, []);
    const hint=page.waitForResponse(r=>r.url().endsWith("/sessions/secondary-branch/prewarm"));
    await composer.fill("Draft on research branch");
    await page.clock.fastForward(349);
    assert.deepEqual(hints, []);
    await page.clock.fastForward(1);
    await hint;
    assert.deepEqual(hints,[["secondary-branch","Draft on research branch"]]);
    await page.clock.resume();
    await page.getByLabel("Switch branch").selectOption(secondary.id);
    await page.getByRole("heading",{name:"Research Companion"}).waitFor();
    await button("Alternate").click();await page.getByRole("heading",{name:"Alternate"}).waitFor();
    await button("Permissions").click();
    await page.getByLabel("Disable computer").check();
    await composer.fill("Keep the workspace asleep");
    async function interruptClone() {
      await button("Fork from here").first().click();await fork.getByLabel("Include isolated cloud workspace").check();await fork.getByLabel("Copy the checkpoint into the new branch.").check();
      await fork.getByRole("button",{name:"Fork branch"}).click();await button("Check status").click();
    }
    cloudCase="clone-stop";await interruptClone();assert.equal(await button("Abandon clone").isEnabled(),false);
    const cloneConsent=fork.getByLabel("Archive the child branch if its clone is incomplete.");
    await cloneConsent.check();await button("Abandon clone").click();await page.getByRole("alert").filter({hasText:"ask your administrator"}).waitFor();
    assert.equal(await txt("Clone abandoned. The incomplete branch is archived.").count(),0);
    await button("Check status").click();assert.equal(await cloneConsent.isChecked(),false);
    await cloneConsent.check();await button("Abandon clone").click();await txt("Clone abandoned. The incomplete branch is archived.").waitFor();
    await fork.getByRole("button",{name:"Close"}).click();assert.equal(await page.getByLabel("Switch branch").inputValue(),"branch");
    cloudCase="restore-stop";await button("Rewind to here").first().click();await rewind.getByLabel("Files only").check();await rewind.getByLabel("Restore the checkpoint files in this workspace.").check();
    await rewind.getByRole("button",{name:"Rewind session"}).click();await button("Check status").click();assert.equal(await button("Abandon restore").isEnabled(),false);
    await rewind.getByLabel("I understand the cloud workspace may contain partial changes.").check();await button("Abandon restore").click();
    await txt("Restore abandoned. Inspect the cloud workspace or recover the pre-rewind files.").waitFor();await rewind.getByRole("button",{name:"Close"}).click();
    await button("Last timeline operation").click();await button("Check status").click();await button("Undo file restore").click();
    await undo.getByLabel("Restore the checkpoint files in this workspace.").waitFor();await undo.getByRole("button",{name:"Close"}).click();
    cloudCase="clone-completed";await interruptClone();await cloneConsent.check();await button("Abandon clone").click();
    await page.getByRole("heading",{name:"Nested"}).waitFor();assert.equal(cloudStops,4);
    assert.equal(hints.length,1,"computer-disabled draft triggered prewarming");
    assert.deepEqual(errors,[]);console.log("Mission Control and timeline browser checks passed");
  } finally {await browser.close();}
}
main().catch(e=>{console.error(e);process.exitCode=1;});
