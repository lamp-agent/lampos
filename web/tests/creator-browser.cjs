// Default BFF fixture. --live uses a disposable persistent instance with the
// evolution worker and local model fixture. --personal reads its ticket on stdin.
const assert = require("node:assert/strict");
const { createHash, randomUUID } = require("node:crypto");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

const live = process.argv.includes("--live");
const agent = live ? "quality-" + randomUUID().slice(0,8) : "support-triage";
const appName = "Support desk";
const correction = "Distinguish billing problems from sign-in problems.";
const followups = ["The two charges are still pending.", "Which support queue should review my invoice?"];
const turnChecks = [
  {turn:1,answer:"BILL",grader:"contains"},
  {turn:2,answer:"BILLING",grader:"exact"},
];
const remoteTools = ["lookup_invoice","check_refund"].map(name=>({
  name,parameters_schema:{type:"object",properties:{id:{type:"integer"}}},
  description:"Offline fixture",untrusted_output:true,
}));
const toolCalls = [
  {turn:1,name:"lookup_invoice",arguments:'{ "id": 7 }',result:'{"status":"pending"}'},
  {turn:2,stage:1,name:"check_refund",arguments:'{"id":7}',result:'{"issued":false}'},
  {turn:2,stage:2,name:"check_refund",arguments:'{"id":7.00}',result:'{"issued":true}'},
];
const refundRule = first => ({
  initial:{refund:"open"},expected:{refund:"issued"},expected_effects:{receipt:1},
  transitions:[{fixture:first,set:{refund:"pending"}},{fixture:3,when:{refund:"pending"},set:{refund:"issued"},effects:["receipt"]}],
});
const sha = value => createHash("sha256").update(value).digest("hex");
const personal = process.argv.includes("--personal");
const base = "/bff/v1/agents/" + agent;
const apps = "/bff/v1/developer/apps";
const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
const noRatings = {incorrect_answer:0,wrong_tool:0,missed_context:0,incomplete_task:0,slow_response:0,unclassified:0};

async function fixture(page) {
  const primary = {id:"main",agent_id:"dot-default",agent_version:1,dot_id:"dot",kind:"PRIMARY_DOT",status:"ACTIVE"};
  const lumi = {agent_id:primary.agent_id,latest_version:1,archetype:"COMPANION",status:"ACTIVE",visibility:"SYSTEM"};
  const catalog = [lumi];
  const stamp = "2026-10-15T10:00:00Z";
  const campaigns = Array.from({length:8},()=>randomUUID());
  const trial = {business_traffic:true,baseline_runs:12,candidate_runs:8,feedback:{
    baseline:{...noRatings,slow_response:3},candidate:{...noRatings,wrong_tool:2},
  },outcomes:{
    baseline:{succeeded:8,failed:1,duplicate:0,unintended:0,human_handoff:1,pending:2},
    candidate:{succeeded:8,failed:0,duplicate:0,unintended:0,human_handoff:0,pending:0},
  },briefings:{
    requires_publish:true,requires_suppress:true,
    baseline:{pending:0,failed:2,true_positives:18,false_positives:2,true_negatives:14,false_negatives:3,
      content_correct:16,content_incorrect:2},
    candidate:{pending:3,failed:0,true_positives:12,false_positives:1,true_negatives:10,false_negatives:2},
  }};
  const app = {app_id:"dev-"+randomUUID(), agent_id:agent, status:"ACTIVE", revision:1,created_at:stamp,updated_at:stamp};
  const jobs = [], sets = [];
  let operation, submitted, definition, version, policy={enabled:false,mode:"DISABLED",allowed_targets:[]};
  await page.route("**/bff/v1/**",async route=>{
    const r=route.request(), path=new URL(r.url()).pathname;
    const method=r.method(), data=()=>r.postDataJSON();
    const send=(json,status=200)=>route.fulfill({json,status});
    const empty=()=>route.fulfill({status:204});
    if (path.endsWith("/auth/oidc/providers")) return send({providers:[]});
    if (path.endsWith("/auth/passwordless")) return send({access_token:"fixture",refresh_token:"fixture-refresh"});
    assert.equal(r.headers().authorization,"Bearer fixture");
    if (path.endsWith("/me")) return send({user:{id:"owner",tenant_id:"test"},dot:{id:"dot"},primary_session:primary});
    if (path==="/bff/v1/agents") {
      if (method==="GET") return send(catalog);
      const body=data();
      definition={...lumi,owner_user_id:"owner",agent_id:agent,archetype:body.archetype,visibility:body.visibility};
      version={...body.version,agent_id:agent,version:1,remote_tools:remoteTools};
      catalog.push(definition);
      return send({definition,version},201);
    }
    if (path===base) return send({definition,version});
    if (path===base+"/versions") {
      assert.equal(r.headers()["if-match"],'"1"');
      assert.deepEqual(data().remote_tools,remoteTools,"editing a blueprint must preserve its published tools");
      version={...data(),agent_id:agent,version:2};
      definition.latest_version=2;
      return send({definition,version},201);
    }
    if (path.endsWith("/agents/dot-default")) return send({definition:lumi,version:{
      agent_id:lumi.agent_id,version:1,harness_defaults:{max_recent_turns:10},mounted_skills:[],handoff_agent_ids:[],
      tool_policy:{always_loaded_tools:[],allowed_tools:[],allowed_mcp_servers:[]},
    }});
    if (path.endsWith("/sessions/main")) return send(primary);
    if (path.endsWith("/snapshot")) return send({events:[],after_seq:0,cursor:0,more:false});
    if (path.endsWith("/stream")) return route.fulfill({contentType:"text/event-stream",body:": ready\n\n"});
    if (path===base+"/eval-suites") {
      if (method==="GET") return send({items:sets.map(({cases,...rest})=>rest)});
      const body=data();
      assert.equal(body.expected_version,0);
      assert.equal(body.cases.length,3);
      assert.equal(body.cases[0].correction,correction);
      assert.deepEqual(body.cases[0].followups,followups);
      assert.deepEqual(body.cases[0].turn_checks,turnChecks);
      assert(!Object.hasOwn(body.cases[1],"turn_checks"));
      assert.deepEqual(body.cases[0].tool_calls,toolCalls);
      assert.deepEqual(body.cases[0].state_check,refundRule(2));
      assert(body.cases.every(row => !Object.hasOwn(row,"stateText")));
      assert(body.cases.slice(0,2).every(row=>!Object.hasOwn(row,"expect_no_tool_calls")));
      assert.equal(body.cases[2].expect_no_tool_calls,true);
      assert(!Object.hasOwn(body.cases[2],"tool_calls"));
      assert.deepEqual(body.cases[2].turn_checks,[{turn:1,grader:"exact",answer:"OTHER"}]);
      assert.equal(body.cases[2].grader,"contains");
      assert(!Object.hasOwn(body.cases[1],"tool_calls"));
      assert(!Object.hasOwn(body.cases[1],"followups"));
      assert(!Object.hasOwn(body.cases[1],"correction"));
      assert(body.cases.every(row=>!Object.hasOwn(row,"event_payload")&&!Object.hasOwn(row,"expect_suppressed")));
      assert.match(body.operation_id,/^[a-f0-9-]{36}$/);
      const ref={version:1,sha256:sha(JSON.stringify(body.cases)),case_count:3,created_at:stamp};
      sets.push({...ref,cases:body.cases});
      return send(ref,201);
    }
    if (path===base+"/eval-suites/1") return send(sets[0]);
    if (path===base+"/eval-jobs") {
      if (method==="GET") {
        const items=jobs.map(({cases,...rest})=>rest);
        // Completion can commit between requests for the list and the report.
        if (items.length===7) Object.assign(items[0],{status:"RUNNING",completed:2,passed:2});
        return send({items});
      }
      const body=data();
      assert.equal(body.suite_sha256,sets[0].sha256);
      assert.equal(body.agent_version,2);
      if (!operation) {operation=body.operation_id;return send({code:"busy"},503);}
      if (!jobs.length) assert.equal(body.operation_id,operation,"retry must reuse the evaluation operation");
      const job={job_id:randomUUID(),agent_id:agent,agent_version:2,suite_sha256:sets[0].sha256,suite_version:1,
        status:"COMPLETED",created_at:stamp,updated_at:stamp,completed:3,passed:3,failed:0,errors:0,total:3,
        cases:sets[0].cases.map(x=>({id:x.id,status:"PASSED",output:x.answer,steps:1,elapsed_ms:53,model:"fixture",
          input_tokens:112,cached_tokens:32,output_tokens:6,cost_micros:307}))};
      if (!jobs.length) {
        Object.assign(job.cases[0],{tool_calls_expected:3,tool_calls_observed:3,tool_calls_matched:3,tool_calls_premature:0,checked_turns:[1,2],
          continuation_mode:"checkpoint",replayed_batches:4,state_matched:true,effects_matched:true});
        job.cases[1].reasoning_effort="high";
        Object.assign(job.cases[2],{tool_calls_expected:0,checked_turns:[1],continuation_mode:"checkpoint",replayed_batches:0});
        const previous=structuredClone(job);
        previous.job_id=randomUUID(); previous.agent_version=1; previous.passed=0; previous.failed=3;
        Object.assign(previous.cases[0],{status:"FAILED",error_code:"tool_calls_mismatch",tool_calls_observed:2,
          tool_calls_matched:1,tool_calls_premature:1,failed_turns:[2],replayed_batches:0,state_matched:false,effects_matched:false});
        previous.cases[1].status="FAILED"; previous.cases[1].output="OTHER";
        previous.cases[1].reasoning_effort="low";
        previous.cases[1].error_code="answer_mismatch";
        previous.cases[1].cost_micros=0;
        delete previous.cases[2].cost_micros;
        Object.assign(previous.cases[2],{status:"FAILED",error_code:"tool_calls_mismatch",tool_calls_observed:1});
        previous.cases[2].model="<img alt='not rendered' />";
        const disabled = structuredClone(previous);
        disabled.job_id=randomUUID();
        disabled.cases[0].continuation_mode="disabled";
        const missing=structuredClone(job);
        missing.job_id=randomUUID();
        delete missing.cases[2].tool_calls_expected; // Simulate an intermediary dropping a measured zero.
        const unmeasured=structuredClone(job);
        Object.assign(unmeasured,{job_id:randomUUID(),passed:2,errors:1});
        unmeasured.cases[2]={id:"feedback",status:"ERROR",steps:0,elapsed_ms:1,error_code:"tool_configuration_invalid"};
        const missingStage=structuredClone(job);
        missingStage.job_id=randomUUID();
        delete missingStage.cases[0].tool_calls_premature;
        jobs.push(previous,disabled,missing,unmeasured,missingStage,{...job,job_id:randomUUID(),suite_sha256:sha("different dataset")});
      } else {
        assert.notEqual(operation,body.operation_id);
        Object.assign(job,{status:"RUNNING",passed:0,completed:0,cases:[]});
      }
      jobs.unshift(job);
      return send({...job,cases:[],completed:0,passed:0,status:"QUEUED"},202);
    }
    if (path.startsWith(base+"/eval-jobs/")) {
      const job=jobs.find(j=>path.endsWith(j.job_id));
      if (method==="DELETE") {job.status="CANCELED";return empty();}
      return send(job);
    }
    if (path===base+"/evolution/policy") {
      if (method==="PUT") policy=data();
      return send(policy);
    }
    if (path===base+"/evolution/trigger") {
      assert.match(r.headers()["idempotency-key"],/^[a-f0-9-]{36}$/);
      assert.deepEqual(data(),{suite_version:1,suite_sha256:sets[0].sha256});
      submitted=true;return send({},202);
    }
    if (path===base+"/evolution/campaigns") return send(!submitted ? [] : [{
      campaign_id:campaigns[0],agent_id:agent,rollout_status:"CANARY_ACTIVE",policy,created_at:stamp,
      baseline_version:2,winning_version:3,trial,
    },{
      campaign_id:campaigns[1],agent_id:agent,rollout_status:"PROMOTED",policy,created_at:"2026-10-13T09:00:00Z",
      agent_suite:{version:1,sha256:sets[0].sha256,case_count:3,created_at:"2026-10-12T09:00:00Z",diagnostic_only:false},
      baseline_version:1,winning_version:2,business_feedback_count:21,
      business_feedback_reasons:{slow_response:1,wrong_tool:4,incorrect_answer:6,incomplete_task:2,missed_context:3,
        false_positive:2,false_negative:1,incorrect_briefing:1},
    },{
      campaign_id:campaigns[2],agent_id:agent,rollout_status:"REJECTED",policy,created_at:stamp,
      baseline_version:1,business_feedback_count:0,reason:"creator_suite_requires_two_distinct_conversations",
      agent_suite:{version:1,sha256:sha("duplicate"),case_count:2,created_at:stamp,diagnostic_only:true},
      diagnosis_summary:"Baseline v1 passed 2 of 2 cases on all three trials.",
    },{
      campaign_id:campaigns[3],agent_id:agent,rollout_status:"REJECTED",policy,created_at:stamp,
      baseline_version:1,business_feedback_count:3,
    },{
      campaign_id:campaigns[4],agent_id:agent,rollout_status:"REJECTED",policy,created_at:stamp,
      baseline_version:1,business_feedback_count:4,business_feedback_reasons:{wrong_tool:1,untrusted_category:1},
    },{
      campaign_id:campaigns[5],agent_id:agent,rollout_status:"REJECTED",policy,created_at:stamp,
      baseline_version:1,business_feedback_count:65,business_feedback_reasons:{slow_response:1},
    },{
      campaign_id:campaigns[6],agent_id:agent,rollout_status:"REJECTED",policy,created_at:stamp,
      baseline_version:2,business_feedback_count:5,business_feedback_reasons:{wrong_tool:4,missed_context:1},
      reason:"business_feedback_not_reproduced",
      diagnosis_summary:"Baseline v2 did not reproduce missed context in the training cases.",
    },{
      campaign_id:campaigns[7],agent_id:agent,rollout_status:"REJECTED",policy,created_at:stamp,
      baseline_version:2,business_feedback_count:1,business_feedback_reasons:{false_positive:1},
      reason:"briefing_feedback_not_reproduced",
      diagnosis_summary:"Baseline v2 did not reproduce unwanted alerts in the training cases.",
    }]);
    if (path===apps) {
      if (method==="GET") return send({apps:app.name ? [app] : []});
      const body=data();
      assert.deepEqual(Object.keys(body).sort(),["agent_id","api_key_sha256","canary_enabled","name"]);
      assert.equal(body.agent_id,agent);assert.equal(body.canary_enabled,false);
      app.name=body.name;return send(app,201);
    }
    if (path.startsWith(apps+"/")) {
      assert.equal(r.headers()["if-match"],'"'+app.revision+'"');
      app.revision++;
      if (method==="DELETE") { app.status="DISABLED"; return empty(); }
      assert.deepEqual(Object.keys(data()),["api_key_sha256"]);
      return send(app);
    }
    return send([]);
  });
  return trial;
}

async function liveCanary(page,trial,checkWidth) {
  const canary=page.getByRole("region",{name:"Canary progress"});
  const ratings=canary.getByRole("table",{name:"Live negative ratings"});
  const outcomes=canary.getByRole("table",{name:"Business outcomes"});
  const row=reason=>ratings.getByRole("row").filter({hasText:reason}).getByRole("cell");
  const reviews=canary.getByRole("region",{name:"Live briefing reviews"});
  const publish=reviews.getByRole("region",{name:"Expected briefing"});
  const suppress=reviews.getByRole("region",{name:"Expected silence"});
  const content=reviews.getByRole("region",{name:"Briefing content"});
  const refresh=page.getByRole("region",{name:"Evolution Lab",exact:true}).getByRole("button",{name:"Refresh",exact:true});
  await reviews.getByText(/Promotion paused/).waitFor();
  assert.match(await canary.textContent(),/12 Q&A runs/);
  assert.match(await canary.textContent(),/8 Q&A runs/);
  assert.deepEqual(await ratings.getByRole("rowheader").allTextContents(),
    ["All negative ratings","Incorrect answer","Wrong tool","Missed context","Incomplete task","Slow response","Unclassified"]);
  assert.deepEqual(await row("All negative ratings").allTextContents(),["25% (3 / 12)","25% (2 / 8)"]);
  assert.deepEqual(await row("Wrong tool").allTextContents(),["0% (0 / 12)","25% (2 / 8)"]);
  assert.deepEqual(await row("Slow response").allTextContents(),["25% (3 / 12)","0% (0 / 8)"]);
  assert.deepEqual(await outcomes.getByRole("row").filter({hasText:"Failure rate"}).getByRole("cell").allTextContents(),
    ["20% (2 / 10)","0% (0 / 8)"]);
  await canary.getByText(/Pending results block promotion/).waitFor();
  await canary.getByText(/New rooms in participating apps/).waitFor();
  Object.assign(trial,{enrollment_closed_at:"2026-01-05T12:24:13.506291Z",deadline:"2026-01-06T13:24:13.506291+01:00"});
  await refresh.click();
  await canary.getByText(/Enrollment closed/).waitFor();
  assert.equal(await canary.getByText(/New rooms in participating apps/).count(),0);
  assert.equal(await canary.locator('time[datetime="'+trial.enrollment_closed_at+'"]').count(),1);
  assert.equal(await canary.locator('time[datetime="'+trial.deadline+'"]').count(),1);
  await canary.getByText(/Pending results block promotion/).waitFor();
  assert.match(await publish.textContent(),/21 \/ 20 reviewed/);
  assert.match(await publish.textContent(),/14 \/ 20 reviewed/);
  assert.match(await suppress.textContent(),/16 \/ 20 reviewed/);
  assert.match(await suppress.textContent(),/11 \/ 20 reviewed/);
  assert.match(await suppress.textContent(),/False alarms 1/);
  assert.match(await publish.textContent(),/Missed 3/);
  assert.match(await reviews.textContent(),/Candidate · 3 pending decisions · 0 failed/);
  assert.match(await content.textContent(),/Error rate · 11.1%.*2 incorrect · 18 reviewed · 0 pending/);
  assert.match(await content.textContent(),/No reviews yet.*正文错 0 · 已复核 0 · 待补评 12/);
  assert.match(await reviews.textContent(),/Failed runs affect health checks/);
  assert.equal(await reviews.getByRole("progressbar").count(),4);
  await checkWidth(320);
  assert(await ratings.evaluate(node=>node.scrollWidth<=node.clientWidth+1));
  assert(await reviews.evaluate(node=>node.scrollWidth<=node.clientWidth+1));
  await checkWidth(1360);
  if (process.env.LAMP_REVIEW_SCREENSHOT) {
    await page.setViewportSize({width:1550,height:1280});
    await page.evaluate(()=>document.fonts.ready);
    await canary.screenshot({path:process.env.LAMP_REVIEW_SCREENSHOT,animations:"disabled"});
  }
  trial.briefings.requires_suppress=false;
  trial.outcomes.candidate.duplicate=1;
  Object.assign(trial.briefings.candidate,{pending:0,content_correct:9,content_incorrect:1});
  await refresh.click();
  await suppress.getByText(/Regression check only/).waitFor();
  await canary.getByText(/Duplicate or unintended candidate actions/).waitFor();
  delete trial.outcomes.baseline.failed;
  assert.equal(await suppress.getByRole("progressbar").count(),0);
  assert.equal(await publish.getByRole("progressbar").count(),2);
  assert.equal(await reviews.getByText(/Promotion paused/).count(),1,"pending content alone blocks promotion");
  assert.match(await content.textContent(),/Error rate · 10%.*正文错 1 · 已复核 10 · 待补评 2/);
  assert.match(await suppress.textContent(),/11 reviewed/);
  await checkWidth(320);
  trial.briefings.candidate.content_correct=11;
  await refresh.click();
  await content.getByText("Error rate · 8.3%",{exact:true}).waitFor();
  await canary.getByText(/Business outcomes unavailable/).waitFor();
  delete trial.outcomes;
  delete trial.enrollment_closed_at;
  delete trial.deadline;
  assert.equal(await reviews.getByText(/Promotion paused/).count(),0);
  trial.briefings.baseline.content_correct=17;
  await refresh.click();
  await canary.getByText(/Live briefing reviews unavailable/).waitFor();
  delete trial.briefings;
  trial.candidate_runs=0;
  trial.feedback.candidate={...noRatings};
  trial.feedback.baseline={...noRatings,unclassified:1};
  await refresh.click();
  await canary.getByText(/Live briefing reviews unavailable/).waitFor({state:"detached"});
  assert.equal(await reviews.count(),0);
  assert.equal(await canary.getByRole("progressbar").count(),2);
  assert.deepEqual(await row("Unclassified").allTextContents(),["8.3% (1 / 12)","No runs"]);
  delete trial.feedback.baseline.incorrect_answer;
  await refresh.click();
  const unavailable=canary.getByText(/Live negative ratings unavailable/);
  await unavailable.waitFor();
  assert.equal(await ratings.count(),0);
  delete trial.feedback;
  await refresh.click();
  await unavailable.waitFor({state:"detached"});
  assert.equal(await ratings.count(),0,"older services omit trial feedback");
  await checkWidth(1360);
}

async function eventBriefings(page,button,field,checkWidth) {
  const stamp="2026-10-17T09:00:00Z";
  const jobs=[];
  const pending={total:2,pending:2,errors:0,unknown:0,true_positives:0,true_negatives:0,false_positives:0,false_negatives:0,
    recall:null,false_positive_rate:null,miss_rate:null};
  let suite, cases;
  await page.route("**"+base+"/eval-suites",async route=>{
    if (route.request().method()==="GET") return route.fulfill({json:{items:suite?[suite]:[]}});
    const body=route.request().postDataJSON();
    cases=body.cases;
    assert.equal(body.expected_version,0);
    assert.equal(cases.length,2);
    for (const row of cases) {
      assert.equal(typeof row.event_payload,"string");
      assert(!["turn_checks","followups","tool_calls","expect_no_tool_calls","savedEvent"].some(key=>Object.hasOwn(row,key)));
    }
    assert.equal(cases[0].expect_suppressed,undefined);
    assert.equal(cases[0].grader,"contains");
    assert.equal(cases[0].answer,"demo-42");
    assert.equal(cases[1].expect_suppressed,true);
    assert.equal(cases[1].grader,"exact");
    assert.equal(cases[1].answer,"");
    suite={version:1,sha256:sha(JSON.stringify(cases)),case_count:2,created_at:stamp,diagnostic_only:false};
    return route.fulfill({json:suite,status:201});
  });
  await page.route("**"+base+"/eval-suites/1",route=>route.fulfill({json:{...suite,cases}}));
  await page.route("**"+base+"/eval-jobs",async route=>{
    if (route.request().method()==="GET") return route.fulfill({json:{items:jobs.map(({cases,event_metrics,...job})=>job)}});
    assert.equal(route.request().postDataJSON().suite_sha256,suite.sha256);
    const current={job_id:randomUUID(),agent_id:agent,agent_version:2,suite_version:1,suite_sha256:suite.sha256,
      status:"COMPLETED",total:2,completed:2,passed:2,failed:0,errors:0,created_at:stamp,updated_at:stamp,
      cases:cases.map(row=>({id:row.id,status:"PASSED",model:"fixture",steps:1,elapsed_ms:55,
        event_decision:row.expect_suppressed?"suppress":"publish",
        output:row.expect_suppressed?"never-display-suppressed":"demo-42 部署受阻"}))};
    const prior=structuredClone(current);
    Object.assign(prior,{job_id:randomUUID(),agent_version:1,passed:0,failed:2});
    Object.assign(prior.cases[0],{event_decision:"suppress",output:"never-display-suppressed"});
    Object.assign(prior.cases[1],{event_decision:"publish",output:"demo-42 已恢复"});
    for (const row of prior.cases) Object.assign(row,{status:"FAILED",error_code:"event_decision_mismatch"});
    const missing=structuredClone(prior);
    missing.job_id=randomUUID();
    delete missing.cases[0].event_decision;
    current.event_metrics={...pending,pending:0,true_positives:1,true_negatives:1,recall:1,miss_rate:0,false_positive_rate:0};
    prior.event_metrics={...pending,pending:0,false_positives:1,false_negatives:1,recall:0,miss_rate:1,false_positive_rate:1};
    const partial=structuredClone(prior);
    partial.job_id=randomUUID();
    Object.assign(partial.cases[0],{event_decision:"publish",error_code:"required_text_missing",output:"Deployment blocked"});
    delete partial.cases[1].event_decision;
    partial.event_metrics={...pending,pending:0,unknown:1,true_positives:1,recall:1,miss_rate:0};
    const malformed=structuredClone(prior);
    malformed.job_id=randomUUID();
    malformed.event_metrics.recall=1;
    jobs.push(current,prior,missing,partial,malformed);
    return route.fulfill({json:{...current,status:"QUEUED",passed:0,completed:0,cases:[],event_metrics:pending},status:202});
  });
  await page.route("**"+base+"/eval-jobs/*",route=>route.fulfill({
    json:jobs.find(job=>route.request().url().endsWith(job.job_id)),
  }));
  await button("Quality Studio").click();
  await button("Create test set").click();
  await button("Load briefing examples").click();
  assert.match(await field("Briefing instructions").inputValue(),/deployment/);
  const payload=field("Synthetic event"), first=await payload.inputValue();
  await button("Cancel edit").click();
  await button("Create test set").click();
  await button("加载中文简报示例").click();
  assert.match(await field("Briefing instructions").inputValue(),/部署受阻/);
  assert.equal(await payload.inputValue(),first);
  const coverage=page.getByRole("status",{name:"Conversation coverage"});
  await payload.fill('{ "status":"recovered", "deployment":"demo-42" }');
  assert.match(await coverage.textContent(),/Diagnostic only/);
  for (const invalid of ["","[]",'{"a":1,"a":2}',JSON.stringify({text:"界".repeat(1364)})]) {
    await payload.fill(invalid);
    await button("Publish test set").click();
    await page.getByRole("alert").filter({hasText:"JSON object within 4,096 bytes"}).waitFor();
  }
  await payload.fill(first);
  assert.match(await coverage.textContent(),/2 distinct conversations/);
  assert.equal(await button("Add follow-up").count(),0);
  assert.equal(await button("Add tool call").count(),0);
  assert.equal(await field("Expect no tool calls").count(),0);
  await field("Case type").selectOption("conversation");
  await button("Add follow-up").click();
  assert(!await field("Case type").isEnabled());
  await button("Remove follow-up 1").click();
  await field("Case type").selectOption("event");
  assert.equal(await payload.inputValue(),first);
  await button("Stay silent").click();
  assert.equal(await field("Expected answer").count(),0);
  await button("Publish briefing").click();
  assert.equal(await field("Expected answer").inputValue(),"demo-42");
  await checkWidth(320);
  await button("deployment-recovered").click();
  const second=await payload.inputValue();
  await button("Publish briefing").click();
  await field("Scoring rule").selectOption("contains");
  await field("Expected answer").fill("not-on-wire");
  await button("Stay silent").click();
  await button("Publish test set").click();
  await button("Review and edit").click();
  assert.equal(await payload.inputValue(),first);
  await button("deployment-recovered").click();
  assert.equal(await payload.inputValue(),second);
  assert.equal(await button("Stay silent").getAttribute("aria-pressed"),"true");
  assert.equal(await field("Scoring rule").count(),0);
  await button("Cancel edit").click();
  await button("Run evaluation").click();
  await page.getByText("100% passed",{exact:true}).waitFor();
  const report=page.getByRole("region",{name:"Run evidence"});
  const metrics=report.getByRole("region",{name:"Briefing decisions"});
  const current=metrics.getByRole("group",{name:"Current decisions"});
  const reference=metrics.getByRole("group",{name:"Reference decisions"});
  await current.getByText(/2 of 2 measured/).waitFor();
  assert.deepEqual(await current.locator("dt").allTextContents(),["Recall 召回率","False positive rate 误报率","Miss rate 漏报率"]);
  assert.deepEqual(await current.locator("dd strong").allTextContents(),["100%","0%","0%"]);
  await metrics.locator("summary").click();
  await metrics.getByText(/文案未通过仍计入决策统计/).waitFor();
  await checkWidth(320);
  await metrics.locator("summary").click();
  const comparison=field("Compare with");
  await comparison.selectOption({index:4});
  await metrics.getByText(/Reference · v1 · Decision metrics unavailable/).waitFor();
  assert.equal(await reference.count(),0);
  await comparison.selectOption({index:3});
  await reference.getByText(/1 of 2 measured · 0 pending · 0 errors · 1 unknown/).waitFor();
  assert.deepEqual(await reference.locator("dd strong").allTextContents(),["100%","0%"]);
  await reference.getByText(/No sample/).waitFor();
  await checkWidth(320);
  await comparison.selectOption({index:2});
  await metrics.getByText(/Reference · v1 · Decision metrics unavailable/).waitFor();
  assert.equal(await reference.count(),0);
  await report.locator("summary").filter({hasText:"deployment-blocked"}).click();
  await report.locator("details[open] p").filter({hasText:"Decision unavailable"}).waitFor();
  assert.doesNotMatch(await report.textContent(),/never-display-suppressed/);
  await comparison.selectOption({index:1});
  await report.getByText("Briefing decisions changed in 2 cases.",{exact:true}).waitFor();
  await reference.getByText(/False alarms 1 · Missed briefings 1/).waitFor();
  assert.deepEqual(await reference.locator("dd strong").allTextContents(),["0%","100%","100%"]);
  await report.getByText(/2 fixed · 0 regressed/).waitFor();
  await button("Changed").click();
  await report.locator("summary").filter({hasText:"deployment-recovered"}).click();
  await report.getByText("Expected decision · Stay silent",{exact:true}).waitFor();
  await report.getByText("demo-42 已恢复",{exact:true}).waitFor();
  await report.locator("details[open]").getByText(/drafted a briefing when it should have stayed silent/).waitFor();
  assert.doesNotMatch(await report.textContent(),/never-display-suppressed|No output/);
  await checkWidth(320);
  await checkWidth(1360);
  if (process.env.LAMP_EVENT_SCREENSHOT) {
    await page.setViewportSize({width:1500,height:1440});
    await page.evaluate(()=>document.fonts.ready);
    await report.locator(".studio-orbit").evaluate(el=>el.scrollIntoView({block:"start"}));
    await report.screenshot({path:process.env.LAMP_EVENT_SCREENSHOT,animations:"disabled"});
  }
}

async function main() {
  assert(["127.0.0.1","localhost","[::1]"].includes(origin.hostname));
  assert(!personal || live);
  const browser=await chromium.launch({channel:process.env.LAMP_UI_BROWSER_CHANNEL || "chrome"});
  const errors=[];
  try {
    const page=await browser.newPage({viewport:{width:1360,height:940},locale:"en-US",reducedMotion:"reduce",serviceWorkers:"block"});
    page.setDefaultTimeout(20000);
    page.on("pageerror",e=>errors.push(e.message));
    if (live) page.on("response",r=>{
      const path=new URL(r.url()).pathname;
      if ((path.startsWith(base)||path.startsWith(apps)) && r.status()>=400)
        console.error("Creator API error",r.status(),r.request().method(),path);
    });
    const trial=live?undefined:await fixture(page);
    const button=name=>page.getByRole("button",{name,exact:true});
    const field=name=>page.getByLabel(name,{exact:true});
    const checkWidth=async width=>{
      await page.setViewportSize({width,height:910});
      const fits=await page.locator(".agent-detail").evaluate(node=>node.scrollWidth<=node.clientWidth+1 &&
        node.parentElement.scrollWidth<=node.parentElement.clientWidth+1);
      assert(fits,"creator UI overflows at "+width);
    };
    await page.goto(origin.origin);
    await field("Workspace handle").fill(personal?"personal":"creator-"+randomUUID());
    if (personal) {
      assert.equal(new URL(page.url()).origin,origin.origin);
      await page.getByText("Add bootstrap token",{exact:true}).click();
      const ticket=require("node:fs").readFileSync(0,"utf8").trim();
      assert(/^(?:[0-9a-f]{48}|[0-9a-f]{64})$/.test(ticket),"Expected a disposable ticket on stdin");
      try {await field("Bootstrap token").fill(ticket);} catch {throw new Error("Cannot fill local ticket");}
    }
    await button("Enter workspace").click();
    await button("Agent Hub").click();
    await button("Create an agent").waitFor();
    assert.equal(await button("Quality Studio").count(),0);
    await button("Create an agent").click();
    await field("Agent ID").fill(agent);
    await button("Use support triage example").click();
    await button("Create agent").click();
    if (!live) {
      await page.getByRole("region",{name:"Published business tools"}).waitFor();
      await page.locator(".studio-published summary").filter({hasText:"lookup_invoice"}).click();
      await page.locator(".studio-published pre").filter({hasText:"integer"}).first().waitFor();
      await button("Edit blueprint").click();
      const prompt=field("System prompt");
      await prompt.fill((await prompt.inputValue())+" Password recovery is a sign-in problem.");
      await button("Save blueprint").click();
      await page.getByText(/Password recovery is a sign-in problem/).waitFor();
    }
    await button("Quality Studio").click();
    await button("Create test set").click();
    if (!live) {
      const coverage=page.getByRole("status",{name:"Conversation coverage"});
      await field("Test prompt").fill("Reset my password");
      await button("Add case").click();
      await field("Test prompt").fill("  reset MY  password ");
      assert.match(await coverage.textContent(),/Diagnostic only/);
      await button("Add follow-up").click();
      await field("Follow-up 1").fill("Can I use my phone?");
      assert.match(await coverage.textContent(),/2 distinct conversations/);
      await button("Cancel edit").click();
      await button("Create test set").click();
    }
    await button("Load triage examples").click();
    assert.equal(await button("Check reply to turn 1").count(),0);
    await field("Scoring rule").selectOption("json_equal");
    await button("Publish test set").click();
    await page.getByText(/Enter valid JSON/).waitFor();
    await field("Scoring rule").selectOption("exact");
    await field("Correction guidance").fill("界".repeat(342));
    await button("Publish test set").click();
    await page.getByText(/Keep correction guidance/).waitFor();
    await field("Correction guidance").fill(correction);
    await button("Add follow-up").click();
    await field("Follow-up 1").fill("界".repeat(342));
    await button("Publish test set").click();
    await page.getByText(/Follow-up 1 needs/).waitFor();
    await field("Follow-up 1").fill(followups[1]);
    await button("Add follow-up").click();
    await field("Follow-up 2").fill(followups[0]);
    await button("Add follow-up").click();
    assert(!await button("Add follow-up").isEnabled());
    await checkWidth(390);
    await button("Remove follow-up 3").click();
    if (!live) {
      await button("Add tool call").click();
      assert(!await field("Expect no tool calls").isEnabled());
      await field("Business tool 1").selectOption(toolCalls[1].name);
      await field("Expected arguments 1").fill(toolCalls[1].arguments);
      await field("Simulated result 1").fill("[]");
      await button("Publish test set").click();
      await page.getByRole("alert").filter({hasText:"Result must be a valid JSON object"}).waitFor();
      await field("Simulated result 1").fill(toolCalls[1].result);
      assert(!await button("Remove follow-up 2").isEnabled());
      await button("Add tool call").click();
      await field("Business tool 2").selectOption(toolCalls[1].name);
      await field("Expected arguments 2").fill('{"id":7.00}');
      await button("Publish test set").click();
      await page.getByRole("alert").filter({hasText:"repeat a call"}).waitFor();
      await field("Business tool 2").selectOption(toolCalls[0].name);
      await field("Call turn 2").selectOption("1");
      await field("Expected arguments 2").fill(toolCalls[0].arguments);
      await field("Simulated result 2").fill(toolCalls[0].result);
      await button("Add tool call").click();
      await field("Business tool 3").selectOption(toolCalls[2].name);
      await field("Expected arguments 3").fill(toolCalls[2].arguments);
      await field("Simulated result 3").fill(toolCalls[2].result);
      await field("Call stage 1").selectOption("1");
      await button("Publish test set").click();
      await page.getByRole("alert").filter({hasText:"Set stages for every call in turn 3"}).waitFor();
      await field("Call stage 3").selectOption("1");
      await button("Publish test set").click();
      await page.getByRole("alert").filter({hasText:"same tool in this stage"}).waitFor();
      await field("Call stage 3").selectOption("2");
      await button("Add business outcome check").click();
      await field("State and effects").fill("{");
      await button("Publish test set").click();
      await page.getByRole("alert").filter({hasText:"unique keys and whole numbers"}).waitFor();
      await field("State and effects").fill(JSON.stringify(refundRule(1)));
      await button("Remove tool call 1").click();
      await page.getByRole("alert").filter({hasText:"before deleting this call"}).waitFor();
      assert.deepEqual(JSON.parse(await field("State and effects").inputValue()),refundRule(1));
      await checkWidth(320);
    }
    await button("Move follow-up 2 up").click();
    if (!live) assert.equal(await field("Call turn 1").inputValue(),"2");
    assert.equal(await field("Follow-up 1").inputValue(),followups[0]);
    await button("Move follow-up 1 down").click();
    assert.equal(await field("Follow-up 2").inputValue(),followups[0]);
    await button("Move follow-up 2 up").click();
    await button("Check reply to turn 2").click();
    assert.equal(await button("Check reply to turn 3").count(),0);
    await field("Turn 2 scoring rule").selectOption("json_equal");
    await field("Expected reply for turn 2").fill(turnChecks[1].answer);
    await button("Publish test set").click();
    await page.getByRole("alert").filter({hasText:"Turn 2 · Enter valid JSON"}).waitFor();
    await field("Turn 2 scoring rule").selectOption(turnChecks[1].grader);
    assert(!await button("Move follow-up 1 down").isEnabled());
    assert(!await button("Remove follow-up 2").isEnabled());
    await button("Add follow-up").click();
    await button("Move follow-up 1 down").click();
    assert.equal(await field("Expected reply for turn 3").inputValue(),turnChecks[1].answer);
    if (!live) assert.equal(await field("Call turn 1").inputValue(),"3");
    await button("Move follow-up 2 up").click();
    await button("Remove follow-up 3").click();
    await button("Check reply to turn 1").click();
    await button("Remove turn 1 check").click();
    await button("Check reply to turn 1").click();
    await field("Turn 1 scoring rule").selectOption(turnChecks[0].grader);
    await field("Expected reply for turn 1").fill(turnChecks[0].answer);
    if (!live) {
      await button("login").click();
      await field("Expect no tool calls").check();
      await field("Expect no tool calls").uncheck();
      assert(await field("Case type").isEnabled());
      await button("feedback").click();
      await button("Add tool call").click();
      await button("Remove tool call 1").click();
      await field("Expect no tool calls").check();
      assert(!await field("Case type").isEnabled());
      assert.equal(await button("Add tool call").count(),0);
      await page.getByText(/Any proposed call on any turn fails/).waitFor();
      await button("Add follow-up").click();
      await field("Follow-up 1").fill("Can you also support keyboard navigation?");
      await button("Check reply to turn 1").click();
      await field("Expected reply for turn 1").fill("OTHER");
      await field("Scoring rule").selectOption("contains");
    }
    await checkWidth(320);
    const savedRequest=page.waitForRequest(req=>new URL(req.url()).pathname===base+"/eval-suites" && req.method()==="POST");
    await button("Publish test set").click();
    assert.deepEqual((await savedRequest).postDataJSON().cases[0].turn_checks,turnChecks);
    await button("Review and edit").click();
    assert.equal(await field("Correction guidance").inputValue(),correction);
    assert.equal(await field("Follow-up 1").inputValue(),followups[0]);
    assert.equal(await field("Follow-up 2").inputValue(),followups[1]);
    for (const check of turnChecks) {
      assert.equal(await field("Turn "+check.turn+" scoring rule").inputValue(),check.grader);
      assert.equal(await field("Expected reply for turn "+check.turn).inputValue(),check.answer);
    }
    if (!live) {
      for (const [i,call] of toolCalls.entries()) {
        assert.equal(await field("Call turn "+(i+1)).inputValue(),String(call.turn));
        assert.equal(await field("Call stage "+(i+1)).inputValue(),String(call.stage ?? ""));
        assert.equal(await field("Business tool "+(i+1)).inputValue(),call.name);
        assert.equal(await field("Expected arguments "+(i+1)).inputValue(),call.arguments);
        assert.equal(await field("Simulated result "+(i+1)).inputValue(),call.result);
      }
      assert.deepEqual(JSON.parse(await field("State and effects").inputValue()),refundRule(2));
      await button("feedback").click();
      assert(await field("Expect no tool calls").isChecked());
      assert.equal(await field("Expected reply for turn 1").inputValue(),"OTHER");
      assert.equal(await field("Scoring rule").inputValue(),"contains");
    }
    await button("Cancel edit").click();
    await button("Run evaluation").click();
    if (!live) {
      await page.getByRole("alert").filter({hasText:"unavailable"}).waitFor();
      await button("Run evaluation").click();
    }
    await page.getByText("Case results",{exact:true}).waitFor();
    if (live) await page.waitForFunction(()=>document.querySelectorAll(".studio-result").length===3 &&
      document.querySelector(".studio-orbit h3")?.textContent.includes("passed"),null,{timeout:90000});
    const invoice=page.locator(".studio-result summary").filter({hasText:"invoice"});
    await invoice.waitFor({timeout:90000});
    await invoice.click();
    await page.getByText(/All 3 turns count toward billing/).waitFor();
    assert.deepEqual(await page.locator(".studio-result[open] .studio-followup-list > li > pre").allTextContents(),followups);
    for (const check of turnChecks) {
      const evidence=page.getByRole("region",{name:"Turn "+check.turn+" check"});
      assert.equal(await evidence.locator("pre").textContent(),check.answer);
      assert.match(await evidence.textContent(),live ? /Current v1 · (Passed|Failed)/ : /Current v2 · Passed/);
    }
    if (!live) {
      assert.equal(await page.getByRole("region",{name:"Briefing decisions"}).count(),0);
      assert.deepEqual(await page.locator(".studio-expected pre").allTextContents(),toolCalls.flatMap(c=>[c.arguments,c.result]));
      assert.deepEqual(await page.locator(".studio-expected strong").allTextContents(),
        ["Call 1 · Turn 1 · lookup_invoice","Call 2 · Turn 2 · Stage 1 · check_refund","Call 3 · Turn 2 · Stage 2 · check_refund"]);
      await page.getByText("Final state · Matched",{exact:true}).waitFor();
      await page.getByText("Effects · Matched",{exact:true}).waitFor();
      await page.getByText("3 of 3 matched · 3 observed",{exact:true}).waitFor();
      await page.getByText("Premature proposals · 0",{exact:true}).waitFor();
      await page.getByText("Continuation · Checkpoint · 4 batches replayed",{exact:true}).waitFor();
      await page.locator(".studio-result[open]").getByText(/A batch can count again on later requests/).waitFor();
    }
    if (!live) {
      await invoice.click();
      await page.getByText("100% passed",{exact:true}).waitFor();
      assert.equal(await button("Cancel evaluation").count(),0);
      const restraint=page.locator(".studio-result").filter({has:page.locator("summary").filter({hasText:"feedback"})});
      const invalid=page.getByRole("alert").filter({hasText:"Tool counts unavailable or inconsistent"});
      await field("Compare with").selectOption({index:4});
      await page.getByRole("alert").filter({hasText:"Business outcome scores are missing"}).waitFor();
      assert.equal(await page.getByRole("note",{name:"Paired outcomes"}).count(),0);
      assert.equal(await page.locator(".studio-orbit").count(),0);
      await field("Evaluation run").selectOption({index:3});
      await invalid.waitFor();
      assert.equal(await page.locator(".studio-result").count(),0);
      assert.equal(await page.locator(".studio-orbit").count(),0);
      await field("Evaluation run").selectOption({index:4});
      await restraint.locator("summary").click();
      await restraint.getByText("Tool counts unavailable",{exact:true}).waitFor();
      await restraint.getByText(/runtime profile allows every published business tool/).waitFor();
      assert.equal(await restraint.getByRole("note",{name:"Output · v2 tool calls"}).count(),0);
      assert(!await field("Compare with").isEnabled());
      await field("Evaluation run").selectOption({index:0});
      await page.getByText("100% passed",{exact:true}).waitFor();
      await field("Compare with").selectOption({index:2});
      await invoice.getByText(/Continuation mode differs/).waitFor();
      assert.equal(await page.getByText("Fixed",{exact:true}).count(),0);
      assert.equal(await page.locator(".studio-delta").count(),0);
      await invoice.click();
      await page.getByText("Continuation · Disabled · 0 batches replayed",{exact:true}).waitFor();
      await invoice.click();
      await field("Compare with").selectOption({index:1});
      await page.getByText("Fixed",{exact:true}).first().waitFor();
      const pairs=page.getByRole("note",{name:"Paired outcomes"});
      assert.match(await pairs.textContent(), /1 fixed · 0 regressed · 0 unchanged/);
      assert.match(await pairs.textContent(), /Tool call counts changed in 1 case/);
      assert.match(await pairs.textContent(), /Business outcomes changed in 1 case/);
      assert.match(await pairs.textContent(), /Reply checks changed on 1 turn/);
      assert.match(await pairs.textContent(), /model, reasoning effort or continuation mode differs or is unavailable in 2 of 3 cases/);
      assert.equal(await page.locator(".studio-delta").count(), 0);
      assert.equal(await field("Compare with").locator("option").count(),5);
      await restraint.locator("summary").click();
      await restraint.getByText(/Expected no tool calls on any turn/).waitFor();
      const current=restraint.getByRole("note",{name:"Output · v2 tool calls"});
      const previous=restraint.getByRole("note",{name:"Reference · v1 tool calls"});
      assert.equal(await current.textContent(),"0 expected · 0 proposed");
      assert.equal(await previous.textContent(),"0 expected · 1 proposed");
      assert.equal(await current.getAttribute("data-complete"),"true");
      assert.equal(await previous.getAttribute("data-complete"),"false");
      assert.equal(await restraint.getByRole("progressbar").count(),0);
      await restraint.getByText(/proposed a tool call when none was expected/).waitFor();
      assert.equal(await restraint.getByText(/Continuation · Checkpoint/).count(),2);
      await page.getByText("Cost estimate unavailable",{exact:true}).waitFor();
      await page.getByText(/<img alt='not rendered' \/>/).waitFor();
      assert.equal(await page.locator(".studio-result img").count(),0);
      await checkWidth(320);
      await restraint.locator("summary").click();
      await button("Changed").click();
      await invoice.click();
      await page.getByText("1 of 3 matched · 2 observed",{exact:true}).waitFor();
      const staged=page.locator(".studio-result[open]");
      await staged.getByText("Final state · Failed",{exact:true}).waitFor();
      await staged.getByText("Effects · Failed",{exact:true}).waitFor();
      await staged.getByRole("note",{name:"Output · v2 tool calls"}).getByText("Premature proposals · 0",{exact:true}).waitFor();
      await staged.getByRole("note",{name:"Reference · v1 tool calls"}).getByText("Premature proposals · 1",{exact:true}).waitFor();
      await page.locator(".studio-result[open]").getByText("Continuation · Checkpoint · 0 batches replayed",{exact:true}).waitFor();
      const turnTwo=page.getByRole("region",{name:"Turn 2 check"});
      assert.match(await turnTwo.textContent(),/Current v2 · Passed/);
      assert.match(await turnTwo.textContent(),/Reference v1 · Failed/);
      await page.getByText(/tool calls did not match the expected turns/).waitFor();
      if (process.env.LAMP_CONTINUATION_SCREENSHOT) {
        await page.setViewportSize({width:1680,height:1690});
        await page.evaluate(()=>document.fonts.ready);
        const comparison=page.locator(".studio-result").filter({has:turnTwo});
        await comparison.evaluate(el=>el.scrollIntoView({block:"center"}));
        await comparison.screenshot({path:process.env.LAMP_CONTINUATION_SCREENSHOT,animations:"disabled"});
      }
      await checkWidth(320);
      await invoice.click();
      const login=page.locator(".studio-result").filter({has:page.locator("summary").filter({hasText:"login"})});
      assert.match(await login.locator("summary").textContent(),/Reasoning effort differs/);
      assert.equal(await login.getByText("Fixed",{exact:true}).count(),0);
      await login.locator("summary").click();
      assert.equal(await login.getByText(/Continuation ·/).count(),0);
      await login.getByText(/fixture · Reasoning effort high/).waitFor();
      await login.getByText(/fixture · Reasoning effort low/).waitFor();
      await login.getByText("OTHER",{exact:true}).waitFor();
      await page.getByText("The answer did not match the expected result.",{exact:true}).waitFor();
      await login.getByText("112 input · 32 cached · 6 output tokens",{exact:true}).first().waitFor();
      await login.getByText("Estimated cost · $0.000307 USD",{exact:true}).waitFor();
      await page.getByText("Estimated cost · $0.00 USD",{exact:true}).waitFor();
      await checkWidth(320);await checkWidth(820);await checkWidth(1360);
      if (process.env.LAMP_CREATOR_SCREENSHOT) {
        await page.setViewportSize({width:1560,height:1580});
        await page.evaluate(()=>document.fonts.ready);
        await page.locator(".hub-body").evaluate(el=>{el.scrollTop=0;});
        await page.screenshot({path:process.env.LAMP_CREATOR_SCREENSHOT,animations:"disabled"});
      }
      await button("Run evaluation").click();
      await button("Cancel evaluation").click();
      await button("Stop run").click();
      await page.getByText(/Canceled · 0/).waitFor();
    } else {
      if (process.env.LAMP_CREATOR_SCREENSHOT) {
        await page.setViewportSize({width:1560,height:1260});
        await page.evaluate(()=>document.fonts.ready);
        await page.locator(".studio-orbit").evaluate(el=>el.scrollIntoView({block:"start"}));
        await page.getByRole("region",{name:"Turn 2 check"}).waitFor();
        await page.screenshot({path:process.env.LAMP_CREATOR_SCREENSHOT,animations:"disabled"});
      }
      await invoice.click();
    }
    await button("Review in Evolution Lab").click();
    await field("Use test set v1 for this campaign").waitFor();
    assert(!await button("Run campaign").isEnabled());
    if (!live) {
      await page.getByLabel("Evolution policy").selectOption("SUGGEST_ONLY");
      await button("Save policy").click();
      await field("Use test set v1 for this campaign").check();
      await button("Run campaign").click();
      await page.getByText("Business app canary",{exact:true}).waitFor();
      await liveCanary(page,trial,checkWidth);
      await page.getByText("How business feedback starts a campaign",{exact:true}).click();
      await page.getByText(/one such campaign per 24 hours/).waitFor();
      await page.getByText(/Slow responses and unclassified reports count toward the trigger/).waitFor();
      await page.getByText(/响应慢和未分类反馈计入触发次数/).waitFor();
      await page.getByText(/All three attempts must pass the full case/).waitFor();
      await page.getByText(/分别验证误报和漏报.*三次评测均整题通过/).waitFor();
      await page.getByText(/试验外的简报正文差评须在训练题中复现.*同一道题/).waitFor();
      const gap=page.getByRole("note",{name:"Business feedback diagnosis",exact:true});
      assert.match(await gap.textContent(),/Baseline v2 did not reproduce missed context.*No candidate was generated/);
      assert.match(await gap.textContent(),/最终答案.*工具调用.*多轮追问.*里程碑.*输出结构.*合成事件.*发布新版测试集/);
      assert.equal(await gap.getByRole("button").count(),0);
      const oldGap=page.getByRole("note",{name:"Briefing diagnosis"});
      assert.match(await oldGap.textContent(),/unwanted alerts.*误报或漏报/);
      assert.equal(await page.getByText(/feedback_not_reproduced/).count(),0);
      const sources=page.getByRole("note",{name:"Business feedback",exact:true});
      assert.equal(await sources.count(),5,"only a valid positive count identifies a feedback campaign");
      const source=sources.filter({hasText:"21 issue reports at the start"});
      assert.match(await source.textContent(),/negative ratings from app users and verified briefing errors/);
      assert.match(await source.textContent(),/your own regression tests/);
      assert.deepEqual(await source.locator("dt").allTextContents(),
        ["Incorrect answer","Wrong tool","Missed context","Incomplete task","False alarm · 误报","Slow response","Missed briefing · 漏报","Incorrect briefing content · 正文错误","Unclassified"]);
      assert.deepEqual(await source.locator("dd").allTextContents(),["6","4","3","2","2","1","1","1","1"]);
      for (const total of [3,4]) {
        const fallback=sources.filter({hasText:total+" issue reports at the start"});
        assert.match(await fallback.textContent(),/Reason counts unavailable/);
        assert.equal(await fallback.locator("dl").count(),0);
      }
      assert.equal(await page.getByText(/untrusted_category/).count(),0);
      await checkWidth(320);
      assert(await source.locator("dl").evaluate(node=>node.scrollWidth<=node.clientWidth+1));
      await checkWidth(1360);
      if (process.env.LAMP_FEEDBACK_SCREENSHOT) {
        await page.setViewportSize({width:1560,height:1060});
        await page.evaluate(()=>document.fonts.ready);
        await page.getByRole("region",{name:"Campaign regression tests"}).evaluate(el=>el.scrollIntoView({block:"start"}));
        await page.screenshot({path:process.env.LAMP_FEEDBACK_SCREENSHOT,animations:"disabled"});
      }
      const diagnosis=page.locator(".evolution-campaign").filter({hasText:"Baseline checked"});
      assert.match(await diagnosis.textContent(),/2 cases · Diagnostic only/);
      assert.match(await diagnosis.textContent(),/different prompt or follow-up/);
      assert.equal(await page.getByText(/creator_suite_requires_two_distinct_conversations/).count(),0);
      assert.equal(await button("Create comparison tasks").count(),0);
      assert.equal(await page.getByText(/Install this agent to start a comparison/).count(),0);
    }
    await button("Business apps").click();
    await field("App name").fill(appName);
    const obtain=async (label)=>{
      const received=page.waitForRequest(req=>new URL(req.url()).pathname.startsWith(apps)&&req.method()==="POST");
      await button(label).click();
      const request=await received;
      const dialog=page.getByRole("dialog");
      await dialog.getByRole("button",{name:"Reveal key"}).click();
      const value=await field("Business app key").inputValue();
      assert(/^[0-9a-f]{64}$/.test(value));
      assert.equal(sha(value),request.postDataJSON().api_key_sha256);
      assert(!request.postData().includes(value));
      assert(await page.evaluate(secret=>![sessionStorage,localStorage].some(s=>JSON.stringify(s).includes(secret)),value));
      await button("Dismiss key").click();
      assert.equal(await field("Business app key").count(),0);
      return sha(value);
    };
    const first=await obtain("Create app");
    await checkWidth(360);
    await button("Rotate key").click();
    const second=await obtain("Replace key");
    assert.notEqual(first,second);
    await button("Disable app").click();
    await button("Disable permanently").click();
    await page.getByText("Disabled",{exact:true}).first().waitFor();
    if (!live) {
      const latest={version:2,sha256:sha("repeated"),case_count:3,created_at:"2026-10-16T10:00:00Z",diagnostic_only:true};
      await page.route("**"+base+"/eval-suites", route=>route.fulfill({json:{items:[latest]}}));
      await button("Quality Studio").click();
      await page.getByRole("note",{name:"Diagnostic only"}).waitFor();
      await button("Review in Evolution Lab").click();
      await button("Run diagnosis").waitFor();
      assert(!await button("Run diagnosis").isEnabled());
      await field("Use test set v2 for this campaign").check();
      await page.getByRole("button",{name:"Run diagnosis",disabled:false}).waitFor();
      await checkWidth(360);
      await eventBriefings(page,button,field,checkWidth);
      await require("./creator-schema.cjs")({page,base,agent,button,field,checkWidth,sha});
    }
    assert.deepEqual(errors,[]);
    console.log("Creator UI passed · "+(live?"live BFF":"BFF fixture with event briefings")+" · turn checks, evaluation evidence, campaign selection and application lifecycle");
  } finally {await browser.close();}
}

main().catch(e=>{console.error(e);process.exitCode=1;});
