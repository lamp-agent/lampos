// Use a local authenticated workbench. Evolution transport fixtures allow
// deterministic pending, canary, rollback and lost-response states.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { spawn } = require("node:child_process");
const { once } = require("node:events");
const { setTimeout: delay } = require("node:timers/promises");
const path = require("node:path");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

async function main() {
  const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost","127.0.0.1","[::1]"].includes(origin.hostname));
  let browser,web;
  try {
    if(process.argv.includes("--start-web")){
      assert(origin.protocol==="http:" && origin.port);
      web=spawn(process.execPath,[require.resolve("next/dist/bin/next"),"start","--hostname",origin.hostname,"--port",origin.port],
        {cwd:path.resolve(__dirname,".."),windowsHide:true,stdio:"inherit"});
      let ready=false;
      for(let i=0;i<100 && web.exitCode===null;i++){
        try{if((await fetch(origin)).ok){ready=true;break;}}catch{}
        await delay(100);
      }
      assert(ready,"Workbench startup failed");
    }
    browser=await chromium.launch({channel:process.env.LAMP_UI_BROWSER_CHANNEL || "chrome"});
    const page = await browser.newPage({viewport:{width:1360,height:900}});
    const button = name => page.getByRole("button",{name,exact:true});
    const details = page.getByRole("region",{name:"Agent details",exact:true});
    const lab = details.getByRole("button",{name:"Evolution Lab",exact:true});
    const trial = {baseline_runs:0, candidate_runs:0, deadline:"2030-01-01T00:00:00Z"};
    const agent = "review-"+randomUUID().slice(0,8);
    let id = randomUUID();
    const errors = [];
    page.on("pageerror", e=>errors.push(String(e)));
    let policy = {enabled:false,mode:"DISABLED",allowed_targets:[],canary_traffic_pct:0,min_canary_runs:0,max_friction_rate_delta:0};
    let status = "";
    let workflowUnavailable = false;
    const workflow = {
      agent_id: agent, candidate_version: 2, lifecycle_state: "CANARY", skill_name: "read-report",
      skill_digest: "sha256:"+"a".repeat(64), target_domains: ["reports.example","assets.example"],
      fast_success: 3, dom_drift_fallback: 1, fast_path_hit_rate: 0.75,
    };
    let triggerKey;
    let triggerAttempts = 0;
    await page.route("**/bff/v1/agents/*/eval-suites", route=>{
      const req=route.request();
      assert.equal(req.method(),"GET");
      assert.equal(new URL(req.url()).pathname,"/bff/v1/agents/"+agent+"/eval-suites");
      assert(req.headers().authorization?.startsWith("Bearer "));
      return route.fulfill({json:{items:[]}});
    });
    await page.route("**/bff/v1/agents/*/evolution/**", async route=>{
      const req=route.request(), path=new URL(req.url()).pathname;
      assert(req.headers().authorization?.startsWith("Bearer "));
      assert(path.startsWith("/bff/v1/agents/"+agent+"/evolution/"));
      const send=json=>route.fulfill({json});
      if(path.endsWith("/browser-workflows")){
        assert.equal(req.method(),"GET");
        if(workflowUnavailable) return route.fulfill({status:503,json:{message:"Unavailable"}});
        return send(status ? [
          workflow,
          {...workflow,skill_name:"new-report",skill_digest:"sha256:"+"b".repeat(64),candidate_version:3,lifecycle_state:"CANDIDATE",
            target_domains:["long-subdomain-for-mobile-layout.reports.example"],fast_success:0,dom_drift_fallback:0,fast_path_hit_rate:null},
          {...workflow,skill_name:"legacy-report",skill_digest:"sha256:"+"c".repeat(64),candidate_version:1,lifecycle_state:"ARCHIVED",
            fast_success:0,fast_path_hit_rate:0},
        ] : []);
      }
      if(path.endsWith("/policy")){
        if(req.method()==="PUT") policy=req.postDataJSON();
        return send(policy);
      }
      if(path.endsWith("/trigger")){
        const key=req.headers()["idempotency-key"];
        assert.match(key,/^[\da-f-]{36}$/i);
        triggerAttempts++;
        if(!triggerKey){triggerKey=key;return route.fulfill({status:503,json:{message:"Temporarily unavailable"}});}
        if(triggerAttempts===2) assert.equal(key,triggerKey);
        else {assert.notEqual(key,triggerKey); id=randomUUID();}
        status="PENDING_APPROVAL";return send({});
      }
      if(path.endsWith("/"+id+"/approve")){assert.equal(status,"PENDING_APPROVAL");status="CANARY_ACTIVE";return send({});}
      if(path.endsWith("/"+id+"/start-trial")){
        assert.equal(req.method(),"POST");
        assert.equal(status,"CANARY_ACTIVE");
        trial.baseline_session_id=randomUUID(); trial.candidate_session_id=randomUUID();
        return send({trial});
      }
      if(path.endsWith("/"+id+"/reject")){assert.equal(status,"PENDING_APPROVAL");status="REJECTED";return send({});}
      if(path.endsWith("/"+id+"/rollback")){assert.equal(status,"CANARY_ACTIVE");status="ROLLED_BACK";return send({});}
      assert(path.endsWith("/campaigns"));
      return send(status?[{agent_id:agent,campaign_id:id,policy,baseline_version:1,winning_version:2,rollout_status:status,trial,
        created_at:"2026-01-01T09:00:00Z",diagnosis_summary:"Repeated label cleanup.",candidates:[{ordinal:1,candidate_version:2,
        mutation_diff:{prompt_append:"Preserve unique labels.",tool_guidance_sections:{lookup:"Read the current record first.",format:""},
          skill:{name:"format-note",description:"Format labels",guidance:"Keep first occurrences."},
          browser_workflow:triggerAttempts===3?{skill_name:workflow.skill_name,target_domains:workflow.target_domains,replaces_digest:"sha256:"+"c".repeat(64)}:undefined},
        synthesized_skill_digests:[workflow.skill_digest],
        scorecard:{gate_verdict:"PASSED",execution_status:triggerAttempts===3?"GUIDANCE_ONLY":undefined,
          security_block_rate:1,targeted_baseline:0,targeted_eval_score:1,anchor_baseline:1,anchor_eval_score:1}}]}]:[]);
    });
    await page.goto(origin.href);
    await page.getByLabel("Workspace handle").fill("lab-"+randomUUID());
    await button("Enter workspace").click();
    await button("Agent Hub").click();
    await page.getByText("Lumi",{exact:true}).first().waitFor();
    assert.equal(await lab.count(),0);
    await button("Create an agent").click();
    await page.getByLabel("Agent ID",{exact:true}).fill(agent);
    await page.getByLabel("Visibility",{exact:true}).selectOption("PUBLIC");
    await page.getByLabel("System prompt",{exact:true}).fill("Review submitted notes and produce a summary.");
    await button("Create agent").click();
    await details.getByRole("button",{name:"Edit blueprint",exact:true}).waitFor();
    if(await button("Install agent").isVisible()) await button("Install agent").click();
    await button("Installation settings").waitFor();
    await lab.click();
    await page.getByText("No campaigns yet.").waitFor();
    const workflows=page.getByRole("region",{name:"Crystallized Browser Workflows"});
    await workflows.getByText("No browser workflows yet.").waitFor();
    assert(!await button("Run campaign").isEnabled());
    await page.getByLabel("Evolution policy").selectOption("SUGGEST_ONLY");
    await page.getByLabel("Skills",{exact:true}).check();
    await page.getByLabel("Canary traffic (%)").fill("20");
    await button("Save policy").click();
    await button("Run campaign").click();
    await page.getByRole("region",{name:"Evolution Lab",exact:true}).getByRole("alert").filter({hasText:"503"}).waitFor();
    await button("Run campaign").click();
    await page.getByText("Awaiting approval",{exact:true}).waitFor();
    const report=workflows.getByRole("article",{name:"read-report",exact:true});
    await report.getByText("reports.example",{exact:true}).waitFor();
    await report.getByText("assets.example",{exact:true}).waitFor();
    await report.getByText("75%",{exact:true}).waitFor();
    await report.getByText("1 fallback",{exact:true}).waitFor();
    assert((await report.innerText()).includes("3 of 4"));
    await workflows.getByRole("article",{name:"new-report"}).getByText("No runs yet").waitFor();
    await workflows.getByRole("article",{name:"legacy-report"}).getByText("0%",{exact:true}).waitFor();
    await page.getByText("Prompt addition",{exact:true}).click();
    await page.getByText("Preserve unique labels.",{exact:true}).waitFor();
    await page.getByText("Generated tool guidance · lookup",{exact:true}).click();
    await page.getByText("Read the current record first.",{exact:true}).waitFor();
    await page.getByText("Generated tool guidance · format",{exact:true}).click();
    await page.getByText("Remove generated guidance and keep the original description.",{exact:true}).waitFor();
    await page.getByText("Skill change · format-note",{exact:true}).click();
    await page.getByText("Keep first occurrences.",{exact:true}).waitFor();
    await page.getByText("Security blocked",{exact:true}).waitFor();
    await button("Approve canary").click();
    await page.getByText("Canary 20%",{exact:true}).waitFor();
    await button("Create comparison tasks").click();
    await button("Open baseline").waitFor();
    await button("Open candidate").waitFor();
    await page.route("**/bff/v1/sessions/"+trial.candidate_session_id, async route=>{
      assert.equal(route.request().method(),"GET");
      return route.fulfill({json:{id:trial.candidate_session_id,agent_id:agent,agent_version:1,status:"ACTIVE",kind:"TASK_SUBSESSION"}});
    });
    await button("Open candidate").click();
    await page.getByText("This comparison has changed.",{exact:false}).waitFor();
    await page.setViewportSize({width:390,height:844});
    assert(await page.getByRole("region",{name:"Canary progress"}).evaluate(el=>el.scrollWidth<=el.clientWidth));
    await page.setViewportSize({width:1360,height:900});
    await button("Roll back canary").click();
    await page.getByText("Rolled back",{exact:true}).waitFor();
    assert.equal(await button("Roll back canary").count(),0);
    await button("Run campaign").click();
    await page.getByText("Browser workflow · read-report",{exact:true}).click();
    await page.getByText("Target domains · reports.example, assets.example",{exact:true}).waitFor();
    await page.getByText(workflow.skill_digest,{exact:true}).first().waitFor();
    await page.getByText("Review only",{exact:true}).waitFor();
    assert.equal(await button("Approve canary").count(),0);
    await button("Reject candidate").click();
    await page.getByText("Rejected",{exact:true}).waitFor();
    assert.equal(triggerAttempts,3);
    workflowUnavailable=true;
    await page.getByRole("region",{name:"Evolution Lab",exact:true}).getByRole("button",{name:"Refresh",exact:true}).click();
    await workflows.getByRole("alert").waitFor();
    assert.equal(await workflows.getByRole("article").count(),0);
    assert(await button("Run campaign").isEnabled());
    workflowUnavailable=false;
    await page.getByRole("region",{name:"Evolution Lab",exact:true}).getByRole("button",{name:"Refresh",exact:true}).click();
    await report.getByText("75%",{exact:true}).waitFor();
    await page.setViewportSize({width:390,height:844});
    assert(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth));
    assert(await workflows.evaluate(el=>el.scrollWidth<=el.clientWidth));
    assert.deepEqual(errors,[]);
    console.log("Evolution Lab browser checks passed (authenticated workbench, fixture campaign decisions).");
  } finally {try{await browser?.close();}finally{if(web && web.exitCode===null){const done=once(web,"close");web.kill();await done;}}}
}
main().catch(e=>{console.error(e);process.exitCode=1;});
