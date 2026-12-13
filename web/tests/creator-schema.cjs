// Called from creator-browser.cjs with an authenticated, simulated workbench.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");

module.exports = async function checkSchemas({page,base,agent,button,field,checkWidth,sha}) {
  const stamp="2026-10-18T09:00:00Z";
  let suite, saved;
  const jobs=[];
  await page.route("**"+base+"/eval-suites",async route=>{
    if (route.request().method()==="GET") return route.fulfill({json:{items:suite?[suite]:[]}});
    saved=route.request().postDataJSON().cases;
    assert.equal(saved.length,2);
    for (const row of saved) {
      assert.equal(row.grader,"json_schema");
      assert.equal(row.turn_checks[0].grader,"json_schema");
      assert.equal(typeof row.answer,"string");
      assert.equal(typeof row.turn_checks[0].answer,"string");
      const first=JSON.parse(row.turn_checks[0].answer), final=JSON.parse(row.answer);
      assert.notEqual(first.properties.queue.const,final.properties.queue.const);
      assert.equal(final.properties.message.type,"string");
      assert.equal(final.additionalProperties,false);
    }
    suite={version:1,sha256:sha(JSON.stringify(saved)),case_count:2,created_at:stamp};
    return route.fulfill({json:suite,status:201});
  });
  await page.route("**"+base+"/eval-suites/1",route=>route.fulfill({json:{...suite,cases:saved}}));
  await page.route("**"+base+"/eval-jobs",async route=>{
    if (route.request().method()==="GET") return route.fulfill({json:{items:jobs.map(({cases,...job})=>job)}});
    assert.equal(route.request().postDataJSON().suite_sha256,suite.sha256);
    const current={job_id:randomUUID(),agent_id:agent,agent_version:2,suite_version:1,suite_sha256:suite.sha256,
      status:"COMPLETED",total:2,completed:2,passed:1,failed:1,errors:0,created_at:stamp,updated_at:stamp,
      cases:saved.map((row,i)=>({id:row.id,status:i?"PASSED":"FAILED",model:"fixture",steps:i?2:3,elapsed_ms:55,
        checked_turns:[1],json_schema_matched:true,error_code:i?undefined:"step_limit_exceeded",
        output:JSON.stringify({queue:i?"BILLING":"ACCESS",message:i?"请核对账单。":"Try resetting your password."})}))};
    const prior=structuredClone(current);
    Object.assign(prior,{job_id:randomUUID(),agent_version:1,passed:0,failed:2});
    Object.assign(prior.cases[0],{error_code:"json_schema_mismatch",json_schema_matched:false,failed_turns:[1],
      output:'{"queue":"BILLING","message":"Please review the invoice."}',steps:2});
    Object.assign(prior.cases[1],{status:"FAILED",error_code:"invalid_json_output",json_schema_matched:false,output:"not JSON"});
    const missing=structuredClone(prior);
    missing.job_id=randomUUID();
    for (const row of missing.cases) delete row.json_schema_matched;
    jobs.push(current,prior,missing);
    return route.fulfill({json:{...current,status:"QUEUED",passed:0,failed:0,completed:0,cases:[]},status:202});
  });
  await page.route("**"+base+"/eval-jobs/*",route=>{
    const job=jobs.find(job=>route.request().url().endsWith(job.job_id));
    assert(job,"Expected this report to use a schema fixture job");
    return route.fulfill({json:job});
  });
  await button("Business apps").click();
  await button("Quality Studio").click();
  await button("Create test set").click();
  await field("Scoring rule").selectOption("json_schema");
  await button("Insert billing example · 填入示例").click();
  const final=field("Final JSON Schema"), early=field("JSON Schema for turn 1");
  assert.equal(JSON.parse(await final.inputValue()).properties.queue.const,"BILLING");
  await button("Cancel edit").click();
  await button("Create test set").click();
  await button("Load JSON examples · 中英示例").click();
  const finalText="\n"+await final.inputValue()+" \n", earlyText=await early.inputValue();
  assert.equal(await field("Turn 1 scoring rule").inputValue(),"json_schema");
  await early.fill('{"type":"object","type":"object"}');
  await button("Publish test set").click();
  await page.getByRole("alert").filter({hasText:/Turn 1 · Use a JSON object with unique keys/}).waitFor();
  await early.fill(earlyText);
  await final.fill(finalText.replace('"additionalProperties": false','"additionalProperties": true'));
  await button("Publish test set").click();
  await page.getByRole("alert").filter({hasText:/禁止额外字段/}).waitFor();
  await final.fill(finalText);
  await page.getByText(/Fixed fields, flexible wording/).last().click();
  await page.getByText(/在提示中要求只返回 JSON/).last().waitFor();
  await checkWidth(320);
  await button("access-to-billing").click();
  assert.match(await field("Test prompt").inputValue(),/登录/);
  await button("billing-to-access").click();
  await page.getByLabel(/Step limit/).fill("2");
  await button("Publish test set").click();
  await button("Review and edit").click();
  assert.equal(await final.inputValue(),finalText);
  assert.equal(await early.inputValue(),earlyText);
  await button("Cancel edit").click();
  await button("Run evaluation").click();
  const report=page.getByRole("region",{name:"Run evidence"});
  await report.getByText("50% passed",{exact:true}).waitFor();
  const first=report.locator(".studio-result").filter({hasText:"billing-to-access"});
  await field("Compare with").selectOption({index:2});
  await report.locator("summary,[role=alert]").first().waitFor();
  assert.equal(await report.getByRole("alert").count(),0,(await report.getByRole("alert").allTextContents()).join());
  assert.equal(await first.count(),1,(await report.locator("summary").allTextContents()).join());
  await first.locator(":scope > summary").click();
  await first.getByText(/JSON Schema · No score/).waitFor();
  assert.equal(await report.getByText(/Final schema checks changed/).count(),0);
  await field("Compare with").selectOption({index:1});
  await report.getByText("Final schema checks changed in 2 cases.",{exact:true}).waitFor();
  await button("Changed").click();
  await first.getByText("Schema result changed",{exact:true}).click();
  await first.getByText(/JSON Schema · Matched/).waitFor();
  await first.getByText(/JSON Schema · Failed/).waitFor();
  await first.getByText(/The run exceeded the step limit/).waitFor();
  await first.getByText(/回答不符合预期结构/).waitFor();
  const initial=first.getByRole("region",{name:"Turn 1 check"});
  assert.deepEqual(await initial.locator("dd").allTextContents(),['= "BILLING"',"text · 1–180 chars"]);
  await initial.locator("summary").click();
  assert.equal(await initial.locator("pre").textContent(),earlyText);
  await initial.locator("summary").click();
  await first.getByText('= "ACCESS"',{exact:true}).waitFor();
  await checkWidth(320);
  await checkWidth(1360);
  if (process.env.LAMP_SCHEMA_SCREENSHOT) {
    await page.setViewportSize({width:1450,height:1680});
    await page.evaluate(()=>document.fonts.ready);
    await first.screenshot({path:process.env.LAMP_SCHEMA_SCREENSHOT,animations:"disabled"});
  }
  const second=report.locator(".studio-result").filter({hasText:"access-to-billing"});
  await second.locator(":scope > summary").click();
  await second.getByText(/回答不是有效的 JSON/).waitFor();
};
