// Run against the real loopback lampd and production workbench.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

async function main() {
  const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost","127.0.0.1","[::1]"].includes(origin.hostname));
  const browser = await chromium.launch({channel:process.env.LAMP_UI_BROWSER_CHANNEL || "chrome"});
  const page = await browser.newPage(); page.setDefaultTimeout(15000);
  const button = name => page.getByRole("button",{name,exact:true});
  const errors=[];page.on("pageerror",e=>errors.push(e.message));
  try {
    await page.goto(origin.href);await page.getByLabel("Workspace handle").fill("timeline-"+randomUUID());
    await button("Enter workspace").click();await button("Mission Control").click();await page.getByText("No active runs.",{exact:true}).waitFor();
    await button("Personal Dot").click();
    const result=page.getByRole("article",{name:"Agent response",exact:true});
    const laterUser=page.locator("article.message.user").getByText("Later source decision",{exact:true});
    for(const [i,phrase] of ["First source decision","Later source decision"].entries()){
      await page.getByLabel("Message",{exact:true}).fill(phrase);await button("Send message").click();
      await result.nth(i).waitFor();await page.getByLabel("Message",{exact:true}).waitFor();
    }
    await button("Fork from here").nth(1).click();
    const fork=page.getByRole("dialog",{name:"Fork branch"});
    await fork.getByRole("button",{name:"Fork branch"}).click();
    await page.getByLabel("Switch branch").waitFor();
    const original=await page.getByLabel("Switch branch").locator("option").filter({hasText:"Original conversation"}).getAttribute("value");
    assert(original);assert.notEqual(await page.getByLabel("Switch branch").inputValue(), original);
    await page.locator(".message.assistant").first().waitFor();assert.equal(await page.getByText("Later source decision",{exact:true}).count(),0);
    await page.getByLabel("Switch branch").selectOption(original);
    await laterUser.waitFor();await button("Rewind to here").first().click();
    const rewind=page.getByRole("dialog",{name:"Rewind session"});
    await rewind.getByLabel("Conversation only").check();await rewind.getByRole("button",{name:"Rewind session"}).click();
    await button("Redo").waitFor();await laterUser.waitFor({state:"detached"});
    await button("Redo").click();await page.getByRole("dialog",{name:"Redo conversation"}).getByRole("button",{name:"Redo conversation"}).click();
    await laterUser.waitFor();
    await button("Mission Control").click();
    const response = page.waitForResponse(r => /\/bff\/v1\/runs\/[^/]+\/trace-tree$/.test(r.url()));
    await button("执行树与成本").first().click();
    const res = await response;
    assert.equal(res.status(), 200);
    const tree = await res.json();
    const trace = page.getByRole("dialog", { name: "多智能体执行树" });
    await trace.getByText("全部运行已结束").waitFor();
    assert.equal(await trace.locator("summary").count(), tree.nodes.length);
    await trace.locator("summary").first().click();
    await trace.getByText(tree.root_run_id, { exact: true }).waitFor();
    await button("关闭执行树").click();
    assert.deepEqual(errors,[]);
    console.log("Live Mission Control, execution tree, inherited branch history, rewind and redo passed");
  } catch(e) {
    console.error("Workbench alerts:",await page.getByRole("alert").allTextContents());throw e;
  } finally {await browser.close();}
}
main().catch(e=>{console.error(e);process.exitCode=1;});
