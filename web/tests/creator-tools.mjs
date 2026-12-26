// Node 22.6+ · node --experimental-strip-types --test tests/creator-tools.mjs
import assert from "node:assert/strict";
import test from "node:test";
import {
  eventIssue, orderedToolCalls, suiteTooLarge, toolCallIssue, toolCheckIssue, toolCountsChanged, toolReceipt, validToolReceipt,
} from "../components/agent-hub/offlineTools.ts";
import { changeFollowup } from "../components/agent-hub/followups.ts";
import { explainOutcome } from "../components/agent-hub/creatorSignals.ts";
import {
  cancellationRule, outcomeProgress, readStateDraft, rebindState, stateChanged, stateCheckIssue, validStateReceipt,
} from "../components/agent-hub/businessState.ts";

const tools = [{name:"invoice_lookup"}, {name:"refund_status"}];
const call = Object.freeze({name:tools[0].name,turn:1,arguments:'{"id": 1}',result:'{"pending":true}'});

test("business outcomes keep exact key sets, bounded counts and indexed calls", () => {
  const calls = [{...call,stage:1},{...call,stage:1,name:tools[1].name}];
  const rule = cancellationRule(1,2);
  assert.equal(stateCheckIssue(undefined), "");
  assert.equal(stateCheckIssue(rule,calls), "");
  assert.equal(stateCheckIssue({...rule,expected_effects:{}},calls), "");
  assert.equal(stateCheckIssue({...rule,transitions:[{fixture:1,effects:["notify","notify"]}]},calls), "");
  assert.deepEqual(readStateDraft(JSON.stringify(rule),calls).check,rule);
  assert.ok(stateCheckIssue(rule,[call]));
  assert.ok(stateCheckIssue(rule,calls.slice(0,1)));
  assert.ok(eventIssue({event_payload:"{}",state_check:rule}));
  for (const text of ["null","{}",'{"initial":{},"initial":{}}',JSON.stringify(rule).replace('"fixture":1','"fixture":1.0'),
    JSON.stringify(rule).replace('"order":"open"','"order":"x","order":"open"')]) assert.ok(readStateDraft(text,calls).issue);
  for (const extra of [
    {initial:{}},{expected:{order:"cancelled"}},{expected:{stock:"released",toString:"changed"}},
    {expected:{stock:"\0",order:"x"}},{initial:{order:" ",stock:"reserved"}},{stale:true},
    {expected_effects:null},{expected_effects:{"bad id":1}},{expected_effects:{notify:0}},
    {expected_effects:{notify:65}},{expected_effects:{notify:true}},{expected_effects:{notify:1.5}},
    {transitions:[]},{transitions:[null]},{transitions:[rule.transitions[0],rule.transitions[0]]},
  ]) assert.ok(stateCheckIssue({...rule,...extra},calls));
  for (const row of [{fixture:0},{fixture:3},{fixture:1.1},{when:{}},{set:null},{set:{order:"界".repeat(86)}},
    {when:{other:"x"}},{effects:[]},{effects:[""]},{unknown:"x"},{effects:Array(9).fill("notify")}]) {
    assert.ok(stateCheckIssue({...rule,transitions:[{...rule.transitions[0],...row}]},calls));
  }
});

test("turn sorting and unreferenced deletions move the rule with its original tool", () => {
  const rows = [{...call,turn:3,stage:1},call,{...call,turn:2,stage:1}];
  const rule = cancellationRule(1,3);
  assert.deepEqual(rebindState(rule,rows,orderedToolCalls(rows)),cancellationRule(3,2));
  assert.deepEqual(rebindState(rule,rows,[rows[0],rows[2]]),cancellationRule(1,2));
  assert.equal(rebindState(rule,rows,rows.slice(1)),undefined);
  assert.deepEqual(rule,cancellationRule(1,3));
});

test("state and effect verdicts are paired, independent of replies and never inferred from status", () => {
  const ok = {status:"PASSED",state_matched:true,effects_matched:true,tool_calls_premature:0};
  const missed = {...ok,status:"FAILED",effects_matched:false,error_code:"business_outcome_mismatch"};
  assert.equal(validStateReceipt(ok,true),true);
  assert.equal(validStateReceipt(missed,true),true);
  assert.equal(validStateReceipt({...missed,error_code:"tool_calls_mismatch"},true),true);
  assert.equal(validStateReceipt({...missed,state_matched:true,effects_matched:true},true),false);
  assert.equal(validStateReceipt({...missed,error_code:"answer_mismatch"},true),false);
  assert.equal(validStateReceipt({...ok,state_matched:false},true),false);
  assert.equal(validStateReceipt(ok,false),false);
  assert.equal(validStateReceipt({status:"ERROR"},true),true);
  assert.equal(validStateReceipt({...ok,status:"ERROR"},true),false);
  for (const key of ["state_matched","effects_matched","tool_calls_premature"]) {
    for (const invalid of [undefined,null,"0"]) assert.equal(validStateReceipt({...ok,[key]:invalid},true),false);
  }
  assert.equal(stateChanged(ok,missed),true);
  assert.equal(stateChanged(ok),false);
  assert.match(explainOutcome(missed.error_code),/effect counts/);
});

test("live business outcomes exclude pending receipts and never substitute conversation totals", () => {
  const baseline = {succeeded:10,failed:1,duplicate:1,unintended:1,human_handoff:2,pending:7};
  const candidate = {succeeded:0,failed:0,duplicate:0,unintended:0,human_handoff:0,pending:0};
  assert.deepEqual(outcomeProgress({baseline,candidate}),{
    baseline:{completed:15,failed:5},candidate:{completed:0,failed:0},paused:true,rollback:false,
  });
  for (const key of ["duplicate","unintended"]) {
    assert.equal(outcomeProgress({baseline,candidate:{...candidate,[key]:1}}).rollback,true);
  }
  for (const value of [null,{},true,undefined,-1,0.5,Number.MAX_SAFE_INTEGER]) {
    assert.equal(outcomeProgress({baseline:{...baseline,failed:value},candidate}),undefined);
  }
  assert.equal(outcomeProgress(null),undefined);
  for (const reason of ["duplicate","unintended","failure_rate"]) {
    assert.match(explainOutcome("canary business outcome regression: "+reason),/候选版本/);
  }
});

test("events stay separate from conversations and silence requires an explicit blank answer", () => {
  const legacy = {prompt:"Question",answer:"Answer",followups:["Tell me more"]};
  const publish = {prompt:"Brief me",event_payload:'{"state":"blocked"}',answer:"Blocked",grader:"contains"};
  const silent = {...publish,expect_suppressed:true,answer:"",grader:"exact"};
  for (const row of [legacy,{...legacy,expect_suppressed:false},publish,silent,{...silent,grader:undefined}]) {
    assert.equal(eventIssue(row),"");
  }
  for (const extra of [{followups:[]},{followups:["Next"]},{turn_checks:[]},{tool_calls:[call]},{expect_no_tool_calls:true},
    {event_payload:undefined},{expect_suppressed:"true"},{expect_suppressed:null},{answer:undefined},
    {answer:" "},{answer:"Do not publish"},{grader:"contains"},{grader:"json_equal"}]) {
    assert.ok(eventIssue({...silent,...extra}));
  }
});

test("restraint is explicit, mutually exclusive with fixtures, and compatible with reply checks", () => {
  const row={prompt:"Classify this",answer:"OTHER",grader:"contains",followups:["And this?"],
    turn_checks:[{turn:1,answer:"OTHER"}],expect_no_tool_calls:true};
  assert.equal(toolCheckIssue(row),"");
  assert.equal(toolCheckIssue(row,tools),"");
  assert.match(toolCheckIssue(row,[]),/Publish a business tool/);
  for (const expect_no_tool_calls of [false,null,0,"true"]) assert.ok(toolCheckIssue({...row,expect_no_tool_calls}));
  for (const tool_calls of [null,[],[call]]) assert.ok(toolCheckIssue({...row,tool_calls}));
  assert.ok(toolCheckIssue({...row,event_payload:"{}"}));
  assert.equal(toolCheckIssue({},[]),"");
});

test("event JSON checks both raw and canonical UTF-8 limits without rounding nested IDs", () => {
  const issue = event_payload => eventIssue({event_payload,answer:"OK"});
  const edge = '{"a":"'+"界".repeat(1362)+'xx"}';
  assert.equal(Buffer.byteLength(edge),4096);
  assert.equal(issue(edge),"");
  assert.equal(issue('{"nested":[{"id":9007199254740993}]}'),"");
  for (const invalid of [null,false,[],{},'',' ','[]','null','{"x":1,"\\u0078":2}','{"name":"\\udc00"}',
    edge+" ", '{"x":"'+"\u2028".repeat(690)+'"}', '{"x":'+"[".repeat(32)+"0"+"]".repeat(32)+"}"]) {
    assert.match(issue(invalid),/JSON object within 4,096 bytes/);
  }
});

test("optional calls are limited to eight published tools on actual conversation turns", () => {
  assert.equal(toolCallIssue(undefined,1,[]),"");
  for (const bad of [null,[],{},[null],[{...call,name:"nested.tool"}],[{...call,name:"1foo"}]]) {
    assert.ok(toolCallIssue(bad,1));
  }
  const eight = Array.from({length:8},(_,n)=>({...call,arguments:JSON.stringify({id:n})}));
  assert.equal(toolCallIssue(eight,1,tools),"");
  assert.ok(toolCallIssue([...eight,call],1,tools));
  for (const turn of [0,1.5,2,5]) assert.match(toolCallIssue([{...call,turn}],1,tools),/turn/);
  assert.equal(toolCallIssue([{...call,turn:4}],4,tools),"");
  assert.match(toolCallIssue([call],1,[]),/published business tool/);
  assert.equal(toolCallIssue([call],1),"","historical calls remain readable after tool removal");
});

test("JSON must contain exactly one object, valid Unicode, unique nested keys and at most 32 levels", () => {
  const nested = count => '{"a":'+"[".repeat(count)+"null"+"]".repeat(count)+"}";
  for (const bad of ["[]","null","false","{}{}","[] {}",'{"x":01}',nested(32),'{"a":"\ud800"}',
    '{"a":"\\uD800"}','{"a":"\\udc00"}','{"x":[{"id":1,"\\u0069d":2}]}']) {
    for (const key of ["arguments","result"]) {
      assert.match(toolCallIssue([{...call,[key]:bad}],1),/valid JSON object/);
    }
  }
  assert.equal(toolCallIssue([{...call,arguments:nested(31),
    result:'{"__proto__":"\\ud83c\\udf19","ok":"\\u0000","s":"\\\"}{:  ,"}'}],1),"");
});

test("equal objects and decimals are duplicates independent of result, array order and large integers are preserved", () => {
  const pair = (a,b) => toolCallIssue([{...call,arguments:a},{...call,arguments:b,result:"{}"}],1,tools);
  assert.match(pair('{"id":1,"x":[-0,"a"]}',' { "x":[0.0,"\\u0061"], "id":10.0E-1 } '),/repeat/);
  assert.match(pair('{"id":100e999999999999999999}','{"id":1e1000000000000000001}'),/repeat/);
  assert.equal(pair('{"id":9007199254740992}','{"id":9007199254740993}'),"");
  assert.equal(pair('{"id":[1,2]}','{"id":[2,1]}'),"");
  assert.equal(pair('{"id":1}','{"id":"1e0"}'),"");
  assert.equal(toolCallIssue([call,{...call,name:tools[1].name},{...call,turn:2}],2,tools),"");
});

test("each turn is unordered or uses consecutive stages that start at one", () => {
  const first={...call,stage:1}, other={...first,name:tools[1].name};
  const second={...call,stage:2,arguments:'{"id":1.00}',result:'{"pending":false}'};
  assert.equal(toolCallIssue([first,other,second],1),"");
  assert.equal(toolCallIssue([first,second,{...call,turn:2},{...first,turn:3}],3),"");
  assert.equal(toolCallIssue(Array.from({length:8},(_,i)=>({...call,stage:i+1})),1),"");
  assert.match(toolCallIssue([first,{...second,stage:1}],1),/repeat.*stage/);
  for (const stage of [null,false,"1",0,-1,1.5,9]) assert.ok(toolCallIssue([{...call,stage}],1));
  for (const rows of [[call,other],[other,call],[second],[first,{...second,stage:3}],
    [first,second,other],[first,{...second,turn:2}]]) {
    assert.match(toolCallIssue(rows,2),/stage/);
    assert.match(toolCallIssue(rows,2,tools),/stage/);
  }
});

test("interleaved draft turns preserve their stages through moves and publication", () => {
  const rows=[{...call,turn:2,stage:1},call,{...call,turn:2,stage:2}];
  assert.equal(toolCallIssue(rows,3,tools),"");
  assert.match(toolCallIssue(rows,3),/Order the calls/);
  const moved=changeFollowup({followups:["Next","Last"],tool_calls:rows},0,1).next.tool_calls;
  const published=orderedToolCalls(moved);
  assert.deepEqual(published,[call,{...rows[0],turn:3},{...rows[2],turn:3}]);
  assert.equal(toolCallIssue(published,3),"");
  assert.match(toolCallIssue([...rows.slice(0,2),{...rows[2],stage:3}],3,tools),/Tool call 3 .*turn 2/);
});

test("calls stay attached to a follow-up when it moves and the original strings survive publication", () => {
  const rows = Object.freeze([{...call,turn:3},call,{...call,turn:3,name:tools[1].name}]);
  assert.ok(toolCallIssue(rows,3));
  assert.equal(toolCallIssue(rows,3,tools),"");
  const sorted = orderedToolCalls(rows);
  assert.equal(toolCallIssue(sorted,3),"");
  assert.deepEqual(sorted,[rows[1],rows[0],rows[2]]);
  const draft = {followups:["Second","Third"],tool_calls:rows};
  assert.deepEqual(changeFollowup(draft,0,1).next.tool_calls.map(row => row.turn),[2,1,2]);
  assert.deepEqual(changeFollowup(draft,0,0).next.tool_calls.map(row => row.turn),[2,1,2]);
  assert.match(changeFollowup(draft,1,0).blocked,/tool calls/);
  assert.equal(rows[0].turn,3);
  assert.equal(sorted[1].arguments,'{"id": 1}');
});

test("UTF-8 field limits and escaped suite byte size agree with the service", () => {
  for (const [key,max] of [["arguments",4096],["result",8192]]) {
    const raw = '{"x":"界'+"a".repeat(max-11)+'"}';
    assert.equal(Buffer.byteLength(raw),max);
    assert.equal(toolCallIssue([{...call,[key]:raw}],1),"");
    assert.match(toolCallIssue([{...call,[key]:raw+" "}],1),/bytes/);
  }
  const exact = "x".repeat(900*1024 - Buffer.byteLength('[{"prompt":""}]'));
  assert.equal(suiteTooLarge([{prompt:exact,must_pass:false,max_steps:0}]),false);
  assert.equal(suiteTooLarge([{prompt:exact.slice(1)+"&"}]),true);
  assert.equal(suiteTooLarge([{prompt:exact+"a"}]),true);
});

test("an omitted zero count differs from a missing receipt and extra calls affect comparisons", () => {
  assert.equal(toolReceipt({}),null);
  const zero = {tool_calls_expected:2};
  const exact = {...zero,tool_calls_observed:2,tool_calls_matched:2};
  assert.deepEqual(toolReceipt(zero),{expected:2,observed:0,matched:0});
  assert.equal(toolReceipt({...exact,tool_calls_matched:3}),null);
  assert.equal(toolReceipt({...exact,tool_calls_observed:1}),null);
  assert.equal(toolCountsChanged(exact,{}),false);
  assert.equal(toolCountsChanged(exact,zero),true);
  assert.equal(toolCountsChanged(exact,{...exact,tool_calls_observed:3}),true);
  assert.equal(toolCountsChanged(zero,{...zero,tool_calls_matched:0}),false);
  assert.match(explainOutcome("tool_calls_mismatch"),/turns, names, arguments or stage order/);
  assert.match(explainOutcome("tool_and_answer_mismatch"),/final answer/);
  assert.match(explainOutcome("tool_configuration_invalid"),/published tools/);
});

test("zero expected calls measures proposals only on a restraint case", () => {
  const testCase={expect_no_tool_calls:true};
  const quiet={status:"PASSED",tool_calls_expected:0};
  const unexpected={...quiet,status:"FAILED",tool_calls_observed:2,error_code:"tool_calls_mismatch"};
  assert.deepEqual(toolReceipt(quiet),{expected:0,observed:0,matched:0});
  assert.deepEqual(toolReceipt(unexpected),{expected:0,observed:2,matched:0});
  assert.equal(toolCountsChanged(quiet,unexpected),true);
  assert.equal(toolCountsChanged(quiet,{}),false);
  assert.equal(validToolReceipt({status:"ERROR"},testCase),true);
  assert.equal(validToolReceipt(quiet,testCase),true);
  assert.equal(validToolReceipt(unexpected,testCase),true);
  assert.equal(validToolReceipt(quiet,{}),false);
  assert.equal(validToolReceipt(quiet,{tool_calls:[call]}),false);
  for (const invalid of [{tool_calls_expected:null},{tool_calls_expected:false},{tool_calls_expected:1},
    {tool_calls_matched:1},{tool_calls_observed:-1},{tool_calls_observed:null},{tool_calls_observed:1},
    {tool_calls_expected:undefined,tool_calls_observed:1}]) {
    assert.equal(validToolReceipt({...quiet,...invalid},testCase),false);
  }
  assert.match(explainOutcome("tool_calls_mismatch",undefined,true),/proposed a tool call/);
  assert.match(explainOutcome("tool_and_answer_mismatch",undefined,true),/proposed a tool call.*final answer/);
  assert.match(explainOutcome("tool_configuration_invalid",undefined,true),/allows every published business tool/);
});

test("only scored staged cases require explicit evidence of premature proposals, including zero", () => {
  const staged={tool_calls:[{...call,stage:1},{...call,name:"refund_status",stage:2}]};
  const legacy={tool_calls:[call,{...call,name:"refund_status"}]};
  const passed={status:"PASSED",tool_calls_expected:2,tool_calls_observed:2,tool_calls_matched:2};
  const measured={...passed,tool_calls_premature:0};
  assert.equal(validToolReceipt(measured,staged),true);
  assert.equal(validToolReceipt(passed,staged),false);
  assert.equal(validToolReceipt(measured,legacy),false);
  assert.equal(validToolReceipt(passed,legacy),true);
  assert.equal(validToolReceipt({...passed,status:"ERROR"},legacy),true);
  assert.equal(validToolReceipt({...measured,status:"ERROR"},staged),false);
  assert.equal(validToolReceipt({...measured,tool_calls_premature:1},staged),false);
  assert.equal(validToolReceipt({status:"ERROR"},staged),true);
  assert.equal(validToolReceipt({status:"ERROR",tool_calls_premature:0},staged),false);
  assert.equal(validToolReceipt({status:"PASSED",tool_calls_premature:0},{}),false);
  assert.equal(validToolReceipt({status:"PASSED",tool_calls_expected:0,tool_calls_premature:0},{expect_no_tool_calls:true}),false);
  const failed={...measured,status:"FAILED",error_code:"tool_calls_mismatch",tool_calls_observed:3,tool_calls_matched:1};
  const early={...failed,tool_calls_premature:2};
  assert.deepEqual(toolReceipt(early),{expected:2,observed:3,matched:1,premature:2});
  assert.equal(validToolReceipt(early,staged),true);
  assert.equal(validToolReceipt(failed,staged),true);
  assert.equal(toolCountsChanged(failed,early),true);
  const parallel={tool_calls:staged.tool_calls.map(row=>({...row,stage:1}))};
  assert.equal(validToolReceipt(failed,parallel),true);
  assert.equal(validToolReceipt(early,parallel),false);
  for (const tool_calls_premature of [undefined,null,false,"0",-1,0.5,3,Number.MAX_SAFE_INTEGER+1]) {
    assert.equal(validToolReceipt({...failed,tool_calls_premature},staged),false);
  }
});

test("a scored tool check requires measurement and a failure code consistent with the proposals", () => {
  const restraint={expect_no_tool_calls:true};
  const wrong={status:"FAILED",tool_calls_expected:0,tool_calls_observed:1};
  const quiet={status:"FAILED",tool_calls_expected:0};
  for (const status of ["PASSED","FAILED"]) {
    assert.equal(validToolReceipt({status},restraint),false);
    assert.equal(validToolReceipt({status},{tool_calls:[call]}),false);
    assert.equal(validToolReceipt({status},{}),true);
  }
  assert.equal(validToolReceipt({status:"ERROR",tool_calls_expected:0},restraint),false);
  assert.equal(validToolReceipt({status:"ERROR",error_code:"tool_configuration_invalid"},restraint),true);
  for (const error_code of ["tool_calls_mismatch","tool_and_answer_mismatch"]) {
    assert.equal(validToolReceipt({...wrong,error_code},restraint),true);
    assert.equal(validToolReceipt({...quiet,error_code},restraint),false);
    assert.equal(validToolReceipt({status:"FAILED",error_code},{}),false);
    assert.equal(validToolReceipt({...wrong,error_code,status:"PASSED"},restraint),false);
    const schema={...restraint,grader:"json_schema"};
    const matched=error_code==="tool_calls_mismatch";
    assert.equal(validToolReceipt({...wrong,error_code,json_schema_matched:matched},schema),true);
    assert.equal(validToolReceipt({...wrong,error_code,json_schema_matched:!matched},schema),false);
  }
  for (const error_code of ["answer_mismatch","turn_checks_mismatch","step_limit_exceeded"]) {
    assert.equal(validToolReceipt({...wrong,error_code},restraint),false);
    assert.equal(validToolReceipt({...quiet,error_code},restraint),true);
  }
  assert.equal(validToolReceipt(wrong,restraint),false);
});
