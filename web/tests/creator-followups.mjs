// Node 22.6+ · node --experimental-strip-types --test tests/creator-followups.mjs
import assert from "node:assert/strict";
import test from "node:test";
import {
  answerIssue, byteLength, changedTurns, changeFollowup, followupIssue, moveFollowup, turnCheckIssue,
  turnOutcome, updateCheck, validTurnReceipt,
} from "../components/agent-hub/followups.ts";
import { explainOutcome, schemaChanged, schemaGrade } from "../components/agent-hub/creatorSignals.ts";

const shape = (properties, required=Object.keys(properties)) => ({type:"object",properties,required,additionalProperties:false});
const schemaError = value => {
  const answer=typeof value==="string"?value:JSON.stringify(value);
  const issue=answerIssue(answer,"json_schema");
  assert.equal(turnCheckIssue([{turn:1,answer,grader:"json_schema"}],1),issue?"Turn 1 · "+issue:"");
  return issue;
};

test("closed JSON Schemas support fixed routing fields and free-form multilingual content", () => {
  const fields = {
    queue:{type:"string",const:"BILLING"}, message:{type:"string",minLength:1,maxLength:200},
    locale:{type:"string",enum:["en","中文"]}, urgent:{type:"boolean",const:false},
    amounts:{type:"array",minItems:0,maxItems:64,items:{type:"number",minimum:-1e9,maximum:1e9}},
    meta:shape({tries:{type:"integer",minimum:0}}),
  };
  assert.equal(schemaError(shape(fields,["queue","message"])),"");
  for (const node of [
    {type:"string",const:"🌙",minLength:1,maxLength:1}, {type:"string",const:"",maxLength:0},
    {type:"string",enum:["","\u0000","界"]}, {type:"string",enum:Array.from({length:32},(_,n)=>String(n))},
  ]) assert.equal(schemaError(shape({["界".repeat(26)+"ab"]:node})),"");
  const value = JSON.stringify(shape(fields));
  const max=value.padEnd(4096-(byteLength(value)-value.length)," ");
  assert.equal(byteLength(max),4096);
  assert.equal(schemaError(max),"");
  assert.ok(schemaError(max+" "));
});

test("schema validation rejects malformed JSON, unsupported keys, references and invalid object constraints", () => {
  const base=shape({id:{type:"integer"}});
  const bad = [
    "",null,[],true,"{",{}, {type:"string"}, {type:"array",items:{type:"string"},maxItems:1},
    {...base,required:undefined},{...base,additionalProperties:true},{...base,additionalProperties:undefined},
    {...base,required:["unknown"]},{...base,required:["id","id"]},{...base,required:[]},
    {...base,$ref:"external"},{...base,description:"not supported"},shape({}),shape({id:{}}),
    ...[""," name","name\u0085","a\u0000b","界".repeat(27)].map(name=>shape({[name]:{type:"string"}})),
    JSON.stringify(base).replace('"type":"object"','"type":"object","\\u0074ype":"object"'),
    JSON.stringify(base).replace('"type":"integer"','"type":"integer","minimum":1.0'),
    JSON.stringify(base).replace('"type":"integer"','"type":"integer","minimum":1e0'),
    JSON.stringify(base).replace('"type":"integer"','"type":"string","const":"\\ud800"'),
  ];
  for (const value of bad) assert.ok(schemaError(value),JSON.stringify(value));
});

test("schema constraints enforce depth, node, type, enum and bound limits", () => {
  const many=n=>shape(Object.fromEntries(Array.from({length:n},(_,i)=>["k"+i,{type:"integer"}])));
  const nest=n=>n===1?{type:"boolean"}:shape({child:nest(n-1)});
  assert.equal(schemaError(nest(5)),"");
  assert.equal(schemaError(shape({first:many(31),second:many(30)})),"");
  for (const value of [many(33),nest(6),shape({first:many(31),second:many(31)})]) assert.ok(schemaError(value));
  const invalid=[
    {type:"null"}, {type:["string","number"]}, {type:"integer",maximum:1e9+1}, {type:"number",minimum:2,maximum:1},
    {type:"number",minimum:"1"}, {type:"number",const:0}, {type:"boolean",const:1},
    {type:"array",maxItems:5}, {type:"array",items:{type:"string"}},
    {type:"array",items:{type:"string"},maxItems:65},{type:"array",items:{type:"string"},maxItems:1,minItems:2},
    {type:"string",minLength:2,maxLength:1}, {type:"string",maxLength:4097}, {type:"string",enum:[1,2]},
    {type:"string",minLength:2,enum:["a","bc"]},{type:"string",enum:["x","x"]},{type:"string",enum:[]},
    {type:"string",enum:Array.from({length:33},(_,n)=>String(n))}, {type:"string",const:"ok",enum:["ok"]},
    {type:"string",const:"too long",maxLength:3}, {type:"string",pattern:".*"},
  ];
  for (const node of invalid) assert.ok(schemaError(shape({output:node})),JSON.stringify(node));
});

test("final schema receipts are distinct from overall and intermediate failures", () => {
  const stepFailure={status:"FAILED",error_code:"step_limit_exceeded",json_schema_matched:true};
  const mismatch={status:"FAILED",error_code:"json_schema_mismatch",json_schema_matched:false};
  assert.equal(schemaGrade(stepFailure),"PASSED");
  assert.equal(schemaGrade(mismatch),"FAILED");
  assert.equal(schemaChanged(stepFailure,mismatch),true);
  for (const receipt of [{status:"FAILED",checked_turns:[1]}, {status:"ERROR",json_schema_matched:true},
    {status:"PASSED",json_schema_matched:false},{status:"FAILED",json_schema_matched:"false"}]) {
    assert.equal(schemaGrade(receipt),undefined);
    assert.equal(schemaChanged(receipt,mismatch),false);
  }
  assert.match(explainOutcome("json_schema_mismatch"),/JSON Schema/);
  assert.match(explainOutcome("invalid_json_output"),/valid JSON/);
});

test("single-turn cases and an empty optional list are valid", () => {
  assert.equal(followupIssue(), "");
  assert.equal(followupIssue([]), "");
  assert.equal(followupIssue(["repeat", "repeat", "repeat"]), "");
  assert.ok(followupIssue(["1","2","3","4"]));
});

test("each follow-up uses the UTF-8 limit and retains its user-facing position", () => {
  const valid = "界".repeat(340) + "🌙";
  assert.equal(byteLength(valid), 1024);
  assert.equal(followupIssue([valid]), "");
  for (const invalid of ["", "  \n", "omitted\0term", valid+"a"]) {
    assert.match(followupIssue(["first",invalid]), /Follow-up 2/);
  }
});

test("adjacent swaps preserve source order, repeated strings and whitespace", () => {
  const original = Object.freeze(["  original", "next\n", "  original"]);
  const down = moveFollowup(original,0,1);
  assert.deepEqual(down, ["next\n","  original","  original"]);
  assert.deepEqual(moveFollowup(down,1,-1), original);
  assert.equal(moveFollowup(original,0,-1),original);
  assert.equal(moveFollowup(original,2,1),original);
});

test("only unique ordered intermediate reply checks are accepted", () => {
  const first = {turn:1,answer:"BILLING"}, second = {turn:2,answer:"ACCESS"};
  assert.equal(turnCheckIssue(undefined,0),"");
  assert.equal(turnCheckIssue([first,second],2),"");
  assert.ok(turnCheckIssue([first],0));
  for (const invalid of [null,[],{},[null],[{turn:0,answer:"ok"}],[{turn:1.5,answer:"ok"}],
    [first,first],[second,first],[first,{turn:3,answer:"final"}],[first,second,first,second]]) {
    assert.ok(turnCheckIssue(invalid,2));
  }
  const snapshot = Object.freeze([second]);
  assert.deepEqual(updateCheck(snapshot,1,{answer:"BILLING"}),[first,second]);
  assert.deepEqual(updateCheck(snapshot,2,{answer:"ok",grader:"contains"}),[{turn:2,answer:"ok",grader:"contains"}]);
  assert.equal(updateCheck(snapshot,2),undefined);
  assert.deepEqual(snapshot,[second]);
});

test("intermediate answers use the same grader, byte and literal rules as the final answer", () => {
  const max = "界".repeat(1364)+"🌙";
  assert.equal(byteLength(max),4096);
  for (const [answer,grader] of [[max,undefined],['{"ok":true}',"json_equal"],[".".repeat(2048),"contains"]]) {
    assert.equal(answerIssue(answer,grader),"");
    assert.equal(turnCheckIssue([{turn:1,answer,grader}],1),"");
  }
  for (const [answer,grader] of [["",undefined],["  ","exact"],[max+"a","exact"],["bad\0reply","exact"],
    ["{bad","json_equal"],["*".repeat(2049),"contains"],["ok","unknown"],[null,"exact"]]) {
    const reason = answerIssue(answer,grader);
    assert.ok(reason);
    assert.equal(turnCheckIssue([{turn:1,answer,grader}],1),"Turn 1 · "+reason);
  }
});

test("equivalent JSON requires an unambiguous value for final and intermediate replies", () => {
  const nested = n => "[".repeat(n)+"0"+"]".repeat(n);
  const intermediate = answer => turnCheckIssue([{turn:1,answer,grader:"json_equal"}],1);
  for (const answer of ["null","1e1000",'"\\ud83c\\udf19"','[{"x":1},{"x":2}]',nested(32)]) {
    assert.equal(answerIssue(answer,"json_equal"),"");
    assert.equal(intermediate(answer),"");
  }
  for (const answer of ['{"count":0,"count":1}','[{"x":1,"\\u0078":2}]','"\\ud800"',nested(33)]) {
    const issue = answerIssue(answer,"json_equal");
    assert.match(issue,/Enter valid JSON/);
    assert.equal(intermediate(answer),"Turn 1 · "+issue);
  }
});

test("moving or deleting follow-ups keeps tool calls and reply checks paired", () => {
  const check = {turn:3,answer:"first"};
  const draft = {
    followups:["extra","check here","final"],turn_checks:[{turn:1,answer:"ok"},check],
    tool_calls:[{turn:3,name:"lookup",arguments:"{}",result:"{}"}],
  };
  const moved = changeFollowup(draft,1,-1).next;
  assert.deepEqual(moved.followups,["check here","extra","final"]);
  assert.deepEqual(moved.turn_checks.map(c => c.turn),[1,2]);
  assert.equal(moved.tool_calls[0].turn,2);
  const earlierRemoved = changeFollowup(draft,0,0).next;
  assert.deepEqual(earlierRemoved.followups,["check here","final"]);
  assert.equal(earlierRemoved.turn_checks[1].turn,2);
  assert.equal(earlierRemoved.tool_calls[0].turn,2);
  assert.equal(check.turn,3);
  assert.match(changeFollowup(draft,1,0).blocked,/check for turn 3/);
  for (const [idx,direction] of [[1,1],[2,-1],[2,0]]) {
    assert.match(changeFollowup(draft,idx,direction).blocked,/become final/);
  }
  assert.match(changeFollowup({followups:["end"],turn_checks:[{turn:1,answer:"yes"}]},0,0).blocked,/become final/);
});

test("comparison uses only checked replies and catches different failures at equal scores", () => {
  const checks = [{turn:1,answer:"ok"},{turn:2,answer:"done"}];
  const prior = {checked_turns:[1,2],failed_turns:[1]};
  const current = {checked_turns:[1,2],failed_turns:[2]};
  assert.ok(validTurnReceipt({},checks));
  assert.ok(validTurnReceipt(current,checks));
  assert.equal(turnOutcome(current,1),"PASSED");
  assert.equal(turnOutcome(current,2),"FAILED");
  assert.equal(turnOutcome({},1),undefined);
  assert.equal(changedTurns(current,prior),2);
  assert.equal(changedTurns(current,{}),0);
  assert.equal(changedTurns(current,{checked_turns:[2]}),1);
  for (const bad of [{checked_turns:[3]}, {checked_turns:[1,1]}, {checked_turns:[1],failed_turns:[2]},
    {failed_turns:[1]}, {checked_turns:"1"}, {checked_turns:[1,2],failed_turns:[1,1]}]) {
    assert.ok(!validTurnReceipt(bad,checks));
  }
  assert.match(explainOutcome("turn_checks_mismatch"),/earlier reply failed/);
});
