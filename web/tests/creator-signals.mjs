// Node 22.6+ · node --experimental-strip-types --test tests/creator-signals.mjs
import assert from "node:assert/strict";
import test from "node:test";
import {
  continuationLabel, diagnosticOnly, eventDecisionChanged, eventDecisionLabel, explainOutcome, feedbackBreakdown, feedbackDiagnosis, feedbackLabel, liveFeedbackRows, modelDifference, modelLabel, pairedGrades,
} from "../components/agent-hub/creatorSignals.ts";
import { draftConversationCount } from "../components/agent-hub/offlineTools.ts";
import { liveReviewProgress, verifiedEventMetrics } from "../components/agent-hub/eventMetrics.ts";

const eventMetrics = {total:10, pending:2, errors:1, unknown:1, true_positives:3, false_positives:1,
  true_negatives:1, false_negatives:1, recall:0.75, false_positive_rate:0.5, miss_rate:0.25};

const arm = {pending:0,failed:0,true_positives:2,false_positives:3,true_negatives:7,false_negatives:4};
const reviews = {requires_publish:true,requires_suppress:true,baseline:{...arm,content_correct:2},
  candidate:{...arm,true_positives:8,content_correct:8}};

test("live reviews count each expected decision and version independently", () => {
  const progress = liveReviewProgress(reviews);
  assert.deepEqual(progress.baseline.publish,{reviewed:6,correct:2,mistakes:4});
  assert.deepEqual(progress.baseline.suppress,{reviewed:10,correct:7,mistakes:3});
  assert.equal(progress.candidate.publish.reviewed,12);
  assert.equal(progress.paused,false);
  assert.equal(progress.failures,false);
  for (const key of ["baseline","candidate"]) {
    const pending = liveReviewProgress({...reviews,[key]:{...reviews[key],pending:3}});
    assert.equal(pending.paused,true);
    assert.deepEqual(pending[key].publish,progress[key].publish);
    const failed = liveReviewProgress({...reviews,[key]:{...reviews[key],failed:9}});
    assert.equal(failed.failures,true);
    assert.equal(failed.paused,false);
    assert.deepEqual(failed[key].suppress,progress[key].suppress);
  }
  for (const flag of ["requires_publish","requires_suppress"]) {
    assert.deepEqual(liveReviewProgress({...reviews,[flag]:false}),progress);
  }
});

test("content reviews use only correctly sent briefings and pause promotion until both arms are complete", () => {
  const progress = liveReviewProgress(reviews);
  assert.deepEqual(progress.baseline.content,{reviewed:2,incorrect:0,pending:0,errorRate:0});
  for (const key of ["baseline","candidate"]) {
    const absent = liveReviewProgress({...reviews,[key]:arm});
    assert.deepEqual(absent[key].content,{reviewed:0,incorrect:0,pending:2,errorRate:null});
    assert.equal(absent.paused,true);
    const partial = liveReviewProgress({...reviews,[key]:{...arm,content_incorrect:1}});
    assert.deepEqual(partial[key].content,{reviewed:1,incorrect:1,pending:1,errorRate:1});
    assert.equal(partial.paused,true);
    assert.deepEqual(partial[key].publish,absent[key].publish);
    const complete = liveReviewProgress({...reviews,[key]:{...arm,content_correct:1,content_incorrect:1}});
    assert.deepEqual(complete[key].content,{reviewed:2,incorrect:1,pending:0,errorRate:0.5});
    assert.equal(complete.paused,false);
    const empty = liveReviewProgress({...reviews,[key]:{...arm,true_positives:0}});
    assert.deepEqual(empty[key].content,{reviewed:0,incorrect:0,pending:0,errorRate:null});
    assert.equal(empty.paused,false);
  }
});

test("content counts reject malformed, excessive and overflowing reviews", () => {
  for (const field of ["content_correct","content_incorrect"]) {
    for (const value of [null,-1,0.5,NaN,"0",false,3,Number.MAX_SAFE_INTEGER+1]) {
      assert.equal(liveReviewProgress({...reviews,baseline:{...arm,[field]:value}}),null);
    }
  }
  assert.equal(liveReviewProgress({...reviews,candidate:{...arm,content_correct:2,content_incorrect:1}}),null);
  assert.equal(liveReviewProgress({...reviews,candidate:{...arm,true_positives:Number.MAX_SAFE_INTEGER,
    false_negatives:0,content_correct:Number.MAX_SAFE_INTEGER,content_incorrect:1}}),null);
});

test("missing or malformed live evidence cannot imply a completed review", () => {
  for (const raw of [undefined,null,{},false,{...reviews,baseline:null},{...reviews,requires_publish:0},
    {...reviews,requires_suppress:undefined},{...reviews,requires_publish:false,requires_suppress:false}]) {
    assert.equal(liveReviewProgress(raw),null);
  }
  for (const field of Object.keys(arm)) {
    for (const value of [null,undefined,-1,0.5,NaN,"0",Number.MAX_SAFE_INTEGER+1]) {
      assert.equal(liveReviewProgress({...reviews,candidate:{...arm,[field]:value}}),null);
    }
  }
  assert.equal(liveReviewProgress({...reviews,baseline:{...arm,true_positives:Number.MAX_SAFE_INTEGER}}),null);
});

test("aggregate feedback accepts review-specific reasons without losing ordinary votes", () => {
  assert.deepEqual(feedbackBreakdown(6,{false_positive:2,false_negative:1,wrong_tool:1}),[
    {label:"False alarm · 误报",count:2},{label:"Wrong tool",count:1},{label:"Missed briefing · 漏报",count:1},
    {label:"Unclassified",count:2},
  ]);
  assert.equal(feedbackBreakdown(3,{false_positive:2,false_negative:2}),null);
  assert.match(explainOutcome("canary briefing content regression exceeded policy: incorrect_briefing"),/briefing content error rate.*正文错误率/);
  assert.deepEqual(feedbackBreakdown(2,{incorrect_briefing:2}),[{label:"Incorrect briefing content · 正文错误",count:2}]);
  const chat={incorrect_answer:0,wrong_tool:0,missed_context:0,incomplete_task:0,slow_response:0,unclassified:0};
  assert.equal(liveFeedbackRows({baseline:chat,candidate:{...chat,incorrect_briefing:1}},2,2),null);
});

test("decision rates use scored positive and negative denominators only", () => {
  assert.deepEqual(verifiedEventMetrics(eventMetrics,10),eventMetrics);
  const absent = {total:4,pending:2,errors:1,unknown:1,true_positives:0,false_positives:0,true_negatives:0,
    false_negatives:0,recall:null,false_positive_rate:null,miss_rate:null};
  const positive = {...absent,total:7,true_positives:2,false_negatives:1,recall:2/3,miss_rate:1/3};
  const negative = {...absent,total:5,true_negatives:1,false_positive_rate:0};
  for (const metrics of [absent, positive, negative]) {
    assert.equal(verifiedEventMetrics(metrics,metrics.total),metrics);
    for (const key of ["recall","false_positive_rate","miss_rate"]) {
      assert.equal(verifiedEventMetrics({...metrics,[key]:metrics[key]===null?0:null},metrics.total),null);
      assert.equal(verifiedEventMetrics({...metrics,[key]:undefined},metrics.total),null);
    }
  }
});

test("legacy, inconsistent or partial event aggregates cannot fabricate measured rates", () => {
  for (const raw of [null,{},undefined,"",[],false]) assert.equal(verifiedEventMetrics(raw,10),null);
  for (const n of [0,1,9,11,NaN,33]) assert.equal(verifiedEventMetrics(eventMetrics,n),null);
  for (const patch of [
    {pending:0},{errors:2},{unknown:0},{errors:"1"},{false_negatives:-1,unknown:3},
    {true_positives:2.5,unknown:1.5},{false_positives:null},{true_negatives:undefined},
    {recall:1},{miss_rate:0.5},{false_positive_rate:1/6},{recall:"0.75"},{recall:null},{recall:NaN}
  ]) assert.equal(verifiedEventMetrics({...eventMetrics,...patch},10),null);
});

test("event coverage counts prompt and canonical input separately from ordinary follow-ups", () => {
  const first = {prompt:" Notify ME ",event_payload:'{"a":"界","b":1}',answer:"yes"};
  const clone = {prompt:"notify me",event_payload:'{ "b":1, "a":"\\u754c" }',expect_suppressed:true,answer:""};
  assert.equal(draftConversationCount([first,clone]),1);
  assert.equal(draftConversationCount([first,{...clone,prompt:"Notify everyone"}]),2);
  assert.equal(draftConversationCount([first,{...clone,event_payload:'{"a":"界","b":1.0}'}]),2);
  assert.equal(draftConversationCount([first,{prompt:"notify me",followups:[first.event_payload]}]),2);
  assert.equal(draftConversationCount([first,{...clone,event_payload:"broken"}]),1);
});

test("absent decisions never imply silence and decision changes are measured outcomes", () => {
  const publish = {id:"event",status:"PASSED",model:"model",event_decision:"publish"};
  const silent = {...publish,status:"FAILED",event_decision:"suppress"};
  assert.equal(eventDecisionLabel(publish.event_decision),"Publish briefing");
  assert.equal(eventDecisionLabel(silent.event_decision),"Stay silent");
  assert.match(explainOutcome("event_decision_mismatch"),/did not match/);
  assert.match(explainOutcome("event_decision_mismatch","publish"),/drafted a briefing/);
  assert.match(explainOutcome("event_decision_mismatch","suppress"),/stayed silent when a briefing was expected/);
  for (const value of [null,undefined,"",false,"suppressed"]) {
    assert.equal(eventDecisionLabel(value),"Decision unavailable");
    assert.equal(eventDecisionChanged(silent,{event_decision:value}),false);
  }
  assert.equal(eventDecisionChanged(publish,silent),true);
  assert.equal(eventDecisionChanged(silent,publish),true);
  assert.equal(eventDecisionChanged(publish,publish),false);
  assert.equal(pairedGrades([publish],[silent]).fixed,1);
  assert.equal(pairedGrades([publish],[{...silent,model:"other"}]).uncertain,1);
});

test("equal pass rates can hide a fix and a regression even after reordering", () => {
  const current = [{ id:"a", model:"m", status:"PASSED" }, { id:"b", model:"m", status:"FAILED" }];
  const previous = [{ id:"b", model:"m", status:"PASSED" }, { id:"a", model:"m", status:"FAILED" }];
  assert.deepEqual(pairedGrades(current, previous), {fixed:1, regressed:1, unchanged:0, uncertain:0});
  assert.equal(pairedGrades(current, [previous[0], previous[0]]), null);
  assert.equal(pairedGrades(current, [previous[0], {...previous[1], status:"ERROR"}]), null);
  assert.equal(pairedGrades(current, [{...previous[0], model:"x"}, {...previous[1], model:undefined}]).uncertain, 2);
});

test("like-for-like results keep provider defaults distinct from explicit reasoning effort", () => {
  const current = {id:"a", model:"m", status:"PASSED"};
  const previous = {...current, status:"FAILED"};
  const fixed = {fixed:1, regressed:0, unchanged:0, uncertain:0};
  assert.equal(modelLabel(current),"m");
  assert.deepEqual(pairedGrades([current],[previous]),fixed);
  for (const effort of ["none","minimal","low","medium","high","xhigh"]) {
    const row = {...current, reasoning_effort:effort};
    assert.equal(modelLabel(row),"m · Reasoning effort "+effort);
    assert.deepEqual(pairedGrades([row],[{...previous,reasoning_effort:effort}]),fixed);
    assert.match(modelDifference(row,previous),/Reasoning effort/);
    assert.match(modelDifference(previous,row),/Reasoning effort/);
    assert.deepEqual(pairedGrades([row],[previous]),{fixed:0, regressed:0, unchanged:0, uncertain:1});
  }
});

test("different, missing and unknown model settings never count as a fix or regression", () => {
  const high = {id:"a", model:"m", reasoning_effort:"high", status:"PASSED"};
  const low = {...high, reasoning_effort:"low",status:"FAILED"};
  const excluded = {fixed:0, regressed:0, unchanged:0, uncertain:1};
  assert.deepEqual(pairedGrades([high],[low]),excluded);
  assert.deepEqual(pairedGrades([low],[high]),excluded);
  for (const model of [undefined,""," [redacted] ",null,17]) {
    assert.equal(modelLabel({...high,model}),"Model unavailable");
    assert.deepEqual(pairedGrades([{...high,model}],[{...high,model}]),excluded);
  }
  for (const effort of ["","unknown",null,"HIGH",42]) {
    const row = {...high,reasoning_effort:effort};
    assert.equal(modelLabel(row),"m · Reasoning effort unavailable");
    assert.deepEqual(pairedGrades([row],[{...row,status:"FAILED"}]),excluded);
  }
});

test("tool history compares by continuation mode and keeps zero distinct from an unobserved count", () => {
  const base = {id:"a", model:"m", status:"PASSED"};
  const checkpoint = {...base, continuation_mode:"checkpoint"};
  const withReplay = {...checkpoint, replayed_batches:8};
  const disabled = {...base, continuation_mode:"disabled", replayed_batches:0};
  assert.equal(continuationLabel(base),"");
  assert.equal(continuationLabel(checkpoint),"Continuation · Checkpoint · Replay count unavailable");
  assert.equal(continuationLabel(disabled),"Continuation · Disabled · 0 batches replayed");
  assert.equal(continuationLabel({...checkpoint,replayed_batches:1}),"Continuation · Checkpoint · 1 batch replayed");
  for (const [row,prior] of [[base,base],[disabled,disabled],[withReplay,checkpoint],[withReplay,{...checkpoint,replayed_batches:0}]]) {
    assert.deepEqual(pairedGrades([row],[{...prior,status:"FAILED"}]),{fixed:1,regressed:0,unchanged:0,uncertain:0});
  }
  for (const [row,prior] of [[base,checkpoint],[disabled,base],[checkpoint,disabled]]) {
    assert.match(modelDifference(row,prior),/Continuation mode/);
    assert.match(modelDifference(prior,row),/Continuation mode/);
    assert.deepEqual(pairedGrades([row],[{...prior,status:"FAILED"}]),{fixed:0,regressed:0,unchanged:0,uncertain:1});
  }
});

test("malformed continuation receipts cannot imply a measured replay or comparable settings", () => {
  for (const details of [
    {replayed_batches:0}, {continuation_mode:null}, {continuation_mode:"unknown"},
    {continuation_mode:"disabled",replayed_batches:1},
    ...[-1,0.5,"2",null,NaN,Number.MAX_SAFE_INTEGER+1].map(count=>({continuation_mode:"checkpoint",replayed_batches:count})),
  ]) {
    const row = {id:"a", model:"m", status:"PASSED", ...details};
    assert.equal(continuationLabel(row),"Continuation details unavailable");
    assert.equal(pairedGrades([row],[row]).uncertain,1);
  }
});

test("reviewed briefing errors require a matching baseline failure before synthesis", () => {
  const reason = "briefing_feedback_not_reproduced";
  const gap = feedbackDiagnosis({rollout_status:"REJECTED", reason});
  assert.match(gap.en, /did not reproduce.*training.*No candidate.*distinct synthetic events.*publish/);
  assert.match(gap.zh, /误报或漏报.*未生成候选.*应提醒和应静默.*发布新版测试集/);
});

test("creator diagnosis uses the baseline summary and never infers missing checks from vote counts", () => {
  const campaign = {rollout_status:"REJECTED", reason:"business_feedback_not_reproduced",
    diagnosis_summary:"Baseline v2 did not reproduce missed context in the training cases."};
  const gap = feedbackDiagnosis({...campaign, business_feedback_reasons:{missed_context:1,wrong_tool:4}});
  assert.equal(gap.summary, campaign.diagnosis_summary);
  assert.deepEqual(gap, feedbackDiagnosis(campaign));
  assert.match(gap.en, /No candidate.*publish.*final answers.*tool calls.*follow-ups.*milestones.*structure.*events/);
  assert.match(gap.zh, /未生成候选.*最终答案.*工具调用.*多轮追问.*里程碑.*输出结构.*合成事件.*发布新版测试集/);
  assert.equal(feedbackDiagnosis({...campaign,diagnosis_summary:{private:"hidden"}}).summary, "");
});

test("only explicit baseline rejections receive a feedback diagnosis", () => {
  for (const reason of ["business_feedback_not_reproduced", "briefing_feedback_not_reproduced"]) {
    for (const rollout_status of ["RUNNING", "FAILED", "ROLLED_BACK", "CANARY_ACTIVE"]) {
      assert.equal(feedbackDiagnosis({rollout_status,reason}), null);
    }
  }
  assert.equal(feedbackDiagnosis({rollout_status:"REJECTED",reason:"creator_suite_requires_two_distinct_conversations"}), null);
  assert.equal(feedbackDiagnosis({rollout_status:"REJECTED"}), null);
});

test("diagnosis follows the published flag and older metadata stays usable", () => {
  assert.equal(diagnosticOnly(), false);
  assert.equal(diagnosticOnly(null), false);
  assert.equal(diagnosticOnly({case_count:1}), true);
  assert.equal(diagnosticOnly({case_count:2}), false);
  assert.equal(diagnosticOnly({case_count:2,diagnostic_only:true}), true);
  assert.equal(diagnosticOnly({case_count:3,diagnostic_only:false}), false);
});

test("only normalized prompts and ordered follow-ups count as conversations", () => {
  const first = Object.freeze({id:"a",prompt:"  Change\u3000PLAN  ",answer:"Yes",followups:["How soon?", "What cost?"]});
  const second = {id:"b",prompt:"change plan",answer:"No",grader:"contains",followups:["how\nsoon?", "WHAT COST?"]};
  assert.equal(draftConversationCount([first, second]), 1);
  assert.equal(draftConversationCount([first, {...second,followups:[...second.followups].reverse()}]), 2);
  assert.equal(draftConversationCount([first, {...second,prompt:"Change billing address"}]), 2);
  assert.equal(draftConversationCount([first, {...second,followups:[]}, {prompt:"change plan"}]), 2);
  assert.equal(draftConversationCount([{prompt:" "}]), 0);
  assert.equal(draftConversationCount([first, {prompt:"Reset",followups:[""]}]), 1);
  assert.equal(draftConversationCount([{prompt:"İΣ\u0085NOW"}, {prompt:"iσ now"}]), 1);
  assert.equal(first.prompt, "  Change\u3000PLAN  ");
});

test("only an eligible recorded vote count identifies a feedback trigger", () => {
  for (const invalid of [undefined,null,0,-1,1.5,"3",65,NaN]) assert.equal(feedbackLabel(invalid),"");
  assert.equal(feedbackLabel(1),"1 issue report");
  assert.equal(feedbackLabel(3),"3 issue reports");
  assert.equal(feedbackLabel(64),"64 issue reports");
});

test("reason counts rank user selections with deterministic ties and a separate remainder", () => {
  const reasons = Object.freeze({
    slow_response:1, incomplete_task:2, missed_context:2, wrong_tool:4, incorrect_answer:3,
  });
  assert.deepEqual(feedbackBreakdown(18,reasons),[
    {label:"Wrong tool",count:4},
    {label:"Incorrect answer",count:3},
    {label:"Missed context",count:2},
    {label:"Incomplete task",count:2},
    {label:"Slow response",count:1},
    {label:"Unclassified",count:6},
  ]);
  assert.deepEqual(feedbackBreakdown(64,{slow_response:64}),[{label:"Slow response",count:64}]);
});

test("legacy or inconsistent feedback never exposes a partial reason chart or an arbitrary label", () => {
  for (const total of [undefined,0,65,NaN,1.5,"3"]) assert.equal(feedbackBreakdown(total,{wrong_tool:1}),null);
  for (const raw of [undefined,null,{},[],3,"stale",{wrong_tool:0},{missed_context:-1},{slow_response:0.5},
    {incorrect_answer:"1"},{wrong_tool:NaN},{slow_response:65},{incomplete_task:3,wrong_tool:1},
    {wrong_tool:1,customer_text:1},JSON.parse('{"__proto__":1}'),{constructor:1},{toString:1}]) {
    assert.equal(feedbackBreakdown(3,raw),null);
  }
});

test("failure explanations preserve unknown and legacy codes", () => {
  assert.match(explainOutcome("creator_suite_requires_two_distinct_conversations"),/different prompt or follow-up/);
  assert.match(explainOutcome("step_limit_exceeded"),/exceeded the step limit/);
  assert.match(explainOutcome("answer_mismatch"),/expected result/);
  assert.match(explainOutcome("answer_and_step_limit"),/did not match.*exceeded the step limit/);
  assert.match(explainOutcome("invalid_json_output"),/valid JSON/);
  assert.match(explainOutcome("required_text_missing"),/required phrase/);
  assert.match(explainOutcome("incomplete_trajectory"),/verify the result/);
  assert.equal(explainOutcome("legacy_model_error"),"legacy_model_error");
  assert.equal(explainOutcome("__proto__"),"__proto__");
});
