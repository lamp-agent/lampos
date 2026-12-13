import { useId, useRef, type Ref } from "react";
import { ArrowDown, ArrowUp, Plus, Trash2 } from "lucide-react";
import {
  answerIssue, byteLength, changeFollowup, graderLabels, maxFollowupBytes, maxFollowups, updateCheck,
  type Dialogue, type Grader, type TurnCheck,
} from "./followups";
import { queueSchema } from "./quality";
import { SchemaFields } from "./SchemaFields";

export function ReplyRule({ turn, answer, grader, update, inputRef }: {
  turn?: number; answer: string; grader?: Grader; update: (patch: Partial<Pick<TurnCheck,"answer"|"grader">>) => void;
  inputRef?: Ref<HTMLTextAreaElement>;
}) {
  const help = useId();
  const schema = grader === "json_schema";
  const label = turn ? "Turn " + turn + " scoring rule" : "Scoring rule";
  const name = schema ? (turn ? "JSON Schema for turn "+turn : "Final JSON Schema") :
    (turn ? "Expected reply for turn "+turn : "Expected answer");
  const bytes = byteLength(answer);
  const issue = schema && answer ? answerIssue(answer,grader) : "";
  return <>
    <label>{label}<select aria-label={label} value={grader || "exact"} onChange={e => update({grader:e.target.value as Grader})}>
      {Object.entries(graderLabels).map(([id,name]) => <option key={id} value={id}>{name}</option>)}
    </select></label>
    <label>{name}
      <textarea ref={inputRef} className={schema ? "schema-input" : undefined} rows={schema ? 8 : 2} maxLength={4096}
        spellCheck={schema ? false : undefined} aria-label={name} aria-describedby={help}
        aria-invalid={bytes>4096 || !!issue} value={answer} onChange={e => update({answer:e.target.value})}/>
      <small id={help}>{bytes} / 4,096 bytes · {issue || "Used only for scoring"}</small>
    </label>
    {schema && <>
      {answer && !issue && <SchemaFields answer={answer}/>}
      {!answer && <button type="button" className="text-btn studio-add-check" onClick={() => update({answer:queueSchema("BILLING")})}>
        <Plus size={14}/> Insert billing example · <span lang="zh-CN">填入示例</span>
      </button>}
      <details className="studio-schema">
        <summary>Fixed fields, flexible wording · <span lang="zh-CN">固定字段，文案可变</span></summary>
        <p>Ask for JSON in the prompt. Set queue with const and allow any short message. Both fields are required in this example.</p>
        <p lang="zh-CN">在提示中要求只返回 JSON。示例用 const 固定队列，允许建议文案自由变化。两个字段都必填。</p>
        <pre>{queueSchema("BILLING")}</pre>
        <small>Valid reply · <span lang="zh-CN">合格示例</span></small>
        <pre>{'{"queue":"BILLING","message":"Please check the duplicate charge."}'}</pre>
        <p>Use inline object, array, string, number, integer or boolean rules. Close every object with additionalProperties set to false. Arrays require items and maxItems.</p>
        <p lang="zh-CN">对象需定义 properties、required 并禁止额外字段，数组需定义 items 和 maxItems。最多 5 层、64 个节点。</p>
      </details>
    </>}
  </>;
}

function ReplyCheck({ turn, checks, update }: {
  turn: number; checks?: TurnCheck[]; update: (checks?: TurnCheck[]) => void;
}) {
  const check = checks?.find(row => row.turn === turn);
  const add = useRef<HTMLButtonElement>(null);
  const reply = useRef<HTMLTextAreaElement>(null);
  const label = "Turn " + turn;
  if (!check) return <button type="button" className="text-btn studio-add-check" ref={add} onClick={() => {
    update(updateCheck(checks,turn,{answer:"",grader:"exact"}));
    requestAnimationFrame(() => reply.current?.focus());
  }}><Plus size={14}/> Check reply to turn {turn}</button>;
  return <div className="studio-reply-check" role="group" aria-label={label+" check"}>
    <div className="studio-line">
      <strong>Check reply to turn {turn}</strong>
      <button type="button" className="text-btn" aria-label={"Remove turn "+turn+" check"} onClick={() => {
        update(updateCheck(checks,turn));
        requestAnimationFrame(() => add.current?.focus());
      }}><Trash2 size={14}/> Remove check</button>
    </div>
    <ReplyRule turn={turn} grader={check.grader} answer={check.answer} inputRef={reply}
      update={patch => update(updateCheck(checks,turn,{...check,...patch}))}/>
  </div>;
}

export function FollowupFields({ draft, update }: { draft: Dialogue; update: (next: Dialogue) => void }) {
  const { followups: rows, turn_checks: checks } = draft;
  const group = useRef<HTMLDivElement>(null);
  const add = useRef<HTMLButtonElement>(null);
  function change(next: Dialogue, index: number) {
    update(next);
    requestAnimationFrame(() => {
      const field = group.current?.querySelectorAll<HTMLTextAreaElement>("[data-followup]")[index] ?? add.current;
      field?.focus();
    });
  }
  const check = (turn: number) => <ReplyCheck turn={turn} checks={checks} update={turn_checks => update({...draft,turn_checks})}/>;
  return <div className="studio-followups" role="group" aria-label="Follow-up prompts" ref={group}>
    <p>All turns share a conversation and count toward billing. You can check earlier replies as well as the required final answer.</p>
    {!!rows.length && check(1)}
    {rows.map((text,i) => {
      const name = "follow-up " + (i + 1);
      const bytes = byteLength(text);
      const up = changeFollowup(draft,i,-1), down = changeFollowup(draft,i,1), remove = changeFollowup(draft,i,0);
      const hints = [...new Set([up,down,remove].flatMap(plan => "blocked" in plan && plan.blocked ? [plan.blocked] : []))];
      return <div key={i} className="studio-turn">
        <div className="studio-line">
          <label htmlFor={"studio-turn-"+i}>Follow-up {i + 1} · Turn {i + 2}</label>
          <div>
            <button type="button" disabled={"blocked" in up} aria-label={"Move " + name + " up"}
              onClick={() => "next" in up && change(up.next,i-1)}><ArrowUp size={16}/></button>
            <button type="button" disabled={"blocked" in down} aria-label={"Move " + name + " down"}
              onClick={() => "next" in down && change(down.next,i+1)}><ArrowDown size={16}/></button>
            <button type="button" aria-label={"Remove " + name} disabled={"blocked" in remove}
              onClick={() => "next" in remove && change(remove.next,Math.min(i,rows.length-2))}><Trash2 size={15}/></button>
          </div>
        </div>
        <textarea data-followup="" aria-label={"Follow-up "+(i+1)} id={"studio-turn-"+i} value={text}
          rows={2} required maxLength={maxFollowupBytes} aria-invalid={bytes > maxFollowupBytes}
          aria-describedby={"studio-turn-size-"+i}
          onChange={event => update({...draft,followups:rows.map((item,j) => i === j ? event.target.value : item)})}/>
        <small id={"studio-turn-size-"+i}>{bytes} / 1,024 bytes{hints.length ? " · " + hints.join(" ") : ""}</small>
        {i < rows.length - 1 && check(i + 2)}
      </div>;
    })}
    <div className="studio-line">
      <button className="secondary" type="button" ref={add} disabled={rows.length >= maxFollowups}
        onClick={() => change({...draft,followups:[...rows,""]},rows.length)}><Plus size={14}/> Add follow-up</button>
      <small>{rows.length} / {maxFollowups} follow-ups</small>
    </div>
  </div>;
}
