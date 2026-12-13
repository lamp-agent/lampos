import { verifiedEventMetrics } from "./eventMetrics";
import type { Job } from "./quality";

const percent = new Intl.NumberFormat("en-US",{ style:"percent", maximumFractionDigits:1 });

function Rate({ label, translation, value, hits, total, negative }: {
  label: string; translation: string; value: number | null; hits: number; total: number; negative?: boolean;
}) {
  return <div>
    <dt>{label} <span lang="zh-CN">{translation}</span></dt>
    <dd>
      {value === null ? <small>No sample · <span lang="zh-CN">无样本</span></small> : <>
        <strong>{percent.format(value)}</strong> <small>{hits} / {total}</small>
        <span className="event-bar" aria-hidden="true" data-negative={negative}>
          <span style={{width:(value * 100) + "%"}}/>
        </span>
      </>}
    </dd>
  </div>;
}

function DecisionRates({ label, job, count }: { label: string; job: Job; count: number }) {
  const metrics = verifiedEventMetrics(job.event_metrics,count);
  const version = label + " · v" + job.agent_version;
  if (!metrics) return <p>{version} · Decision metrics unavailable. <span lang="zh-CN">暂无可核实的决策指标。</span></p>;
  const { total, pending, errors, unknown, true_positives:tp, true_negatives:tn, false_positives:fp, false_negatives:fn } = metrics;
  return <div className="studio-event-run" role="group" aria-label={label + " decisions"}>
    <div className="studio-line">
      <strong>{version}</strong>
      <small>{tp+tn+fp+fn} of {total} measured · {pending} pending · {errors} errors · {unknown} unknown</small>
    </div>
    <dl className="studio-event-rates">
      <Rate label="Recall" translation="召回率" value={metrics.recall} hits={tp} total={tp+fn}/>
      <Rate label="False positive rate" translation="误报率" value={metrics.false_positive_rate} hits={fp} total={fp+tn} negative/>
      <Rate label="Miss rate" translation="漏报率" value={metrics.miss_rate} hits={fn} total={tp+fn} negative/>
    </dl>
    <small>Correct briefings {tp} · Correct silence {tn} · False alarms {fp} · Missed briefings {fn}</small>
  </div>;
}

export function EventEvidence({ count, current, previous }: { count: number; current: Job; previous?: Job }) {
  if (!count) return null;
  return <section className="studio-events" aria-label="Briefing decisions">
    <div className="studio-line">
      <h4>Briefing decisions · <span lang="zh-CN">简报决策</span></h4>
      <small>Synthetic events · <span lang="zh-CN">合成事件</span></small>
    </div>
    <DecisionRates label="Current" job={current} count={count}/>
    {previous && <DecisionRates label="Reference" job={previous} count={count}/>}
    <details>
      <summary>How rates are scored · <span lang="zh-CN">如何计分</span></summary>
      <p>Recall and miss rate use events that needed a briefing. False positive rate uses events that required silence.
        A decision counts even if the wording failed. Pending cases, errors and unknown decisions are excluded.</p>
      <p lang="zh-CN">召回率与漏报率的分母是应发送的事件数，误报率的分母是应静默的事件数。文案未通过仍计入决策统计。未完成、出错和决策不明的题目不计入分母。</p>
    </details>
  </section>;
}
