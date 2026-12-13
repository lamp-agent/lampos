import { liveReviewProgress, type BriefingTrial } from "./eventMetrics";

type Props = { trial: BriefingTrial; minimum: number; baseline: number; candidate?: number };

export function CanaryBriefings({ trial, minimum, baseline, candidate }: Props) {
  const progress = liveReviewProgress(trial);
  if (!progress || !Number.isInteger(minimum) || minimum < 1 || minimum > 1_000_000) {
    return <p role="status">Live briefing reviews unavailable. <span lang="zh-CN">暂无可核实的简报复核数据。</span></p>;
  }
  const arms = [
    {label:"Baseline", version:baseline, arm:progress.baseline},
    {label:"Candidate", version:candidate, arm:progress.candidate},
  ];
  const groups = [
    {key:"publish", label:"Expected briefing", translation:"应发送", error:"Missed", required:trial.requires_publish},
    {key:"suppress", label:"Expected silence", translation:"应静默", error:"False alarms", required:trial.requires_suppress},
  ] as const;
  return <section className="canary-briefings" aria-label="Live briefing reviews">
    <div className="evolution-heading">
      <strong>Live briefing reviews · <span lang="zh-CN">真实简报复核</span></strong>
      {progress.paused && <strong className="review-paused" role="status">Promotion paused · <span lang="zh-CN">晋升暂停</span></strong>}
    </div>
    <p>Each required group needs {minimum} reviewed decisions per version. Q&amp;A runs count separately.</p>
    <p lang="zh-CN">每个版本的必需分组各需 {minimum} 次复核，问答量单独统计。</p>
    {groups.map(group => <section key={group.key} className="review-group" aria-label={group.label}>
      <div className="evolution-heading">
        <strong>{group.label} · <span lang="zh-CN">{group.translation}</span></strong>
        <small>{group.required ? <>Required · <span lang="zh-CN">必需</span></> :
          <>Regression check only · <span lang="zh-CN">仅监测回退</span></>}</small>
      </div>
      <div className="trial-arms">
        {arms.map(({label,version,arm}) => {
          const review = arm[group.key];
          return <div key={label}>
            <strong>{label}{version && " · v" + version}</strong>
            {group.required && <progress aria-label={label+" "+group.label.toLowerCase()} max={minimum} value={review.reviewed}/>}
            <span>{review.reviewed}{group.required && " / " + minimum} reviewed</span>
            <small>Correct {review.correct} · {group.error} {review.mistakes}</small>
          </div>;
        })}
      </div>
    </section>)}
    <div className="review-totals">
      {arms.map(({label,arm}) => <small key={label}>{label} · {arm.pending} pending · {arm.failed} failed</small>)}
    </div>
    {progress.paused && <p>Pending reviews block promotion. <span lang="zh-CN">仍有简报待复核。</span></p>}
    {progress.failures && <p>Failed runs affect health checks and can trigger rollback. <span lang="zh-CN">运行失败可能触发回滚。</span></p>}
  </section>;
}
