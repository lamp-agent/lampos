import { liveReviewProgress, type BriefingTrial } from "./eventMetrics";

type Props = { trial: BriefingTrial; minimum: number; baseline: number; candidate?: number };

function contentRate(rate: number | null) {
  if (rate === null) return "No reviews yet";
  if (rate > 0 && rate < 0.001) return "<0.1%";
  if (rate < 1 && rate > 0.999) return ">99.9%";
  return rate.toLocaleString(undefined,{style:"percent",maximumFractionDigits:1});
}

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
    <section className="review-group" aria-label="Briefing content">
      <strong>Briefing content · <span lang="zh-CN">简报正文</span></strong>
      <p>Only correctly sent briefings qualify. The content error rate uses reviewed texts and is compared separately from decision errors.</p>
      <p lang="zh-CN">仅复核应发且已发的简报。正文错误率为已复核正文中有误的比例，与误报、漏报分开比较。</p>
      <div className="trial-arms">
        {arms.map(({label,version,arm:{content}}) => <div key={label}>
          <strong>{label}{version && " · v" + version}</strong>
          <span>Error rate · {contentRate(content.errorRate)}</span>
          <small>{content.incorrect} incorrect · {content.reviewed} reviewed · {content.pending} pending</small>
          <small lang="zh-CN">正文错 {content.incorrect} · 已复核 {content.reviewed} · 待补评 {content.pending}</small>
        </div>)}
      </div>
    </section>
    <div className="review-totals">
      {arms.map(({label,arm}) => <small key={label}>{label} · {arm.pending} pending decisions · {arm.failed} failed</small>)}
    </div>
    {progress.paused && <p>Pending decisions or missing content reviews block promotion. <span lang="zh-CN">有决策待复核或正文待补评时，暂停晋升。</span></p>}
    {progress.failures && <p>Failed runs affect health checks and can trigger rollback. <span lang="zh-CN">运行失败可能触发回滚。</span></p>}
  </section>;
}
