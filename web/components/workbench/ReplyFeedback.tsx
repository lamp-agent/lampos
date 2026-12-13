"use client";

import { useEffect, useId, useRef, useState } from "react";
import { Check, CircleX, Clock3, ListChecks, MessagesSquare, ThumbsDown, Wrench, X } from "lucide-react";
import { GatewayError } from "../../lib/gateway";
import { feedbackReasons, reportReply, type FeedbackReason } from "../../lib/im";

const options = {
  incorrect_answer: { icon: CircleX, label: "Incorrect answer" },
  wrong_tool: { icon: Wrench, label: "Wrong tool" },
  missed_context: { icon: MessagesSquare, label: "Missed context" },
  incomplete_task: { icon: ListChecks, label: "Incomplete task" },
  slow_response: { icon: Clock3, label: "Slow response" },
} satisfies Record<FeedbackReason, { icon: typeof Clock3; label: string }>;

const labels = {
  ready: "Report a problem",
  sending: "Sending feedback…",
  retry: "Retry feedback",
  sent: "Feedback sent",
  conflict: "Already reported · original reason unchanged",
  unavailable: "Feedback unavailable for this reply",
};

// Local to one committed reply in the authenticated thread. Never retain the
// conversation, the vote or its reason across a session/account change.
export function ReplyFeedback({ run }: { run: string }) {
  const [open, setOpen] = useState(false);
  const [phase, setPhase] = useState<keyof typeof labels>("ready");
  const [reason, setReason] = useState<FeedbackReason>();
  const dialog = useRef<HTMLDialogElement>(null);
  const title = useId();
  const inflight = useRef<AbortController | null>(null);
  const canOpen = phase === "ready" || phase === "retry";
  useEffect(() => {
    if (open) dialog.current?.showModal();
  }, [open]);
  useEffect(() => () => {
    inflight.current?.abort();
    inflight.current = null;
  }, []);

  async function confirm() {
    if (!dialog.current?.open || !canOpen || inflight.current) return;
    const controller = new AbortController();
    inflight.current = controller;
    const timeout = window.setTimeout(() => controller.abort(), 15000);
    setPhase("sending");
    try {
      await reportReply(run, reason, controller.signal);
      if (inflight.current !== controller) return;
      setPhase("sent");
    } catch (error) {
      if (inflight.current !== controller) return;
      if (error instanceof GatewayError && error.status === 409) setPhase("conflict");
      else if (error instanceof GatewayError && [400, 401, 403, 404, 410, 422].includes(error.status)) setPhase("unavailable");
      else {
        // A response might have been lost after commit. Keep the same
        // request for an explicit retry instead of changing a recorded vote.
        setPhase("retry");
        return;
      }
    } finally {
      window.clearTimeout(timeout);
      if (inflight.current === controller) inflight.current = null;
    }
    dialog.current?.close();
    setReason(undefined);
  }

  return (
    <>
      <button type="button" className="text-btn reply-feedback" aria-haspopup={canOpen ? "dialog" : undefined}
        aria-disabled={!canOpen} onClick={() => { if (canOpen) setOpen(true); }}>
        {phase === "sent" || phase === "conflict" ? <Check size={14} aria-hidden /> : <ThumbsDown size={14} aria-hidden />}
        <span aria-live="polite">{labels[phase]}</span>
      </button>
      {open && (
        <dialog ref={dialog} className="reply-report" aria-labelledby={title}
          onClose={() => { setOpen(false); if (phase === "ready") setReason(undefined); }}>
          <header>
            <span><ThumbsDown size={18} aria-hidden /></span>
            <h2 id={title}>Report a problem</h2>
            <button type="button" className="icon-btn" aria-label="Close feedback" onClick={() => dialog.current?.close()}>
              <X size={17} aria-hidden />
            </button>
          </header>
          <p>Mark this reply as unhelpful. You can include one reason. Once sent, your feedback can’t be changed.</p>
          <fieldset disabled={phase !== "ready"}>
            <legend>Reason <span>(optional)</span></legend>
            {feedbackReasons.map(value => {
              const { icon: Icon, label } = options[value];
              const chosen = reason === value;
              return (
                <button key={value} type="button" aria-pressed={chosen} onClick={() => setReason(chosen ? undefined : value)}>
                  <Icon size={17} aria-hidden /> {label}
                  {chosen && <Check size={16} aria-hidden />}
                </button>
              );
            })}
          </fieldset>
          {phase === "retry" && <p role="alert">Delivery couldn’t be confirmed. Retry to send the same feedback.</p>}
          <footer>
            <button type="button" className="secondary" onClick={() => dialog.current?.close()}>
              {phase === "ready" ? "Cancel" : "Close"}
            </button>
            <button type="button" className="primary" disabled={!canOpen} onClick={() => void confirm()}>
              {phase === "sending" ? "Sending…" : phase === "retry" ? "Try again" : "Send feedback"}
            </button>
          </footer>
        </dialog>
      )}
    </>
  );
}
