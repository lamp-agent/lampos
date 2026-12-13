"use client";

import { JumpShortcut } from "./JumpShortcut";

import { useEffect, useRef, useState } from "react";
import { api, errorMessage, jsonBody, prewarmSession } from "../../lib/gateway";
import { Icon } from "./Symbol";
import { agentName, defaultAgent } from "../../lib/agents";

interface ImageFile {
  file: File;
  url: string;
}

export function Composer({
  loopback,
  session,
  agent,
  primary,
  active,
  canSteer,
  draftSeed,
  onSeedConsumed,
  onSent,
}: {
  loopback?: boolean;
  session: string;
  agent: string;
  primary: boolean;
  active: boolean;
  canSteer: boolean;
  draftSeed?: string;
  onSeedConsumed?: () => void;
  onSent: () => void;
}) {
  const [text, setText] = useState("");
  const [files, setFiles] = useState<ImageFile[]>([]);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [options, setOptions] = useState(false);
  const [noCode, setNoCode] = useState(false);
  const [noComputer, setNoComputer] = useState(false);
  const [noSkills, setNoSkills] = useState(false);
  const input = useRef<HTMLInputElement>(null);
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const form = useRef<HTMLFormElement>(null);
  const previews = useRef(new Set<string>());
  const uploaded = useRef(new WeakMap<File, string>());
  const submitLock = useRef(false);
  const submission = useRef<{ body: string; key: string } | null>(null);
  const owner = useRef<AbortController | null>(null);
  const composing = useRef(false);
  const draftRequest = useRef<AbortController | null>(null);

  useEffect(() => {
    if (!draftSeed) return;
    onSeedConsumed?.();
    if (text.trim() && text !== draftSeed && !window.confirm("Replace the current draft?")) return;
    cancelPrewarm();
    setText(draftSeed);
    requestAnimationFrame(() => textareaRef.current?.focus());
  }, [draftSeed, onSeedConsumed, text]);

  function cancelPrewarm() {
    draftRequest.current?.abort();
    draftRequest.current = null;
  }
  function schedulePrewarm(value: string) {
    cancelPrewarm();
    if (composing.current || submitLock.current || noComputer || !value) return;
    const controller = new AbortController();
    draftRequest.current = controller;
    const delay = setTimeout(() => {
      if (document.hidden || controller.signal.aborted) return;
      const deadline = setTimeout(() => controller.abort(), 3000);
      void prewarmSession(session, value.trim(), controller.signal)
        .catch(() => {})
        .finally(() => clearTimeout(deadline));
    }, 350);
    controller.signal.addEventListener("abort", () => clearTimeout(delay), { once: true });
  }
  useEffect(() => {
    const urls = previews.current;
    owner.current = new AbortController();
    return () => {
      cancelPrewarm();
      owner.current?.abort();
      for (const url of urls) URL.revokeObjectURL(url);
    };
  }, [session]);

  function addFiles(picked: FileList | null) {
    if (!picked) return;
    const selected = Array.from(picked);
    if (selected.some((f) => f.size > 4 * 1024 * 1024)) {
      setError("Each image must be 4 MiB or smaller.");
      return;
    }
    if (
      selected.length + files.length > 4 ||
      selected.some((f) => !["image/png", "image/jpeg", "image/webp", "image/gif"].includes(f.type))
    ) {
      setError("Choose up to four supported images.");
      return;
    }
    setError("");
    const next = selected.map((file) => {
      const url = URL.createObjectURL(file);
      previews.current.add(url);
      return { file, url };
    });
    setFiles((prev) => [...prev, ...next]);
  }

  function remove(url: string) {
    URL.revokeObjectURL(url);
    previews.current.delete(url);
    setFiles((prev) => prev.filter((x) => x.url !== url));
  }

  async function submit(steer = false) {
    if ((!text.trim() && !files.length) || submitLock.current) return;
    if (steer && (files.length || noCode || noComputer || noSkills)) {
      setError("Steering accepts text. Queue this prompt to include attachments or permission changes.");
      return;
    }
    cancelPrewarm();
    submitLock.current = true;
    setBusy(true);
    setError("");
    const signal = owner.current?.signal;
    try {
      const attachments: string[] = [];
      for (const image of files) {
        let id = uploaded.current.get(image.file);
        if (!id) {
          const body = new FormData();
          body.append("file", image.file);
          const result = await api<{ attachment_id: string }>("/media/upload", { method: "POST", body, signal });
          id = result.attachment_id;
          uploaded.current.set(image.file, id);
        }
        attachments.push(id);
      }
      const overrides = {
        ...(noCode && { code_mode_enabled: false }),
        ...(noComputer && { computer_access: false }),
        ...(noSkills && { skill_names: [] }),
      };
      const body = steer
        ? { text: text.trim() }
        : { text: text.trim(), attachment_ids: attachments, mode: active ? "queue" : "auto", ...(!primary && { overrides }) };
      const serialized = JSON.stringify(body);
      if (submission.current?.body !== serialized) submission.current = { body: serialized, key: crypto.randomUUID() };
      const init = jsonBody(body);
      const headers = new Headers(init.headers);
      headers.set("Idempotency-Key", submission.current.key);
      await api("/sessions/" + encodeURIComponent(session) + (steer ? "/steer" : "/messages"), {
        ...init,
        headers,
        signal,
      });
      if (signal?.aborted) return;
      submission.current = null;
      setText("");
      for (const item of files) remove(item.url);
      onSent();
    } catch (e) {
      if (!signal?.aborted) setError(errorMessage(e));
    } finally {
      submitLock.current = false;
      if (!signal?.aborted) setBusy(false);
    }
  }

  return (
    <div className="composer-wrap">
      {error && (
        <p role="alert" className="error">
          {error}
        </p>
      )}
      <form
        className="composer"
        ref={form}
        onSubmit={(e) => {
          e.preventDefault();
          void submit();
        }}
      >
        {files.length > 0 && (
          <div className="previews">
            {files.map((item) => (
              <div key={item.url}>
                <img src={item.url} alt={item.file.name} />
                <button
                  type="button"
                  disabled={busy}
                  aria-label={"Remove " + item.file.name}
                  onClick={() => remove(item.url)}
                >
                  ×
                </button>
              </div>
            ))}
          </div>
        )}
        <textarea
          ref={textareaRef}
          aria-label="Message"
          placeholder={
            loopback ? "Demo mode · Messages echo back…" : agent !== defaultAgent
              ? "Message " + agentName(agent) + "…"
              : primary
                ? "Ask Lumi anything…"
                : "Give this task an instruction…"
          }
          disabled={busy}
          value={text}
          onCompositionStart={() => {
            composing.current = true;
            cancelPrewarm();
          }}
          onCompositionEnd={(e) => {
            composing.current = false;
            schedulePrewarm(e.currentTarget.value);
          }}
          onBlur={cancelPrewarm}
          onChange={(e) => {
            setText(e.target.value);
            schedulePrewarm(e.target.value);
          }}
          onKeyDown={(e) => {
            if (e.key !== "Enter" || e.nativeEvent.isComposing) return;
            if (canSteer && (e.shiftKey || e.metaKey || e.ctrlKey)) {
              e.preventDefault();
              void submit(true);
            } else if (!e.shiftKey) {
              e.preventDefault();
              form.current?.requestSubmit();
            }
          }}
        />
        <div className="composer-tools">
          <button
            className="icon-btn"
            title="Attach image"
            aria-label="Attach image"
            type="button"
            disabled={busy}
            onClick={() => input.current?.click()}
          >
            <Icon name="image" size={16} />
          </button>
          <input
            ref={input}
            type="file"
            hidden
            multiple
            accept="image/png,image/jpeg,image/webp,image/gif"
            onChange={(e) => {
              addFiles(e.target.files);
              e.target.value = "";
            }}
          />
          {!primary && (
            <button type="button" className="text-btn" aria-expanded={options} onClick={() => setOptions(!options)}>
              <Icon name="sliders" size={13} />
              Permissions
            </button>
          )}
          <span className="composer-hint">
            {loopback ? <><kbd className="kbd">Enter</kbd> send · Local demo</> :
              <><kbd className="kbd">Enter</kbd> send · <JumpShortcut /> jump</>}
          </span>
          <span className="spacer" />
          {canSteer && (
            <button
              type="button"
              className="text-btn"
              title="Steer now (Shift+Enter)"
              disabled={busy || !text.trim() || files.length > 0 || noCode || noComputer || noSkills}
              onClick={() => void submit(true)}
            >
              Steer now
            </button>
          )}
          <button
            className={active ? "primary" : "send"}
            aria-label={active ? "Queue next" : "Send message"}
            disabled={busy || (!text.trim() && !files.length)}
          >
            {active ? "Queue next" : <Icon name="send" size={16} />}
          </button>
        </div>
        {options && (
          <fieldset className="permissions">
            <legend>Restrict this task</legend>
            <label>
              <input type="checkbox" checked={noCode} onChange={(e) => setNoCode(e.target.checked)} />
              Disable code mode
            </label>
            <label>
              <input
                type="checkbox"
                checked={noComputer}
                onChange={(e) => {
                  cancelPrewarm();
                  setNoComputer(e.target.checked);
                }}
              />
              Disable computer
            </label>
            <label>
              <input type="checkbox" checked={noSkills} onChange={(e) => setNoSkills(e.target.checked)} />
              Disable skills
            </label>
          </fieldset>
        )}
      </form>
    </div>
  );
}
