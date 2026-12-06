import { useEffect, useRef, useState } from "react";

export function ImageLightbox({
  url,
  title,
  width,
  height,
  failed,
}: {
  url: string;
  title: string;
  width?: number;
  height?: number;
  failed: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [open, setOpen] = useState(false),
    [zoom, setZoom] = useState(false);
  useEffect(() => {
    if (open) dialog.current?.showModal();
  }, [open]);
  return (
    <>
      <button
        className="image-open"
        aria-label={"Enlarge " + title}
        onClick={() => {
          setZoom(false);
          setOpen(true);
        }}
      >
        <img
          src={url}
          alt={title}
          loading="lazy"
          referrerPolicy="no-referrer"
          width={width}
          height={height}
          onError={failed}
        />
      </button>
      {open && (
        <dialog
          className="image-lightbox"
          ref={dialog}
          aria-label={"Image viewer · " + title}
          onClose={() => setOpen(false)}
        >
          <header>
            <strong>{title}</strong>
            <button className="secondary" aria-pressed={zoom} onClick={() => setZoom((v) => !v)}>
              {zoom ? "Fit image" : "Actual size"}
            </button>
            <button
              className="secondary"
              aria-label="Close image viewer"
              onClick={() => dialog.current?.close()}
            >
              Close
            </button>
          </header>
          <div className={zoom ? "lightbox-full" : "lightbox-fit"}>
            <img src={url} alt={title} referrerPolicy="no-referrer" onError={failed} />
          </div>
        </dialog>
      )}
    </>
  );
}

const waveLimit = 4 * 1024 * 1024;
async function waveform(url: string, signal: AbortSignal) {
  const res = await fetch(url, { credentials: "omit", referrerPolicy: "no-referrer", signal });
  if (!res.ok || !res.body || Number(res.headers.get("Content-Length")) > waveLimit) {
    await res.body?.cancel();
    throw new Error("Waveform unavailable.");
  }
  const reader = res.body.getReader(),
    chunks: Uint8Array<ArrayBuffer>[] = [];
  let length = 0;
  try {
    for (;;) {
      const part = await reader.read();
      if (part.done) break;
      length += part.value.length;
      if (length > waveLimit) throw new Error("Waveform preview limit exceeded.");
      chunks.push(part.value.slice());
    }
  } finally {
    await reader.cancel().catch(() => {});
  }
  const ctx = new OfflineAudioContext(1, 1, 16000);
  const decoded = await ctx.decodeAudioData(await new Blob(chunks).arrayBuffer());
  signal.throwIfAborted();
  const buckets = 96,
    peaks = Array<number>(buckets).fill(0);
  for (let channel = 0; channel < Math.min(decoded.numberOfChannels, 2); channel++) {
    const samples = decoded.getChannelData(channel);
    for (let i = 0; i < buckets; i++) {
      const start = Math.floor((i * samples.length) / buckets),
        end = Math.floor(((i + 1) * samples.length) / buckets);
      const stride = Math.max(1, Math.floor((end - start) / 512));
      for (let j = start; j < end; j += stride) peaks[i] = Math.max(peaks[i], Math.abs(samples[j]));
    }
  }
  return peaks;
}
export function WaveformPlayer({
  url,
  title,
  size,
  failed,
}: {
  url: string;
  title: string;
  size: number;
  failed: () => void;
}) {
  const audio = useRef<HTMLAudioElement>(null);
  const [duration, setDuration] = useState(0),
    [time, setTime] = useState(0);
  const [peaks, setPeaks] = useState<number[]>([]),
    [unavailable, setUnavailable] = useState(false);
  useEffect(() => {
    const c = new AbortController();
    if (duration > 0 && duration <= 300 && size > 0 && size <= waveLimit)
      void waveform(url, c.signal)
        .then((data) => {
          if (!c.signal.aborted) setPeaks(data);
        })
        .catch(() => {
          if (!c.signal.aborted) setUnavailable(true);
        });
    return () => c.abort();
  }, [url, duration, size]);
  return (
    <div className="audio-card">
      <audio
        controls
        aria-label={title}
        preload="metadata"
        ref={audio}
        src={url}
        onError={failed}
        onLoadedMetadata={(e) => setDuration(e.currentTarget.duration)}
        onTimeUpdate={(e) => setTime(e.currentTarget.currentTime)}
      />
      {peaks.length > 0 && (
        <div className="waveform">
          <svg role="img" aria-label="Audio waveform" viewBox="0 0 288 46" preserveAspectRatio="none">
            {peaks.map((value, i) => (
              <line
                key={i}
                x1={i * 3 + 1}
                x2={i * 3 + 1}
                y1={23 - Math.max(1, value * 22)}
                y2={23 + Math.max(1, value * 22)}
                className={i / peaks.length <= time / duration ? "played" : ""}
              />
            ))}
          </svg>
          <input
            type="range"
            aria-label="Seek audio waveform"
            min={0}
            max={duration}
            step={0.01}
            value={time}
            onChange={(e) => {
              if (audio.current) audio.current.currentTime = Number(e.target.value);
              setTime(Number(e.target.value));
            }}
          />
        </div>
      )}
      {(unavailable || duration > 300 || size > waveLimit) && <small>Use the audio controls to seek.</small>}
    </div>
  );
}
