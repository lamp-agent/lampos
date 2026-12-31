import type { HistoryEvent } from "./gateway";

// Keep the supported extensions in sync with api.DownloadName. Never use
// suggested titles, external filenames or signed preview addresses here.
const extensions = new Map([
  ["application/pdf", "pdf"], ["text/csv", "csv"], ["application/zip", "zip"],
  ["application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "xlsx"],
  ["image/png", "png"], ["image/jpeg", "jpg"], ["image/webp", "webp"], ["image/gif", "gif"], ["image/avif", "avif"],
  ["audio/mpeg", "mp3"], ["audio/mp4", "m4a"], ["audio/wav", "wav"], ["audio/x-wav", "wav"],
  ["audio/webm", "webm"], ["audio/ogg", "ogg"], ["audio/flac", "flac"], ["audio/aac", "aac"],
  ["video/mp4", "mp4"], ["video/webm", "webm"], ["video/ogg", "ogv"], ["video/quicktime", "mov"],
]);
const artifactID = /^[a-f0-9]{8}-[a-f0-9]{4}-8[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/;
const resourceKey = /^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,254}$/;
const maxBytes = 128 << 20;
const smallFile = 16 << 20;
let active = 0;

export type Download = { path: string; name: string; mime: string; size?: number };
type FileSink = { createWritable(): Promise<WritableStream<Uint8Array>> };
type Picker = (options: { suggestedName: string }) => Promise<FileSink>;

export function artifactDownload(session: string, id: string, mime: string, size: unknown): Download | undefined {
  const ext = extensions.get(mime);
  if (!ext || !resourceKey.test(session) || !artifactID.test(id) ||
      typeof size !== "number" || !Number.isSafeInteger(size) || size < 1 || size > maxBytes) return;
  return { path: "/sessions/" + encodeURIComponent(session) + "/artifacts/" + id + "/download",
    name: "LampOS-" + id + "." + ext, mime, size };
}

export function callDownload(session: string, event: HistoryEvent, item: {uri: string; mime: string}): Download | undefined {
  const call = event.call;
  if (!call || !resourceKey.test(session) || event.session_id !== session || event.source_session_id ||
      !resourceKey.test(call.call_id) || !call.turn_id || !Number.isSafeInteger(event.seq_no) || event.seq_no < 1 ||
      !["user", "assistant"].includes(event.role) || !["audio/wav", "image/jpeg"].includes(item.mime) ||
      !item.uri.startsWith("artifact://")) return;
  const id = item.uri.slice("artifact://".length);
  if (!artifactID.test(id)) return;
  const query = new URLSearchParams({session_id: session, turn_id: call.turn_id, role: event.role,
    uri: item.uri, event_seq: String(event.seq_no)});
  return { path: "/realtime/calls/" + encodeURIComponent(call.call_id) + "/media?" + query,
    name: "LampOS-" + id + "." + extensions.get(item.mime), mime: item.mime };
}

function incomplete() { return new Error("The file could not be verified. Please try again."); }

export async function saveDownload(file: Download, request: (path: string, init: RequestInit) => Promise<Response>,
                                   signal: AbortSignal, progress: (percent: number) => void) {
  if (active >= 2) throw new Error("Finish a download before starting another.");
  active++;
  try {
    // Pick a local destination while the user gesture is active. Do not
    // open a writable stream until the gateway approves the current grant.
    const picker = (window as Window & {showSaveFilePicker?: Picker}).showSaveFilePicker;
    const handle = file.size && file.size > smallFile && picker ? await picker.call(window, {suggestedName: file.name}) : undefined;
    signal.throwIfAborted();
    const response = await request(file.path, { signal, redirect: "error" });
    const size = Number(response.headers.get("Content-Length"));
    const digest = response.headers.get("X-Lamp-Artifact-SHA256") || "";
    if (response.status !== 200 || !response.body || !Number.isSafeInteger(size) || size < 1 ||
        size > (file.size ? maxBytes : 6 << 20) || (file.size && file.size !== size) ||
        response.headers.get("Content-Type")?.split(";")[0] !== file.mime ||
        response.headers.get("Content-Disposition") !== "attachment; filename=" + file.name ||
        !/^[a-f0-9]{64}$/.test(digest)) {
      await response.body?.cancel();
      throw incomplete();
    }

    let received = 0, previous = -1;
    const verified = response.body.pipeThrough(new TransformStream<Uint8Array, Uint8Array>({
      transform(chunk, controller) {
        received += chunk.byteLength;
        if (received > size) throw incomplete();
        controller.enqueue(chunk);
        const percent = Math.min(99, Math.floor(100 * received / size));
        if (percent !== previous) progress(previous = percent);
      },
      flush() { if (received !== size) throw incomplete(); },
    }), {signal});
    // The gateway withholds the last part until the SHA-256 check passes.
    // A short or aborted transfer aborts the browser's temporary writer.
    if (handle) {
      let writer: WritableStream<Uint8Array>;
      try { writer = await handle.createWritable(); }
      catch (err) { await verified.cancel(); throw err; }
      await verified.pipeTo(writer, {signal});
      return;
    }
    // Browsers without a file picker can spool a bounded Blob. Never retain
    // a second full-size JS buffer for a large audio or video file.
    const blob = await new Response(verified, {headers: {"Content-Type": file.mime}}).blob();
    if (blob.size !== size) throw incomplete();
    if (size <= smallFile) {
      const sum = new Uint8Array(await crypto.subtle.digest("SHA-256", await blob.arrayBuffer()));
      if (Array.from(sum, byte => byte.toString(16).padStart(2, "0")).join("") !== digest) throw incomplete();
    }
    signal.throwIfAborted();
    const link = document.createElement("a");
    link.href = URL.createObjectURL(blob);
    link.download = file.name;
    try { link.click(); } finally { setTimeout(() => URL.revokeObjectURL(link.href), 1000); }
  } finally { active--; }
}
