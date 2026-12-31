import { LamposError } from "./errors.js";
import { digest, fields, identifier, sequence, text } from "./handoff.js";
import type { SessionEvent } from "./types.js";

export interface DownloadOptions {
  expectedSha256?: string;
  expectedSize?: number;
  maxBytes?: number;
  signal?: AbortSignal;
}

export interface DownloadedFile {
  filename: string;
  contentType: string;
  sha256: string;
  data: Uint8Array;
}

const extensions = new Map(Object.entries({
  "application/pdf": "pdf", "text/csv": "csv", "application/zip": "zip",
  "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "xlsx",
  "image/png": "png", "image/jpeg": "jpg", "image/webp": "webp", "image/gif": "gif", "image/avif": "avif",
  "audio/mpeg": "mp3", "audio/mp4": "m4a", "audio/wav": "wav", "audio/x-wav": "wav",
  "audio/webm": "webm", "audio/ogg": "ogg", "audio/flac": "flac", "audio/aac": "aac",
  "video/mp4": "mp4", "video/webm": "webm", "video/ogg": "ogv", "video/quicktime": "mov",
}));

export function artifact(value: string): string {
  if (typeof value !== "string" || !/^[a-f0-9]{8}-[a-f0-9]{4}-8[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(value)) {
    throw new TypeError("Invalid artifact ID");
  }
  return value;
}

export function callMedia(event: SessionEvent, uri: string) {
  if (!event?.call || !["user", "assistant"].includes(event.role) ||
      !["AUDIO_CALL", "VIDEO_CALL"].includes(event.modality) || !Array.isArray(event.media) ||
      typeof uri !== "string" || !uri.startsWith("artifact://")) throw new TypeError("Select a saved call attachment");
  const id = artifact(uri.slice("artifact://".length));
  const selected = event.media.filter(m => m?.uri === uri);
  if (selected.length !== 1 || !["audio/wav", "image/jpeg"].includes(selected[0].mime)) {
    throw new TypeError("Attachment does not match this call turn");
  }
  const query = new URLSearchParams({
    session_id: identifier(event.session_id), turn_id: text(event.call.turn_id, 255),
    role: event.role, uri, event_seq: String(sequence(event.seq_no)),
  });
  return { id, mime: selected[0].mime, path: "/v1/realtime/calls/" + identifier(event.call.call_id) + "/media?" + query };
}

function invalid(): LamposError {
  return new LamposError(502, "Invalid or incomplete download", "invalid_response");
}

export class Downloads {
  private active = 0;

  async receive(send: (signal: AbortSignal) => Promise<Response>, id: string, options: DownloadOptions,
                expectedType?: string): Promise<DownloadedFile> {
    fields(options, ["maxBytes", "expectedSha256", "expectedSize", "signal"]);
    const limit = (expectedType ? 6 : 128) * 1024 * 1024;
    const { maxBytes = limit, expectedSha256, expectedSize, signal } = options;
    if (sequence(maxBytes) > limit || (expectedSize !== undefined && sequence(expectedSize) > maxBytes)) {
      throw new TypeError("Invalid download size limit");
    }
    if (expectedSha256 !== undefined) digest(expectedSha256);
    if (this.active >= 2) throw new LamposError(429, "Two downloads are already active", "download_busy");
    signal?.throwIfAborted();
    const controller = new AbortController();
    const abort = () => controller.abort(signal?.reason);
    signal?.addEventListener("abort", abort, { once: true });
    const timer = setTimeout(() => controller.abort(), 240_000);
    this.active++;
    try {
      const response = await send(controller.signal);
      if (!response.body) throw invalid();
      const reader = response.body.getReader();
      try {
        const h = response.headers;
        const contentType = h.get("Content-Type") ?? "";
        const extension = extensions.get(contentType);
        const filename = "LampOS-" + id + "." + extension;
        const length = h.get("Content-Length") ?? "";
        const sha256 = h.get("X-Lamp-Artifact-SHA256") ?? "";
        if (response.status !== 200 || h.has("Content-Range") || h.has("Transfer-Encoding") ||
            (h.get("Content-Encoding") ?? "identity").toLowerCase() !== "identity" ||
            !extension || (expectedType !== undefined && expectedType !== contentType) ||
            h.get("Content-Disposition") !== "attachment; filename=" + filename ||
            !/^[1-9][0-9]{0,8}$/.test(length) || Number(length) > maxBytes ||
            (expectedSize !== undefined && expectedSize !== Number(length)) ||
            !/^[a-f0-9]{64}$/.test(sha256) ||
            (expectedSha256 !== undefined && expectedSha256 !== sha256)) throw invalid();

        // Do not expose a partial buffer, even for a response with a valid prefix.
        const data = new Uint8Array(Number(length));
        let offset = 0;
        while (true) {
          controller.signal.throwIfAborted();
          const { done, value } = await reader.read();
          if (done) break;
          if (value.byteLength > data.byteLength - offset) throw invalid();
          data.set(value, offset);
          offset += value.byteLength;
        }
        if (offset !== data.length) throw invalid();
        const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", data));
        controller.signal.throwIfAborted();
        if (Array.from(hash, v => v.toString(16).padStart(2, "0")).join("") !== sha256) throw invalid();
        return { filename, contentType, sha256, data };
      } catch {
        controller.signal.throwIfAborted();
        throw invalid();
      } finally {
        await reader.cancel().catch(() => {});
        reader.releaseLock();
      }
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener("abort", abort);
      this.active--;
    }
  }
}
