import { request, type StreamEvent } from "./gateway";

// The stream cursor belongs to the UI journal. Canonical history has a separate sequence.
export async function readStream(session: string, after: number, signal: AbortSignal, onEvent: (event: StreamEvent) => void, onOpen: () => void) {
  const response = await request("/sessions/" + encodeURIComponent(session) + "/stream?after_seq=" + after, {
    headers: { Accept: "text/event-stream", "Last-Event-ID": String(after) }, signal,
  });
  let cursor = after;
  await readFrames(response, onOpen, (id, name, payload) => {
    signal.throwIfAborted();
    const parsed = JSON.parse(payload) as StreamEvent;
    const seq = Number(id || parsed.seq_no);
    if (!Number.isSafeInteger(seq) || seq <= 0 || (parsed.seq_no != null && parsed.seq_no !== seq)) {
      throw new Error("Invalid event cursor.");
    }
    if (seq <= cursor) return;
    if (parsed.session_id !== session) throw new Error("Unexpected session in event stream.");
    if (seq !== cursor + 1) throw new Error("Event gap. Reconnecting.");
    onEvent({ ...parsed, seq_no: seq, type: parsed.type || name, data: parsed.data || {} });
    cursor = seq;
  });
}

export async function readFrames(response: Response, onOpen: () => void, consume: (id: string, name: string, data: string) => void) {
  if (!response.body || !response.headers.get("content-type")?.includes("text/event-stream")) throw new Error("The gateway did not open an event stream.");
  onOpen();
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let buffer = "";
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return;
      buffer += value;
      for (;;) {
        const divider = /\r?\n\r?\n/.exec(buffer);
        if (!divider) break;
        const frame = buffer.slice(0, divider.index);
        buffer = buffer.slice(divider.index + divider[0].length);
        let id = "", name = "";
        const data: string[] = [];
        for (const line of frame.split(/\r?\n/)) {
          if (line.startsWith("id:")) id = line.slice(3).trim();
          if (line.startsWith("event:")) name = line.slice(6).trim();
          if (line.startsWith("data:")) data.push(line.slice(5).trimStart());
        }
        if (!data.length) continue;
        consume(id, name, data.join("\n"));
      }
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}
