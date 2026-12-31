// Run with node --test tests/download.mjs on Node 24.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { artifactDownload, callDownload, saveDownload } from "../lib/download.ts";

const id = "12345678-1234-8123-8234-123456789abc";
const session = "example-local";
const csv = artifactDownload(session, id, "text/csv", 3);
const sha = data => createHash("sha256").update(data).digest("hex");
const headers = (file, digest) => ({
  "Content-Type": file.mime,
  "Content-Length": String(file.size),
  "Content-Disposition": "attachment; filename=" + file.name,
  "X-Lamp-Artifact-SHA256": digest,
});

test("download targets use canonical IDs and the selected visible call event", () => {
  assert.equal(csv.path, "/sessions/example-local/artifacts/" + id + "/download");
  assert.equal(csv.name, "LampOS-" + id + ".csv");
  assert.equal(artifactDownload(session, "../etc", "text/csv", 1), undefined);
  assert.equal(artifactDownload(session, id, "text/html", 1), undefined);
  assert.equal(artifactDownload(session, id, "application/json", 1), undefined);
  assert.equal(artifactDownload(session, id, "video/mp4", (128 << 20) + 1), undefined);
  const event = {session_id: session, call: {call_id:"c", turn_id:"t+one"}, role:"assistant", seq_no:12};
  const item = {uri:"artifact://" + id, mime:"audio/wav"};
  const call = callDownload(session, event, item);
  assert.equal(call.name, "LampOS-" + id + ".wav");
  assert.equal(new URL(call.path,"https://local.test").searchParams.get("event_seq"),"12");
  assert.equal(callDownload("other", event, item), undefined);
  assert.equal(callDownload(session, {...event,source_session_id:"other"}, item), undefined);
  assert.equal(callDownload(session, {...event,seq_no:0}, item), undefined);
  assert.equal(callDownload(session, event, {...item,uri:"https://example.test"}), undefined);
});

test("do not save a wrong filename, mismatched type, short response or different digest", async t => {
  globalThis.window = {};
  t.after(() => { delete globalThis.window; });
  for (const [data, extra] of [
    ["abc", {"Content-Disposition": "attachment; filename=other.cmd"}],
    ["abc", {"Content-Type": "application/octet-stream"}],
    ["abc", {"Content-Length": "4"}],
    ["ab", {}], ["abcd", {}], ["cba", {}],
  ]) {
    const request = async () => new Response(data, {headers: {...headers(csv,sha("abc")), ...extra}});
    await assert.rejects(saveDownload(csv, request, new AbortController().signal, () => {}), /verified/);
  }
});

test("large transfers stream to the chosen writer and abort on incomplete or canceled responses", async t => {
  t.after(() => { delete globalThis.window; });
  const chunk = new Uint8Array(1 << 20);
  const file = artifactDownload(session, id, "video/mp4", 17 * chunk.length);
  for (const mode of ["ok", "short", "cancel", "denied"]) {
    let writes = 0, closed = false, aborted = false, opened = false;
    const controller = new AbortController();
    globalThis.window = {showSaveFilePicker: async options => {
      assert.equal(options.suggestedName, "LampOS-" + id + ".mp4");
      return {async createWritable() {
        opened = true;
        return new WritableStream({
          write() { writes++; if (mode === "cancel" && writes === 3) controller.abort(); },
          close() { closed = true; },
          abort() { aborted = true; },
        });
      }};
    }};
    const request = async (path, init) => {
      assert.equal(path, file.path);
      assert.equal(opened, false);
      assert.equal(init.redirect, "error");
      if (mode === "denied") throw Error("Not authorized");
      let n = 0;
      const body = new ReadableStream({pull(c) {
        if (++n <= (mode === "short" ? 16 : 17)) c.enqueue(chunk); else c.close();
      }});
      const hash = createHash("sha256");
      for (let i = 0; i < 17; i++) hash.update(chunk);
      return new Response(body, {headers:headers(file,hash.digest("hex"))});
    };
    const result = saveDownload(file, request, controller.signal, () => {});
    if (mode === "ok") {
      await result;
      assert.equal(writes, 17);
      assert.equal(closed, true);
      assert.equal(aborted, false);
    } else {
      await assert.rejects(result);
      assert.equal(closed, false);
      if (mode === "denied") assert.equal(opened, false);
      else assert.equal(aborted, true);
    }
  }
});
