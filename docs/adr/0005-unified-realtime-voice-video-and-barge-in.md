# ADR 0005 (Phase 5). Full-duplex calls, playback and shared conversation history

**Status** Accepted. The separately published [Phase 4.1 crash-recovery decision](0005-ungraceful-crash-recovery.md) retains its original filename.

## Running a call

The workbench starts a voice or video call from the user's permanent Dot. The browser captures microphone audio, resamples it to mono 24 kHz PCM16LE, and plays the assistant through Web Audio. Microphone, camera and screen sharing require browser permission and a secure context such as HTTPS or localhost. Muting affects microphone input. Switching the visual track keeps the same audio connection. The local development profile responds with deterministic subtitles and a synthetic tone. Select a model-backed profile to hear synthesized dialogue.

```mermaid
flowchart LR
  Client[Browser] -->|Bearer create / end| Gateway
  Client <-->|Direct media WebSocket| Gateway
  Gateway <-->|Proxied media| Realtime[lamp-realtime]
  Realtime <-->|Native WebSocket or ASR + VLM + TTS| Model[External inference]
  Realtime -->|Final turns and timeline references| Primary[(PostgreSQL)]
  Realtime -->|Authorized media| Objects[(Object storage)]
  Realtime -->|Signed task admission| Runtime[lamp-runtime]
  Runtime -->|Leased task steps| Primary
```

`POST /v1/realtime/calls` derives ownership and the primary session from the authenticated user. Pass `{"mode":"VOICE_ONLY"}` or `{"mode":"VIDEO_CALL"}`. The result supplies a two-minute admission ticket and a signaling URL. The browser opens that URL with subprotocols `lamp.v1` and `lamp.ticket.<token>`. Each ticket admits one managed WebSocket. `DELETE /v1/realtime/calls/{call_id}` ends the owner's call. Split deployments share room admission in Valkey, send the Gateway's `realtime_url` to its private Realtime origin, and use the same writable database primary for Realtime and Runtime. The development binary combines these roles.

The managed socket supports JSON/base64 and raw binary PCM. A binary JPEG is preceded by one `client.binary` header specifying the camera or screen track. With `binary_audio:true`, an outgoing audio header identifies the next binary message. `client.set_mode` toggles vision. The sampler admits at most one frame per second, detects changes, strips metadata and keeps the latest three JPEGs with a maximum edge of 768 pixels. The server enforces input size and dimensions before full decoding. Only a representative frame associated with a recorded user turn is archived.

The browser requests `transport:"auto"` and uses LiveKit when the gateway returns room credentials. Realtime consumes the room's one-time admission and joins the SFU as a distinct, room-scoped agent participant. It bridges Opus audio, camera or screen VP8 snapshots, and reliable `lamp.v1` data messages into the same StreamDriver as WebSocket calls. The browser verifies the agent identity on tracks and data. If WebRTC setup fails, the browser ends that room and requests a fresh WebSocket call. The SFU owns media forwarding and TURN. [LiveKit room grants](https://docs.livekit.io/frontends/reference/tokens-grants/)

The LiveKit bridge pins both participant identity and SID. A signal reconnect may repeat `client.ready` to recover the existing call under the original authorization deadline. A replacement SID requires fresh call admission. The receiver reserves space for 32 controls, up to 400 ms of decoded audio and one visual sample. It drops stale audio, coalesces adjacent playout updates for a turn and lets interruptions pass buffered media. Commits and vision mode changes retain arrival order.

The `call.ready` message advertises `vision:["vp8","lamp.jpeg.v1"]` and `resume:true`. If VP8 is unavailable or the SFU negotiates an unsupported codec, the client keeps Opus active and samples camera or screen JPEGs on the reliable `lamp.jpeg.v1` topic addressed only to the agent. The bridge can request this change with `call.vision.fallback`. Each image has at most 16 ordered parts of up to 12 KiB each, with a seven-byte header containing a big-endian uint32 frame ID, one byte for the source (1 camera, 2 screen), a zero-based part number and the total part count. Reassembly accepts one frame per second, expires unfinished images after a second and resets on reconnect. The shared vision sampler still checks images, normalizes them and enforces the current call mode.

When `call.ready` advertises `vision_receipts:"lamp.frame.v1"`, the receiver confirms sampled images on a separate, participant-scoped topic. The browser can detect a silent VP8 stream, switch to JPEG after five seconds and retry a lost static view without duplicating model input. See [one-to-one call reliability](../CALL_RELIABILITY.md) for timing, recovery behavior and the wire format.

### Verify the browser and SFU

Run an isolated LiveKit development server on loopback using the image pinned in `deploy/docker-compose.infra.yml`. Install the web dependencies and Chromium for Playwright. Set `LAMP_UI_PLAYWRIGHT` to the Playwright module path if needed and `LAMP_UI_CHROMIUM` to override the browser executable. Run from the repository root in the same network namespace as the loopback ports.

```sh
LAMP_TEST_LIVEKIT_URL=ws://127.0.0.1:7880 go test -count=1 -v -run '^TestLiveKitBrowserSFU$' ./gateway
```

The test uses a scripted model, Chromium synthetic audio and a canvas. It checks signal resumption, camera VP8, retry of a lost static JPEG from an H.264-only sender capability fixture, a stalled VP8 stream recovering through JPEG, and agent audio playout. It does not test hardware H.264 decoding or a live inference provider.

Composed calls use adaptive spectral voice detection (Goertzel `300–3400 Hz` band energy, zero-crossing rate, and high-crest impulsive click rejection) and an ASR transcript probe at the first silence boundary. Hesitation extends the hold and can asynchronously invoke the read-only `OnSpeculativeTranscript` callback to pre-warm owner memory recall before EOU completes. When `smart_backchannel` is enabled, onset persistence increases to `40 ms` during active assistant playback and short bilingual listener acknowledgements (`<= 550 ms`, e.g., `"嗯嗯"`, `"uh-huh"`) are discarded as soft backchannels without cancelling playback, while sustained speech or explicit interruption cues trigger immediate hard barge-in. Native realtime can opt into `realtime_soft_quota` on the Realtime host. It gates each response on the shared ledger, settles reported usage, and sends `quota.exhausted` before closing when the budget runs out.

## Model selection

All model networking stays under `providers`. Set the logical `dot.realtime` route to a native endpoint, a composed endpoint or the scripted fixture. The native adapter speaks the OpenAI GA Realtime protocol, supports configured PCM16 or G.711, server VAD, vision input and tool schemas. A provider using a different WebSocket dialect needs a compatible adapter. The composed adapter accepts 24 kHz PCM, detects utterances locally, submits WAV to the transcription endpoint, calls the streaming chat/VLM with bounded images and authorized tools, and sends sentence-sized text to the speech endpoint. The first playable audio can arrive while the model is still writing. [OpenAI Realtime conversations](https://developers.openai.com/api/docs/guides/realtime-conversations)

For a composed deployment, add entries like these under `providers.endpoints`, then set `providers.routes.dot.realtime` to `[modular]`. Each HTTP endpoint accepts its own `api_key_env`. Model IDs and origins below are deployment examples.

```yaml
asr: {protocol: openai-asr, base_url: "http://asr:8001/v1", model: local-asr, timeout: 20s, max_concurrency: 4}
vlm: {protocol: openai-chat, base_url: "http://vlm:8002/v1", model: local-vlm, timeout: 30s, max_concurrency: 4}
tts: {protocol: openai-tts, base_url: "http://tts:8003/v1", model: local-tts, timeout: 20s, max_concurrency: 4}
modular: {protocol: composed_sts, asr: asr, chat: vlm, tts: tts, voice: alloy, timeout: 30m, max_concurrency: 8}
```

## What the user heard

Each assistant audio item has an identity. The client reports the samples actually played as `client.playback` with `turn_id` and `played_audio_ms`. An explicit interruption supplies the same playback position. Server VAD can detect an interruption first. In that case the coordinator cancels generation, sends `server.audio.clear`, and uses the client's final playout position to truncate the interrupted item. Queued audio is discarded immediately. A late acknowledgement for one item cannot cancel a newer response.

The final assistant turn contains the heard prefix and `[interrupted]`. The composed adapter binds sentence starts to their first PCM samples. A partial sentence is estimated from the played fraction. Native audio without word timing uses a proportional text estimate. Unplayed suffixes are excluded from the shared transcript and from its archived WAV. Turn work and model tool operations have separate execution paths from media control, so cancel and playback messages can continue while a tool is pending.

## What enters the timeline

The server default for `sync_call_context` is true. The create request can override the setting for one call. With sync enabled, the primary session's authorized projection seeds the model with the rolling summary, recent conversation and relevant Dot memories when the profile allows memory search. Each final turn is deduplicated by call, turn and role and committed under the normal session writer. Audio or video modality, available WAV/JPEG references, and measured assistant time to first audio travel with the event. Partial transcripts stay in the overlay. A PostgreSQL transaction publishes the corresponding `session.call_turn` journal entry at the session's existing SSE cursor. Normal compaction applies to subsequent turns.

With sync disabled, the call runs with its own ephemeral transcript. Its speech and keyframes are excluded from canonical history and media archives. Start/end auditing uses scoped operational metadata. An explicitly requested background task can still create its own task record and a content-free delegation marker. The call itself can end while its durable task continues.

Tool authorization uses the shared StreamDriver. A task request goes through signed Runtime admission, derives a narrower grant, and returns after durable enqueue. The running child receives a passport scoped to its run, current epoch and effective capabilities. Only completions of eligible tasks belonging to this owner and parent are observed. A concise result can be announced during an idle speech window. Database, network and provider latency determine the observed admission time and time to first audio.

Apply PostgreSQL migration `0003_call_and_eval_timelines.up.sql` before rolling out the new timeline. Media reads require a bearer credential and a matching owner, session, call, turn, role and artifact reference. To verify a deployment with synthetic speech, run [the three-process acceptance test](../../deploy/tests/phase5_call.py). The [OpenAPI contract](../../api/openapi/v1/gateway.yaml) and [workbench browser test](../../web/tests/call-browser.cjs) describe the public transport and controls.
