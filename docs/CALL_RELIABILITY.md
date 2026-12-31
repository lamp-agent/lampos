# One-to-one call reliability

LampOS uses Opus audio in a LiveKit room. Camera and screen sharing are optional. When a browser can send only H.264, it can still share a view by sending sampled JPEGs. The bridge decodes VP8 keyframes. It does not decode H.264 video.

## What happens during a call

| Condition | What the caller can expect |
| --- | --- |
| A VP8 track is published | The call shows **Connecting video…** until the receiver confirms a usable sample. |
| VP8 is unavailable, a subscription fails, or the negotiated stream yields no usable frame for five seconds | The browser unpublishes the video track before sending JPEGs. The call displays **JPEG** and keeps its existing audio path. |
| Releasing the track fails | **Retrying video…** remains visible while the browser retries. JPEG cannot start alongside a possibly active track. |
| A JPEG part or receipt is lost | The browser samples the current view again, including a static screen. **Retrying video…** clears on a matching receipt. |
| A camera or screen has permission but sends no playable frame for five seconds | LampOS releases that capture. Voice stays available and the caller can select a source again. There is no time limit on the permission prompt. |
| Signaling reconnects | **Reconnecting…** takes precedence. The original participants and call deadline must still match. A confirmed static screen needs no new upload. |
| WebRTC cannot establish the call | The browser closes the unused room and requests a fresh WebSocket call. An active call cannot silently move its conversation to another participant or room. |
| A phone rotates during a call | The preview shrinks to leave room for **End call**. If larger text or a permission notice needs more space, scroll inside the call. |
| Lumi starts a reply | **Interrupt** becomes active. The positions of the microphone, camera and screen controls stay fixed. |

The fallback stays on JPEG until the caller selects a source again. This avoids repeated format changes on a poor connection. A silent VP8 screen share can also switch to JPEG if the sender emits no new keyframes. Voice-only mode disables visual sampling.

## Delivery and privacy

A compatible receiver advertises `vision_receipts: "lamp.frame.v1"` in `call.ready`. Each receipt is addressed to the authorized participant. The six bytes contain the source (1 camera, 2 screen), the transport (1 VP8, 2 JPEG), and a big-endian 32-bit JPEG frame ID. VP8 uses zero in that field. A receipt confirms successful sampling, including a verified duplicate. It makes no claim about the model's interpretation or archival of an image.

The receiver keeps only the latest pending receipt on a separate, lossy topic. It can discard an incomplete, stale or corrupt JPEG without ending audio. An unchanged image can be acknowledged without being sent to the model again. Older receivers that omit `vision_receipts` keep the existing delivery behavior and have no timeout-based switch.

The sender allows one JPEG at a time, with at most 16 parts of 12 KiB. After publishing the last part it waits up to 1.5 seconds for a matching receipt. Consecutive failures delay the next capture by 1, 2, 4, then 8 seconds, capped at 8 seconds. The capture interval and network delay add to those times. The sender takes a fresh sample and discards an unfinished one on source changes or reconnects. The receiver admits at most one sample per second and limits the longest edge to 768 pixels.

Manual interruption and speech detection use the same validated playback position. The server can stop a long LiveKit reply between 20 ms audio packets and drop queued audio for that reply. Device buffers and network delay still affect when the caller hears silence. The original call's [history and recording settings](adr/0005-unified-realtime-voice-video-and-barge-in.md#what-enters-the-timeline) remain in force.

Open a saved turn in the original conversation to [download its recording or frame](FILE_DELIVERY.md). Each download checks your current access to that turn.

## Verify locally

Install the web dependencies and run the checks from the repository root with Node.js 24 and Go 1.24 or later.

```sh
(cd web && npm ci && node --test tests/livekit-feedback.cjs tests/call-vision.mjs)
go test -race -count=1 -run 'LiveKit|CallMedia|Vision|Playback' ./realtime ./gateway/calls ./gateway ./harness/engine
```

For the full media path use a disposable LiveKit development server and Playwright Chromium in the same loopback network. Only synthetic audio and a generated image are needed. No camera, microphone or model account is required.

Start the `livekit-server` executable in a separate terminal. The [development deployment](../deploy/docker-compose.infra.yml) pins version 1.13.11. The following command binds only to loopback and enables a local ICE candidate.

```sh
livekit-server --dev --bind 127.0.0.1 --node-ip 127.0.0.1 --config-body 'port: 7880
rtc:
  tcp_port: 7881
  udp_port: 7882
  enable_loopback_candidate: true'
```

Run the browser checks from another terminal. Stop the disposable server once all the selected checks finish.

```sh
(cd web && npx playwright install chromium)
LAMP_TEST_LIVEKIT_URL=ws://127.0.0.1:7880 go test -race -count=1 -v -run '^TestLiveKitBrowserSFU$' ./gateway
```

All three scenarios resume signaling, send microphone audio and verify advancing browser playback. The first confirms VP8. The second simulates an H.264-only sender and drops a JPEG fragment from a static screen. It requires one retry and checks that repeated uploads stop. The third negotiates real VP8, discards its decoded frames before sampling and requires JPEG recovery without a parallel upload.

To check the JPEG path in Linux WebKit, keep the same local server running and use the WebKit browser installed by Playwright.

```sh
(cd web && npx playwright install webkit)
LAMP_CALL_BROWSER=webkit LAMP_TEST_LIVEKIT_URL=ws://127.0.0.1:7880 \
  go test -count=1 -v -run '^TestLiveKitBrowserSFU$/^jpeg$' ./gateway
```

The test overrides the browser's advertised video codecs to select JPEG. WebKit still establishes a real WebRTC connection and sends Opus and JPEG data through the SFU. The synthetic screen repaints identical pixels after capture starts so WebKit can produce its first frame.

Inside a private Linux network namespace, give the Go peer a non-loopback interface for ICE. A namespace with only `lo` leaves the Go peer waiting for a candidate. A dummy interface with a private address and no default route is sufficient. Keep the LiveKit address and signaling listener on `127.0.0.1`.

## Check the workbench in Chromium and WebKit

Start a disposable [loopback workbench](../web/README.md#quickstart) with `deploy/configs/lamp.loopback.yaml`. The browser checks create local accounts and save test recordings. Use the default address or set `LAMP_WORKBENCH_TEST_URL` to a different loopback origin. Run the following commands from `web` on a Linux worker with the Playwright browser dependencies.

```sh
npx playwright install webkit
LAMP_CALL_BROWSER=webkit node tests/call-browser.cjs
node tests/call-browser.cjs
```

The last command uses Google Chrome by default. Set `LAMP_UI_CHROMIUM` to a local Chromium executable when Chrome is unavailable. Set `LAMP_CALL_VIDEO_DIR` to an empty private directory to record the first browser scenario as a WebM file. The video shows the screen. The test separately checks the saved WAV against the digest returned by the server.

Both engines use the real browser audio pipeline, JPEG encoder, WebSocket, BFF and Gateway. Chromium receives test media devices. WebKit receives a Web Audio tone and generated camera and screen streams. In the interruption scenario both engines start the tone after locating the button, so browser setup time cannot consume the 800 ms reply. The model is scripted. The test deliberately makes one WebRTC endpoint unreachable and replaces one answer with a stale event to verify the recovery paths. Playwright blocks the service worker in these contexts so that these two requests reach the test routes.

In WebKit, the test rotates the viewport between 844 × 390 and 390 × 844. It checks the hit targets for all four media controls and **End call**. It aims at the disabled **Interrupt** button before speech begins and taps the same point during playback. The saved transcript must reflect the interruption. Another call grants a screen share that produces no frames. The microphone keeps sending audio, the stalled track is released and a second share delivers a JPEG. The task handoff also checks that a preview alone cannot start work and that reopening a receipt finds the exact answer.

Linux WebKit tests browser behavior with synthetic devices. Before shipping on a physical phone, check the real permission prompts, rotation, switching between speaker and headset, backgrounding and resuming the call, and local recording downloads in the target iOS and Safari versions. Use a separate network test for carrier handovers and measure live model latency independently.
