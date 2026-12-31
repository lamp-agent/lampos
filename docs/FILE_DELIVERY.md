# Save a file from your conversation

Sign in to the same personal workspace on the device where you want to save the file. Open the original conversation and choose **Download** on a PDF, CSV, Excel workbook, ZIP archive or generated media card. For a [saved call turn](CALL_RELIABILITY.md), choose **Download recording** for the WAV clip or **Download frame** for the JPEG. A voice or video call must already have a recording or frame saved to that turn.

The browser saves only the item you choose. The suggested filename uses a LampOS file ID and an extension from the stored file type. The card title never controls the filename. The download grants no permission to run commands, write to a paired device or send a file to another person.

You can cancel a transfer from its card. If access has changed, reopen the original conversation. If the connection drops, download the file again from the start. A preview link is unnecessary. Private tool output, browser screenshots and uploaded media without a generation receipt are excluded from file downloads.

## Size and integrity

- A file can be up to 128 MiB. A call clip or frame can be up to 6 MiB.
- The browser allows two transfers at a time. Above 16 MiB it uses a local save picker when available and streams to the selected file. Other browsers assemble a bounded Blob before saving.
- The gateway checks the complete file against its stored SHA-256 digest before releasing the last part. The browser checks the name, type and exact byte count, and also recomputes SHA-256 for files up to 16 MiB.
- A partial transfer cannot be resumed. Downloads of conversation files have a four-minute upper bound and end sooner if authorization expires.

## API

Authenticate each GET with the owner's bearer token. The [Agent API](../api/openapi/v1/agent-api.yaml) and [Workbench](../api/openapi/v1/bff.yaml) use the same session and artifact IDs.

```text
/v1/agent-api/sessions/{session_id}/artifacts/{artifact_id}/download
/bff/v1/sessions/{session_id}/artifacts/{artifact_id}/download
```

These endpoints reject query parameters and byte ranges. The gateway checks the tenant, owner, session and current Agent installation for each 256 KiB part. A generated image, video or audio clip must have a generation receipt in that session. The success response includes `Content-Disposition: attachment`, `Content-Length` and `X-Lamp-Artifact-SHA256`. Check the byte count and digest before accepting the file.

Saved calls use the existing `/realtime/calls/{call_id}/media` endpoint with `session_id`, `turn_id`, `role` and `uri`. Include `event_seq` from the selected turn's `seq_no` to request a download. It must match a visible turn in that session. A fork cannot use the original session's recording through an inherited turn.

## Verify locally

From the repository root, run the Go checks. Then start a disposable [loopback workbench](../web/README.md#quickstart) and run the browser checks with Node.js 24 and Chromium.

```sh
go test -race ./gateway ./gateway/delivery -run 'AgentResourceSplit|Download|CallMediaPlayed'
cd web
node --test tests/download.mjs
npx playwright install chromium
export LAMP_UI_CHROMIUM="$(node -p 'require("playwright").chromium.executablePath()')"
node tests/owner-download.cjs
node tests/call-browser.cjs
```

Set `LAMP_WORKBENCH_TEST_URL` for another loopback address. Set `LAMP_UI_CHROMIUM` to a local Chromium executable when Chrome is unavailable. The owner check opens two independent browser contexts for the same user, saves a CSV from conversation history, verifies the bytes and checks that another owner cannot read it. The call check downloads a saved turn after playback.

For the storage path, provision disposable PostgreSQL and S3-compatible storage with the project migrations and an empty bucket. Set `LAMP_TEST_POSTGRES_DSN` and `LAMP_TEST_S3_ENDPOINT`, `LAMP_TEST_S3_REGION`, `LAMP_TEST_S3_BUCKET`, `LAMP_TEST_S3_ACCESS_KEY` and `LAMP_TEST_S3_SECRET_KEY`. Run from the repository root.

```sh
go test -race -count=1 -v ./gateway ./harness/store/pgstore -run 'AgentResourcePostgresMinIO|PostgresDownloadMediaReceipt|PostgresMinIOCallMedia'
```
