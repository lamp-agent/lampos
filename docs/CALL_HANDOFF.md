# Confirm a private task after a LampOS call

A caller can review the original user transcript next to a proposed task, then start the work under an existing personal Agent. The recording and video stay in the source session. The task is separate text. For example, the [sales brief](../examples/sales-brief/README.md) derives a month from a screen selection and adds its filename to the task. The spoken request alone contains no filename.

## Review and confirm

Use the owner's bearer credential on the [Agent API](../api/openapi/v1/agent-api.yaml). Choose a final user transcript from `GET /v1/sessions/{source_session_id}/events`, using its `id` and `seq_no`. The source must be the owner's active primary history. A partial caption, assistant answer, inherited event or unsynchronized call cannot supply this reference. The destination must be an existing personal session outside any delegated or forked branch.

Send the following fields to `POST /v1/agent-api/call-handoffs/preview`. Supply real IDs from the source event and the existing target session.

```json
{
  "source_session_id": "11a79409-8f14-44e4-8cda-ad125aeab23a",
  "source_event_id": "a74b81bb-c8b6-5754-a4d3-d608c2cecc78",
  "source_seq_no": 42,
  "session_id": "a948ac63-6a6d-4e50-9e1e-1ade1e87c248",
  "text": "Prepare three questions for my next sales review."
}
```

Show the owner the returned `source_transcript`, `text`, target `agent_id` and `agent_version`, and any `edge_read` details. The service resolves `call_id`, `turn_id` and `modality` from the event. It checks the active source and target, including the owner's Dot. Previewing creates no run. If the owner declines, stop here.

After approval, post the same request plus `expected_action_hash` set to the returned `action_hash` to `POST /v1/agent-api/call-handoffs/confirm`. The runtime recomputes the hash and checks the final again in the admission transaction. The confirmation and its immutable source reference are recorded in the admitted run. A retry returns that run. Changing the task or target conflicts. There can be at most one confirmed run per source event.

## Scope and receipts

Without `edge_read` the Agent has no device access. To authorize a file read, both requests must include an `edge_read` object with `device_id`, `mount_id` and an exact relative `path`. The device must already be paired, mounted on the target session and readable by the target Agent. This option limits the run to one logical tool charge. It cannot list directories, edit files or change the approved path. Ordinary approval checks still apply. The runtime can ask the owner a question. A clarification can use the available tool charge.

The submitted text carries the `call_handoff` external source label. Confirmation grants no ability to send messages, delegate, run scripts or write to a workspace. The normal model provider still receives the task and any authorized read result. Keep sensitive files out of this flow unless that provider may process them.

Use `GET /v1/agent-api/runs/{run_id}/call-handoff` to check the confirmation timestamp and current run status. When complete, `result_event_id` and `result_seq_no` identify the committed assistant event on the active target branch. Match both fields against the target history. An ordinary message carrying the same text has no handoff receipt. Completion records the assistant's answer. Check separately whether any promised file was actually delivered.

The receipt proves which authenticated request confirmed a specific task. It makes no claim about who spoke, whether a person clicked a button or whether the text faithfully interprets an image. A changed lineage can invalidate a queued task or make an old receipt unavailable. The owner can cancel work through the usual run controls. The queue cannot edit the confirmed text or promote it into another run.

## Verification

Run the split Gateway and Runtime test with the in-memory store or add disposable PostgreSQL through the local fixtures.

```sh
go test -count=1 -run '^TestCallHandoffSplitGateway$/memory' ./gateway
go test -count=1 -run '^TestCallHandoffEdgeRead$' ./harness/engine
python3 deploy/tests/golden_services.py -- go test -count=1 -run '^TestCallHandoffSplitGateway$' ./gateway
```

For a complete WebSocket call with a paired device, use the sales brief above. Its local reader checks the source boundary and the script compares each result against independently generated totals.
