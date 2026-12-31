# LampOS · From a video call to a sales brief

The caller asks “Find the three biggest sales drops in the highlighted month and prepare a short report.”
The selected month appears only on the shared screen. Play the archived conversation, compare March
with April and open the two downloaded CSVs. May shows what happens when one channel is missing.

This example generates its own speech, pictures and retail files. The loopback model recognizes one
recording and the three month buttons in this example. It computes the ranking from the file that
LampOS returns. It needs no model key, microphone, camera or personal files.

## Run on Linux

Use a checkout of the repository with Go, Docker and Python 3.11 or newer. FFmpeg needs the
`flite` filter with the `kal` voice. On Ubuntu the `ffmpeg` and `python3-venv` packages provide the
media and Python tools. Run these commands from the repository root.

```sh
python3 -m venv /tmp/lamp-sales-venv
. /tmp/lamp-sales-venv/bin/activate
python -m pip install -r examples/sales-brief/requirements.txt
python examples/sales-brief/demo.py --output /tmp/lamp-sales
```

Approve pairing and then the reviewed task with `y`, or press Enter to decline either step.
Open `/tmp/lamp-sales/index.html`
in a browser after the command finishes. Keep its folders alongside it for local playback.
The output directory must be new.

To repeat with different numbers and approve only the generated demo files in advance, run

```sh
python examples/sales-brief/demo.py --approve-demo-read --seed 23 --output /tmp/lamp-sales-23
```

The first run may fetch Go modules and container images. The command builds Gateway, Runtime,
Realtime and `lamp-edge`, then starts disposable PostgreSQL, Valkey and MinIO instances on loopback.
It removes the temporary services, accounts and workspaces on exit. The downloaded examples remain
where you asked to save them.

## What to check

- **Screen and voice.** The same 24 kHz voice request accompanies each JPEG over the video call
  WebSocket. The client checks the final transcript, the spoken reply and both archived tracks.
  A blank selection prompts for a month and opens no file.
- **Confirmation.** The call has no device access. After reviewing the archived selection, the
  client asks permission to pair a temporary device and mount a single generated file read-only.
  Each month already has its own folder. The server resolves the original user final and
  returns the task, target companion and exact read path for review. Declining the first
  prompt skips pairing. Declining the second disconnects the device without submitting a task.
  The advance approval option covers both prompts for these generated files only.
- **Handoff.** The owner confirms the reviewed hash. The new personal run can read the
  selected file with `edge_read_file` once. It cannot send messages or change files.
  The client checks that a repeated confirmation returns the same run, then matches its
  [server receipt](../../docs/CALL_HANDOFF.md) to the final assistant event.
- **Sales.** The report compares consecutive calendar months in whole US dollars. It sums store and
  online sales by region, subtracts current from prior sales, excludes gains and flat sales,
  then sorts equal declines by region name. Both complete reports include a tie at third place.
  Independent regional totals from before the split must agree with the returned result.
- **Revocation.** The client revokes the device before publishing. It checks that the old mount
  cannot be rebound and that the same session has lost its read tool. Existing conversation
  history and previously authorized copies remain readable by their owner.
- **Delivery.** The client publishes and downloads the CSV through the session artifact API.
  It checks the filename, byte count, SHA-256 and content. A second tenant with the same user ID,
  the owner's other session and an anonymous caller cannot retrieve the CSV. The incomplete May
  file produces no download.

`receipts.json` links each confirmed call event to the action hash, run and result event.
It also lists outcomes and SHA-256 digests for the synthetic input files and downloaded
media. After stopping the writers, the client checks every artifact digest in the disposable
database against those downloads and verifies the outbox is empty. All configured model traffic
stays on loopback. The page contains no account tokens or temporary access links.

For a quick check of the sales math, run `python -m unittest discover -s examples/sales-brief`.
