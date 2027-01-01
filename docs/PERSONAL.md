# LampOS Personal

Double-click [LampOS.cmd](../LampOS.cmd) on Windows. On macOS or Linux run
`pwsh -File ./LampOS.ps1 -Interactive` from the checkout. You need a local
Docker Linux engine with Compose 2.24 or newer and Windows PowerShell 5.1
or PowerShell 7. The first image build requires internet access and may
take several minutes. No host Go, Node.js, database or model key is required
for the demo.

1. Start Docker. Launch LampOS and let the health checks finish.
2. Choose `y` to copy the one-time ticket to your clipboard. In the browser
   enter `personal`, expand **Add bootstrap token**, paste the ticket and
   press **Enter workspace**. Clear the clipboard and its history afterward.
3. Click **Prepare demo**, send `/demo launch`, choose **Team pilot**,
   then click **Send answer**. Open the canvas and save a change.
   **The demo planner is scripted.** Other messages echo back.
   Conversations, run events, artifacts and identities persist locally.
   Use a separate model profile below for real inference.
4. To return later, launch again. If you need a fresh login, choose `y` when
   offered a new ticket. This replaces the current ticket and restarts the
   application. Existing user sessions have their own lifetimes.

The launcher never sends tickets through URLs. Without a clipboard, copy
only the value after `LAMP_PERSONAL_BOOTSTRAP_TOKEN=` from the private file
identified at startup. Do not share the file or a screenshot of its contents.

## One entry point

Run these commands in PowerShell at the repository root. Use
`pwsh -File ./LampOS.ps1` in place of `.\LampOS.ps1` from a Unix shell.

```powershell
.\LampOS.ps1 start -NoBrowser
.\LampOS.ps1 status
.\LampOS.ps1 login -CopyTicket
.\LampOS.ps1 stop
```

`status` checks the API readiness endpoint, the Web home page and the
authentication boundary on `/bff/v1/me`. A stopped or unhealthy profile
returns a nonzero exit code. `stop` keeps all data. Use `start -Rebuild`
after changing source code. Closing the browser or terminal leaves the
services running. Only `start` creates a profile. If a name is misspelled,
`login` stops before creating files, containers or volumes.

On first start the launcher picks two available IPv4 loopback ports and
stores them in the profile. The same workbench origin is used after a
restart or ticket rotation. Use the displayed `127.0.0.1` address for
calls. Compose authorizes that exact Web origin for WebSocket upgrades.
A2A cards advertise the profile's API origin.
Use `status` to find both addresses. If a port is already in use, release
it before starting the profile again. The launcher never silently moves
an existing profile to a new origin.

For a v1 profile with local media, the first `start` or `login` after an upgrade
saves the currently published ports of running services. Stopped services
receive new ports once. The upgrade preserves existing credentials and
storage. Only `login` or an explicit request for a new ticket rotates it.

## Real models and existing installations

```powershell
.\LampOS.ps1 start -ProfileName local -Provider ollama -CopyTicket
.\LampOS.ps1 start -ProfileName cloud -Provider openai -CopyTicket
.\LampOS.ps1 stop -ProfileName local
.\LampOS.ps1 start -Checkout
```

- For Ollama, install `qwen3:8b` on the host and ensure
  `host.docker.internal:11434` is reachable from Docker. See the
  [Ollama profile](../deploy/configs/lamp.ollama.yaml).
- For OpenAI, supply `OPENAI_API_KEY` through the launching shell each time
  you start or rotate the ticket. Model requests can incur charges and send
  conversation context to the provider. The launcher keeps the key out of
  its profile file. Docker administrators can inspect container environments.
- Each profile retains its initial provider. Pass the same `-ProfileName` to
  all commands. Use another name to try another provider. Readiness checks
  make no inference requests and do not validate a model or its credentials.
- `-Checkout` explicitly targets the existing `lampos` Compose project and
  the repository root `.env`. Use it after `lampd init` or the manual
  [Compose quickstart](../README.md). Put provider configuration in that
  file. This mode leaves ticket management to the existing initialization
  workflow. It supports `start`, `status` and `stop`.
- For manual Compose deployments using a different browser hostname, set
  `LAMP_WORKBENCH_ORIGIN` to the exact browser origin, including scheme and
  non-default port. Set `LAMP_INTEROP_PUBLIC_ORIGIN` to the API origin when
  changing its port. Use a fixed Web port for calls. A Web port of zero
  requests an unknown Docker assignment and cannot set an origin at startup.

## Storage and troubleshooting

Managed profiles use the shared [Compose stack](../docker-compose.yml).
The launcher starts `postgres`, `lampd` and `web`. PostgreSQL 17 stores
conversation history. Media, artifacts and skills live on the application volume.

The project name is `lampos-personal-<profile>`. The default profile is
`default`. Stop the instance before backing up the private
`var/personal/<profile>/.env` file with both volumes, `lampos_postgres` and
`lampos_app_var`. The application volume contains persistent signing and
encryption material. A fresh checkout
with missing profile metadata refuses to replace passwords on existing
volumes. Restore the matching file or choose another profile. Rebuilding
images does not migrate an existing database. For databases older than 0042, follow the
[0042 upgrade guide](UPGRADE_0042.md) first. Apply [0043](UPGRADE_0043.md),
[0044](UPGRADE_0044.md) and [0045](UPGRADE_0045.md) before starting this release.

For a profile that used MinIO, keep its original configuration and volumes.
The launcher accepts local media profiles only. Use a new profile name to try
local storage while retaining the earlier installation and its objects.

If startup fails, check Docker Desktop for the named project and inspect
the service reported by the launcher. A failed image build can be retried
with `-Rebuild`. Ensure Docker can access the checkout and has space for
build layers and database volumes. Never post unredacted container logs,
Compose configuration or environment output. The launcher provides no
data deletion command.

For a disposable integration run with Python 3, PyYAML and
`websockets==15.0.1`, execute
`python deploy/tests/personal_launcher.py`. The test creates an isolated
profile, checks login replay rejection and watches a completed run through
the browser-facing BFF. It verifies a running v1 upgrade, stable origins
after restart, history after ticket rotation, a WebSocket call with synthetic
PCM through the Web origin and A2A discovery for a private test Agent. It
removes only the temporary project's own containers, local images, volumes
and profile.

With Node.js, Playwright and Chrome installed, add `--browser` to this
command. Chrome signs into the disposable profile, chooses **Team pilot**
in the launch demo and saves the resulting Canvas as version 2. After the
stack restarts, the test reads the edit back through the authenticated BFF.
Set `LAMP_UI_PLAYWRIGHT` to the Playwright module path if installed outside
the normal Node.js search path.
