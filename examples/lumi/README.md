# Publish Lumi as an ordinary companion

Use this recipe when you run the consumer application and want to manage its Agent in Agent Hub. It creates one `COMPANION` through the [creator SDK](../../sdk/README.md) and publishes four synthetic cases. There is no database seeding, special platform Agent ID, application key or automatic rollout. The initial blueprint has no tools or computer access.

Use Python 3.10+ from the repository root. Start a PostgreSQL 0040 deployment with evaluation control enabled. Set `LAMP_GATEWAY` to the public Gateway origin and provide `LAMP_CREATOR_TOKEN` through your secret manager. This is the publisher's personal access token. Do not pass an app key or an initial login ticket.

Choose one visibility **before** the first publication.

- For the publisher alone, run `python examples/lumi/register.py`.
- For users in the same tenant, run `python examples/lumi/register.py --tenant-visible`.

To request an evaluation, append `--evaluate` followed by a new lowercase UUID. This may incur model charges. Keep the UUID unchanged on retries. The script prints the job ID for **Agent Hub → Lumi → Quality Studio**. It verifies the original owner, companion type, status, visibility, v1 prompt and existing suite before reusing the setup. It never replaces an existing publication. Manage later revisions in Agent Hub.

## Include calendar briefings

On a fresh registration, use `python examples/lumi/register.py --with-briefings` to publish eight cases. Keep this option on retries. The additional four decisions use synthetic changes to a meeting time. An advance of 20 minutes and a delay of exactly 15 minutes require a notification with the new time. A 14-minute delay and an unchanged event require explicit suppression. No calendar subscription, real appointment or model call is created during registration alone.

When evaluating the mixed suite, check the decision counts in `event_metrics` separately from the wording grades. The expected totals are two true positives and two true negatives. A correct decision can still return the wrong time. A missing observation cannot establish silence. Read the [creator evaluation guide](../../docs/CREATOR_EVAL.md) for how to interpret partial results.

The [business server](../business-server/README.md) demonstrates a separate application that owns its inbox and calls the same Agent API for Lumi and a third-party specialist. If you enable a [business canary](../../docs/BUSINESS_CANARY.md), a mixed suite requires both chat and reviewed briefing evidence. A completed registration or an offline test does not enroll a customer.

## Select the product home

1. Copy the three values under `app_settings` from the JSON receipt into your consumer deployment. Use the environment of `lamp-app` or the combined `lampd`. Normal Compose forwards all three settings from its environment.
2. Restart that application. Open Lumi from Agent Hub. A second user in the tenant must install a public companion before opening it.
3. Check `GET /bff/v1/me`. The selected conversation appears as `lumi_home.primary_session_id`. The personal primary and its earlier messages remain available. The app reads its own history at `GET /bff/v1/sessions/{session_id}/im`.

This sets the conversation home. It does not migrate historical content or reassign every default feature to the new companion. Remove the three app settings together to return to the original home. [IM storage, access and recovery](../../docs/LUMI_IM.md) describes the application boundary.

## What the test proves

`make platform-e2e` calls this script twice with the same evaluation operation, checks a single suite and job, grades eight turns across four independent cases and verifies separate sessions and stable app messages. The controlled model is a transport fixture. Evaluate real behavior independently with your own provider, budget and representative holdouts.
