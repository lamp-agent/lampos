# 05 · 24/7 Telegram, Slack, Discord & Feishu Personal Agent

LampOS natively ingests signed webhooks from **Telegram**, **Slack**, **Discord**, and **Feishu (Lark)**, maps external chats to tenant-scoped personal agent sessions via durable outbox replies, and preserves full HITL approval and IFC security boundaries.

## Setup

1. Merge the `channels:` snippet from [`channels.yaml`](channels.yaml) into your `lamp.local.yaml`.
2. Set the corresponding bot tokens and signing secrets in `.env`.
3. Point your provider webhook URL to:
   - Telegram: `https://<your-gateway>/v1/channels/telegram/<channel_id>/webhook`
   - Slack: `https://<your-gateway>/v1/channels/slack/<channel_id>/events`
   - Discord: `https://<your-gateway>/v1/channels/discord/<channel_id>/interactions`
   - Feishu: `https://<your-gateway>/v1/channels/feishu/<channel_id>/events`
