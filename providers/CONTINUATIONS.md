# Native tool-loop continuations

LampOS can carry provider-issued state from an assistant tool proposal to the next model request in the same run. This helps a compatible model continue after tool results arrive or another worker resumes the run. The feature requires a provider that actually returns continuation material. No model output quality gain is assumed.

## Configure a route

Choose a chat endpoint under `providers.endpoints` and reference it from the desired chat or worker route. Check the model identifier and supported thinking mode with the upstream service. This example replaces one endpoint in an existing configuration.

```yaml
providers:
  endpoints:
    chat:
      protocol: anthropic-messages
      base_url: https://api.anthropic.com
      api_key_env: ANTHROPIC_API_KEY
      model: claude-sonnet-4-6
      adaptive_thinking: true
      expose_reasoning_summary: false
      timeout: 120s
      max_concurrency: 8
```

For durable runs on PostgreSQL, provision a separate `LAMP_REASONING_KEYS` ring on every Runtime replica and enable versioned checkpoint writes. Read [Run checkpoints](../docs/RUN_CHECKPOINTS.md) before a mixed-version rollout. Without the ring, durable runs continue using public history and tool receipts alone. The in-memory fixture uses an ephemeral key.

| Protocol | Behavior |
| --- | --- |
| [Anthropic Messages](https://platform.claude.com/docs/en/build-with-claude/thinking-tool-workflows) | Enable `adaptive_thinking` on compatible models. On [manual thinking models](https://platform.claude.com/docs/en/build-with-claude/extended-thinking), set `thinking_budget_tokens` to at least 1024 instead. The adapter adds the interleaving beta header for manual thinking with tools. It restores signed and redacted blocks in their original positions. Forced tool choices disable thinking. |
| [OpenAI Responses](https://developers.openai.com/api/docs/guides/reasoning/) | Select `openai-responses`. Requests use `store: false` and explicitly request encrypted reasoning items when tools are offered. The adapter returns those items in order with their function calls, without requiring server-side conversation storage. The `openai-chat` protocol has no equivalent replay path. |
| [Gemini GenerateContent](https://ai.google.dev/gemini-api/docs/generate-content/thought-signatures) | Select `gemini` or `google-gemini`. A signature follows its original text or function-call part, including parallel calls. Migrated history retains the compatibility fallback for models that require a signature. |

`expose_reasoning_summary` controls the optional public summary channel separately. Leave it disabled to suppress displayed summaries. Enabling it does not expose signatures or encrypted items.

### Choose a reasoning effort

Set the optional endpoint field `reasoning_effort` only for models that support
the selected level. LampOS accepts `none`, `minimal`, `low`, `medium`, `high`
and `xhigh`. Leaving the field unset preserves the provider default.
[Chat Completions](https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create)
and [Ollama](https://docs.ollama.com/api/openai-compatibility) use
`reasoning_effort`. [Responses](https://developers.openai.com/api/reference/resources/responses/methods/create)
uses `reasoning.effort` alongside the independent summary setting. Changing
the level invalidates private replay state. Creator trial reports record the
requested level only when every successful step used the same model and level.
Confirm provider support before attributing a quality change to this setting.

## Runtime contract

`ObserveChatSelection` reports `ReplayedBatches` once per successful model call. Each earlier assistant tool batch contributes one when the native adapter encodes its verified state in the request, even if that batch contains several tool calls. Two successful requests replaying one and then two batches contribute three in total. Failed attempts, interrupted streams, plugin calls with stripped state and Gemini migration placeholders contribute no replay count. This measures transmission. Model quality needs separate evaluation.

- A complete tool batch carries an immutable `Message.Continuation`. For streaming, accept the value on the terminal `ChatDelta` only after `Stream` returns successfully. Never dispatch from partial deltas.
- The runtime associates the state with its committed batch. The adapter checks protocol, base URL, requested model, credential binding, thinking settings, visible assistant text and ordered tool calls on every attempt. Credential rotation or an edited batch makes the old state ineligible. Plugins receive only the public projection.
- `MarshalBinary` produces a private **unencrypted** recipe. Pass it directly to the runtime's authenticated checkpoint cipher. Keep it out of ordinary session events, logs, tracing, model replay cassettes and memory. The adapter caps each encoded recipe at 256 KiB.
- Ineligible, missing or oversized receipts fall back to projected public history. Existing tool results remain authoritative. The fallback never authorizes repeated tool execution or retries after committed model output.

## Verify without provider credentials

```sh
go test -race -count=1 ./providers/... ./eval/replay
go test -race -count=1 -run TestPrivateContinuationAcrossWorkerTakeover ./harness/engine
```

The tests exercise local HTTP fixtures, streaming, item ordering, incompatible failover and encrypted worker takeover. Before enabling a production route, measure completion rate, token costs and duplicate tool effects against a fixed task set on the configured model.
