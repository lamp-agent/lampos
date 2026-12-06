# Tier 1 code mode

Each run gets a new Goja realm, its own tools table and a cancellable deadline. The harness calls `Signatures` and `Run` with the same allowlist. Grant a tool by wrapping the existing authenticated, schema-validating and traced dispatcher in a closure that already knows the owner and session. The script supplies only its JSON arguments. Copy the grant map before sharing it with a run that could overlap changes to the registry.

Durable runs use `RunReplayable` with the script's stable seed and run timestamp. Repeating a script recreates its `Math.random()` sequence and its UTC clock. Use ISO date strings for portable parsing. Numeric calendar components and ISO times without offsets use UTC. UTC formatting also applies to local date accessors inside the replayable realm. Tool handlers receive the deadline and must finish their cancellation cleanup before the durable step can exit.

A synchronous script can pass a result from one tool to the next. For example, an application can grant three tools for manipulating a user's notes:

```js
const found = tools.find_notes({query: "trip"});
const draft = tools.summarize_notes({ids: found.ids});
const saved = tools.save_note({text: draft.text});
console.log("saved", saved.id);
return {id: saved.id};
```

Names containing dots or hyphens use bracket access, such as `tools["notes.find"]({query: "trip"})`. The run accepts a final expression or a function body with an explicit return. Structured arguments and results are copied through JSON. Exported Go structs, host errors, file handles, Node modules, HTTP clients and credentials are never installed in the realm. Source-map loading is disabled, including for dynamically parsed JavaScript.

Default limits are 25 calls, 64 KiB of source, 64 KiB of aggregate tool responses, captured console and final JSON, 16 concurrent native handlers per shared executor, and a two-second run deadline. Every console entry consumes at least one byte. A cancelled run interrupts the VM and propagates cancellation to handlers. If a handler ignores cancellation it retains a worker slot until it returns, so a deployment can bound outstanding native work. Tool-side effects need their own idempotency and cancellation semantics.

Goja executes inside the Go process. Its interrupt applies to interpreted execution. A native operation already executing may take longer, and the Go runtime cannot set a per-realm heap quota. Place workloads requiring hard CPU or memory isolation behind a separately limited worker process or the Tier 2 controller.
