# Screenless agents

A computer owner can register a program that speaks the Dispatch JSON Lines protocol. Each launch has its own process group, stdin and stdout. A browser selects the listed program in an approved project. Neither executable names nor arbitrary arguments come from a prompt.

```json
{
  "folders": ["/home/owner/project"],
  "programs": {
    "writer": {
      "argv": ["/opt/agents/writer"],
      "agent": "jsonl",
      "screen": false,
      "models": [{"id":"writer", "efforts":["medium"]}],
      "commands": [{"name":"/summarize", "description":"Summarize this session"}]
    }
  }
}
```

Use a trusted program you installed. A JSON Lines adapter has the same project access as its operating system account. Dispatch supplies a selected model and effort as separate `--model` and `--effort` arguments. A computer can map a public model ID to its local `argument`. Discovery uses the configured models and shortcuts. Plan mode and PTY keys are unavailable. To support images the owner must opt in with `"attachments":true`. A new process starts a fresh session. Use an explicit reviewed handoff to continue elsewhere.

## Provider access

The default configured route is local. To use a provider, configure its approved profile, provider, access method and models in the launch policy and enroll the matching named program and project in Locus. A portable key requires an explicitly authorized transfer to that recipient. A delegated profile uses the provider-issued binding on the recipient. Dispatch strips credential variables from the common launch environment. For an authorized managed launch, the adapter receives only the scoped `DISPATCH_PROVIDER_TOKEN` binding. Native client sign-ins remain with their original client. Grant changes invalidate subsequent uses. Model availability remains specific to the receiving program and computer.

## Frames

Use UTF-8 and flush after each newline. Output lines are bounded to 1 MiB. The examples below abbreviate the random turn ID to `T`. Echo its exact value on every event. A named `item` joins deltas with a final snapshot. An adapter handles one active turn and one outstanding request at a time.

Dispatch writes a prompt to stdin.

```json
{"type":"prompt","turn":"T","text":"Prepare a summary"}
```

The adapter can publish text, a public extension and a request on stdout.

```json
{"type":"text.delta","turn":"T","item":"a","text":"Draft"}
{"type":"message","turn":"T","item":"a","text":"Draft prepared."}
{"type":"progress","turn":"T","public":{"label":"Sections","done":1,"total":2}}
{"type":"checklist","turn":"T","public":{"steps":[{"step":"Review","status":"pending"}]}}
{"type":"input.requested","turn":"T","id":"review","kind":"approval","description":"Publish the summary?"}
```

App2 receives a scoped request ID. A writer calls `dispatch.answer(id, started, request, decision)` on that original session. Approval choices are `approve` and `decline`. A request with `kind: "input"` accepts nonempty text up to 8 KiB. The adapter sees its own request ID on stdin.

```json
{"type":"answer","turn":"T","id":"review","decision":"decline"}
```

The adapter reports the outcome separately on stdout. Use unique request IDs within a turn. An acknowledgement that the answer was queued gives no evidence that a command ran.

```json
{"type":"input.resolved","turn":"T","id":"review","outcome":"declined"}
{"type":"turn.terminal","turn":"T","status":"interrupted"}
```

An interrupt arrives as `{"type":"interrupt","turn":"T"}`. Reject work after a terminal outcome. End each turn with `completed`, `failed` or `interrupted`. On disconnect, any outstanding request becomes uncertain. Never retry an action automatically.

Unknown extensions must supply the field `public` with data suitable for all authorized viewers. The app shows sanitized data as text. Keep credentials, private planning, environment data, executable content and control messages outside the public stream.

Codex's terminal retains its own approval protocol. A status flag can tell App2 to show the original terminal, but it cannot create an actionable chat request.
