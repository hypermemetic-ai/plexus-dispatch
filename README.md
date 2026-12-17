# Plexus Dispatch

`plexus-dispatch` starts Claude Code, Codex or a configured
[JSONL adapter](ADAPTERS.md) on this computer, manages
terminal sessions and streams structured events. A Locus host mounts
Dispatch alongside other services for a paired browser. The standalone
`plexus-dispatch` binary serves the same `dispatch.*` interface.

Create one `Dispatch` with the computer’s launch list. Mount it on each
device’s Plexus server with a live write check. Each mount shares the
same registry, so a reconnecting client can select a running session.

```rust
use plexus_dispatch::Dispatch;

fn mount(
    server: &mut plexus::Server,
    dispatch: &Dispatch,
    can_write: impl Fn() -> bool + Send + Sync + 'static,
) {
    plexus::serve(dispatch.with_write_access(can_write), server);
}
```

Use `dispatch.catalog` to load choices for an agent and a project.
`dispatch.start` returns a session. Subscribe to `dispatch.events` and
use `dispatch.send` for prompts and interrupts. The reply arrives on
the event stream. To reconnect, pass the last applied offset as `after`.
The browser binds the generated `DispatchClient` to the activation hash.
Upgrade Locus and the browser together when this contract changes.

## The activation

| method | parameters | answers |
|---|---|---|
| `catalog` | `kind`, `cwd` | provider and model choices, efforts, modes, commands and image support visible to a writer |
| `start` | `kind` (listed program), `cwd` (listed folder), `name?`, `cols?` (120), `rows?` (40), `options?` | `session` |
| `sessions` | | every `session`, running or ended, oldest first |
| `history` | `agent?` (`codex` or `claude`), `after?`, `limit` | saved conversations outside the live session list, newest first |
| `conversation` | `reference`, `before?`, `limit` | a chronological page of saved user and assistant messages |
| `adopt` | `reference` | join or continue the eligible native session without sending a prompt |
| `threads` | | authorized local sessions, their conversation IDs, titles, order and signed receipts |
| `thread` | `conversation`, `before?`, `limit` | up to 30 durable public turns executed on this computer |
| `assign` | `id`, `started`, `conversation?`, `nonce`, `previous?` | reserve one turn for this destination without sending input |
| `submit` | `turn`, `text` | claim the assigned turn and attempt delivery once |
| `delivery` | `turn` | look up an existing turn by ID or original nonce |
| `replicate` | `proof` | merge a peer's signed assignment or delivery receipt |
| `answer` | `id`, `started`, `request`, `decision` | answer an outstanding [adapter request](ADAPTERS.md) on its originating session |
| `screen` | `id` | `snapshot`: the screen now (an ended session's last one) |
| `watch` | `id`, `after?` | the screen now or events after an offset, then live output, resizes and exit |
| `events` | `id`, `after?` | replay structured items after the offset and follow until the session ends |
| `messages` | `id`, `started`, `before?`, `limit` | a chronological page of typed events, an optional earlier offset, live cursor and truncation flag |
| `send` | `id`, `action` (`Prompt` or `Interrupt`) | acceptance of one structured action |
| `write` | `id`, `keys` (bytes) | number of terminal bytes accepted |
| `attach` | `id`, `image` (PNG, JPEG, GIF or WebP bytes) | path to the image for the lifetime of the session |
| `type` | `id`, and bytes streamed in (`Input<Bytes>`) | how many bytes went in, when the input ends |
| `resize` | `id`, `cols`, `rows` | `session` |
| `stop` | `id` | `session`, once it has ended |

- **session**: `id`, `name`, `kind`, `cwd`, `started` (ms since the epoch),
  `cols`, `rows`, `alive`, `exit-code` or `signal` once ended, `pid` (also
  its process group and session), optional structured `agent` and launch
  `options`, and `screen`
  (whether the session has a PTY).
- **snapshot**: `offset` (last output or resize drawn), `cols`, `rows`, `cursor-row`, `cursor-col` (zero-based),
  `cursor-hidden`, `alternate` (on the alternate screen), `title`, `ansi`
  (bytes: escape sequences that draw the screen, colours, attributes, input
  modes, title and cursor included, into an empty terminal of that size; an
  xterm-style renderer writes them as they are) and `text` (the rows as plain
  text).
- A watch opened without `after` starts with `screen`. Each `output` or
  `resized` item advances the offset by one. Passing `after: 0` replays
  the log from its first record. `ended` reports the exit code or signal,
  `missing` identifies an unknown session and `failed` reports log I/O
  errors or an offset beyond the end.
- A start outside the launch list or mutation by a watching-only device
  answers `refused`. Size bounds are 10–1000 columns and 2–500 rows.

A session that exits on its own is `ended` in its watches and in `sessions`,
and its last screen stays readable. `stop` hangs up on the program and sends
it `SIGTERM`, with everything in its process group and in its session (a
shell puts each job in a group of its own); what is left after three seconds
is killed. When the program ends, by `stop` or by itself, whatever it left in
its group or session is ended too, and the terminal is freed.

## Configure launches

On the machine, create a JSON file naming the programs and exact folders
available to callers. Supply the absolute executable path and any fixed
arguments locally. For example, after substituting the installed paths:

```json
{
  "programs": {
    "claude": {"agent": "claude", "argv": ["/opt/bin/claude"]},
    "codex": {"agent": "codex", "argv": ["/opt/bin/codex"]},
    "claude-pipe": {"agent": "claude", "argv": ["/opt/bin/claude"], "screen": false}
  },
  "folders": ["/home/person/project"],
  "env": {"TERM": "xterm-256color", "HOME": "/home/person", "PATH": "/usr/bin:/bin"}
}
```

The standalone binary reads its launch file only from `PLEXUS_DISPATCH_CONFIG`.
An unset variable, absent file or empty list disables launches. When Locus
embeds Dispatch, the host supplies the launch list directly.

The requested directory must resolve to an exact match in the launch list.
Dispatch keeps the directory open through spawn. The initial environment is
`SHELL=/bin/sh` plus the file's explicit values, including any override
of `SHELL`.

### Continuing a conversation across computers

Each authorized session has a stable `conversation`. A writer also gets
`destination`, an opaque identifier for that session, start time and
computer registration. Match sessions by these identities. Titles can
repeat across sessions or computers.

1. Load each reachable computer's `threads`. Group the local fragments by
   `conversation`. Read `thread` on each authorized source, using
   `previous` as the exclusive `before` cursor. Merge by ascending
   `(sequence, turn)`. The public prompt, answer, model, effort, project
   label, harness, receiving session and delivery status stay on their source.
2. For an explicit send, select or start the exact authorized destination.
   Review any text that should go to a different session. A fresh session
   receives only the submitted text. The owner can leave a summary out.
3. Create the nonce once as `session.destination + "." + crypto.randomUUID()`.
   Call `assign` on that computer with its session ID and start time. For a
   handoff include the original conversation ID and the latest turn's
   `proof`, or the original session's `threads` proof before its first turn.
   Refresh stale proofs on their source. An assignment starts no work.
4. Call `submit` with the returned turn ID and the reviewed text. Follow
   `events` after `from` through `until` when present. A range of zero to
   zero means the original live cursor belongs to a previous process or
   imported history. Use the stored public turn in that case.
5. Carry the returned proof back to participating computers with
   `replicate`. Refresh the receipt using `delivery` after completion.
   Each recipient checks the Ed25519 signature, user, group, current
   registration pins and five-minute lifetime. The signed statement contains
   opaque identities, logical order and status. It carries no prose, provider
   credentials, file paths, native handles or execution permission.

An `assigned` turn has yet to claim delivery. Dispatch commits `uncertain`
to SQLite before attempting input. `accepted` means the input channel
accepted the write. `confirmed` records a matching root user message.
Only the matched turn outcome yields `complete`, `failed` or `interrupted`.
A terminal command can remain unconfirmed. After a disconnect, retain the
draft and query `delivery` on the same computer using the turn ID or nonce.
An identical duplicate returns the stored result. A different payload for
the same turn is refused. Dispatch never retries a claimed write or moves it
to another session. A crash between claiming and writing can therefore leave
an undelivered, uncertain turn.

Each destination orders a new assignment after the largest sequence it has
seen. Concurrent independent turns sort by turn ID to break ties. When a
newer peer receipt is known, a fresh receipt from that point or later is
required to continue. A replica cannot supply a disconnected peer's private
messages. `shared` indicates known peer participation and `current` identifies
the latest known local session. Disconnected replicas may lack newer updates.

Dispatch keeps `dispatch-conversations/history.db` beside the launch file
inside an owner-only directory. It retains public turns, assignment metadata,
submission digests and a local identity key across restarts. Protect the
directory like the harness history. No automatic expiry applies to these
local records. Temporary proofs expire independently. Removing the store
loses the conversation links and delivery ledger.

### Launch choices

`Dispatch::launch_choices()` supplies project folders and structured program
names with their agent kind to an authorized picker. It omits program
arguments, environment values, generic commands and session history.
Callers must check read and write access before returning these choices.
Starting a program still checks its configured name and directory.

The launch list can customize the picker per program. For example, a
`programs` entry can supply these options alongside its executable.

```json
{
  "agent": "codex",
  "argv": ["/opt/bin/codex"],
  "models": [
    {"id": "team/writer", "label": "Writer", "efforts": ["low", "high"],
     "provider": "team", "profile": "studio-1", "access": "portable_key"},
    {"id": "local-small", "provider": "local", "access": "local"}
  ],
  "efforts": ["low"],
  "commands": [{"name": "/plan"}, {"name": "/status"}],
  "skills": [{"name": "$audit", "description": "Check the project"}]
}
```

Each explicit list replaces the corresponding defaults. An empty list
disables those suggestions. The top-level `efforts` applies to the default
model. If absent, it is the intersection of the listed models’ levels.
Explicitly selected models have their own lists. A machine can map a
public model ID to a harness-specific alias with `argument` on a model.
Configure each program's provider endpoint and protocol on the computer.
The host must confirm that the selected provider actually serves that model
through the configured harness. Set `"plan": false` to hide the plan mode
choice or `"attachments": false` to disable staging images for that program.

By default, the catalog reads public shortcut metadata from the configured
user and project skill directories and Claude command files. It skips links
and non-invocable skills. Codex uses `$name` and Claude uses `/name`.
The picker helps compose a prompt. The CLI interprets the resulting text.

### Choosing a provider

`catalog` starts no process and sends no prompt. Each model includes its
public `provider`, opaque `profile` when configured, `id`, `label`, `efforts`,
`source`, supported `access`, `availability`, optional `reason`, stable
`binding` and short-lived `selection`. Two providers can both list
`team/writer`.

| Availability | Picker behavior |
| --- | --- |
| `ready` | Send the chosen `id` as `options.model` together with its `options.selection`. |
| `fixed` | Keep the machine's pinned argument private. Selecting this row preserves it. |
| `sign_in_required` | Ask for a separately authorized connection on this computer. |
| `incompatible` | Explain why this combination is unavailable. |
| `unverified` | Wait for confirmation from the computer. |

Each selection expires after five minutes. On a refresh, match the
`binding` on the same computer and use the new `selection` for a launch.
Ask for a new choice if the binding has changed. This SHA-256 identifier
covers the public model and program settings, project and host authorization
revision. It excludes credentials and private arguments. The host must
issue a new, independent revision on a configuration or account change.
Only the same authorized writer scope can see the original `Session.choice`
for an explicitly selected route on reconnect. Its launch-time selection
can have expired.

A launch checks the computer,
listed program, canonical project, current model, access revision, effort,
mode and writer permission again. A different profile, registration or
grant requires a fresh catalog. The browser cannot supply a credential,
endpoint, argument or environment override. A refused launch creates no
session. A provider rejecting a sent turn produces a terminal failure.
Dispatch never retries a prompt on another route.

When `ChatCatalog.requires_model` is false, omitting both `model` and
`selection` keeps the ordinary harness default. Programs with a required
profile or portable or delegated access require a selection.
Claude uses its plan permission mode. Codex uses `/plan` on
its first prompt. A saved selection resumes only when the same route and
grant still match. The computer then issues a fresh selection.

### Resuming agents after a host restart

With `"remember_agents": true` in the program list, Dispatch records the
native session ID and running state once the agent has launched. The host
calls `restore_local_agents()` after taking exclusive ownership of the
session directory. A group host calls `restore_agents()` on a writable
Dispatch instance after authorization. Profile-backed sessions wait for
that authorization. Both calls use the same checks as an explicit resume.

Only running Codex and Claude sessions with a known native ID qualify.
Restoring keeps the original Dispatch ID and project. It launches no new
turn and replays no input. Stopped agents, older records without a running
marker and failed starts require manual resume. Shells and saved history
without an explicit continuation are excluded. An adopted session requires
its original owner's current grant. Set `"restart_agents": false` to keep
manual resume only.

With `remember_agents` off, ordinary launches and `send` retain no resume
handle. Explicit `assign` and `adopt` retain a manual-only owner handle in
`dispatch-conversations/continuations` when the native ID becomes known.
These handles never authorize an automatic restart or a prompt retry.

### Discovery and host checks

The machine may set `provider`, `profile` and `access` on a program and
override them on an explicit model. An explicit `models` list takes
precedence, including `[]`. Otherwise `model_catalog` can name an absolute
machine-managed file holding one of these public refresh results.

| Harness | Public file shape | Source |
| --- | --- | --- |
| Codex | `{"data":[{"id":"team/writer","displayName":"Writer","supportedReasoningEfforts":[{"reasoningEffort":"high"}]}]}` | [App-server model/list](https://developers.openai.com/codex/app-server/#list-models-modellist), hidden entries excluded |
| Claude Code | `{"models":[{"value":"sonnet","displayName":"Sonnet","supportedEffortLevels":["medium","high"]}]}` | Public models from stream-JSON initialize or [supportedModels](https://code.claude.com/docs/en/agent-sdk/typescript) |

Have the trusted host refresh the public file outside Dispatch. Keep it
under 4 MiB and refresh it within 15 minutes. Limit the list to 64 visible
models. Invalid, missing or expired configured metadata returns
`discovery`. Absence of a configured source permits the Codex cache in
the configured home for up to 24 hours, then an expired cache needs refresh.
When no source is present, client-version hints are available. Hints alone
cannot establish access. A valid empty list succeeds. Denial returns
`refused` and a timed-out check returns `discovery-timeout`. Catalog
lookup has a three-second deadline.

Bind `with_provider_access` on each authenticated Dispatch mount. Its
read-only callback receives the exact program, harness, canonical project,
provider, profile, public model ID and access method. Check the active
caller, group, registration, use grant, expiration and model support.
Keep callbacks local and bounded. Return `ProviderStatus` with
`availability` and an opaque `revision` scoped to the authorized group and
grant. Change it when any decision or account changes. Another mount can
submit input only after confirming the same live authorization.

For an approved portable key or delegated grant, bind `with_provider_env`
to a trusted credential manager. It must check the same authority before
returning exactly one supported binding for launch. Dispatch strips
credential-like environment entries on profiled launches. The private
Codex app-server gets the binding and the terminal client gets no key.
The Claude plugin validator runs under a fresh home. The host alone
controls provisioning, provider revocation and cleanup of existing
processes. Catalog and launch never initiate a credential transfer.

| Harness or adapter | Access method | Supported evidence and verification boundary |
| --- | --- | --- |
| Codex 0.178.0 with OpenAI | `sign_in` | Verify the native account with [account/read](https://developers.openai.com/codex/app-server/) using `refreshToken: false` and confirm model access. Sign in separately on another computer. |
| Claude Code 2.1.347 with Anthropic | `sign_in` | Verify [claude auth status](https://code.claude.com/docs/en/cli-reference) locally and confirm model access. A Claude login stays with Claude. |
| Configured Codex gateway | `portable_key` or `delegated` | Verify the configured [provider env_key](https://developers.openai.com/codex/config-advanced/) such as `OPENAI_API_KEY`. The allowlist also accepts `CODEX_API_KEY` for an explicitly verified adapter. [Documented noninteractive support](https://developers.openai.com/codex/noninteractive/) alone cannot establish interactive support. |
| Configured Claude gateway | `portable_key` or `delegated` | [Claude environment settings](https://code.claude.com/docs/en/env-vars) support `ANTHROPIC_API_KEY` and bearer binding `ANTHROPIC_AUTH_TOKEN`. Verify any first-use approval on the interactive client. |
| Explicit local model | `local` | The owner confirms a compatible credential-free model in the machine list. Check its harness and model locally. |
| Unknown adapter | `unsupported` | Keep the route unavailable until independently verified. |

Only authorize a binding when the issuer and account policy permit that
specific use. Never copy an interactive login or device credential.
The isolated tests in `tests/providers.rs` use synthetic markers and
separate stand-in processes. A simulated provider checks which harness,
model, effort and prompt actually arrived. These checks do not certify
a real account, a right to export a key or a live cross-provider pairing.

### Structured input

`send` accepts one prompt of up to 1 MiB, including newlines and tabs,
or an interrupt for the current turn. A PTY serializes bracketed paste
and Enter across writers. Screenless Claude receives one stream-JSON
message per prompt. An interrupt sends Escape or the native interrupt
request and leaves the session open. `stop` ends the entire session.
Check `user.message` and the turn outcome for delivery. Commands such
as `/status` or `/goal` may only open a terminal panel.

### Structured messages

Each item has `session`, `offset` (starting at 1), `time` (Unix milliseconds),
`agent`, optional `turn`, `actor` and `item` identifiers and a tagged
`response`. Save an offset after applying its
item. Omitting `after` or supplying zero starts at the beginning. Each reader
advances independently. A reader behind the 512 KiB per-session budget gets
a `gap` at the last lost offset, followed by the retained suffix. Oversized
items and collector failures also produce gaps. Ended sessions replay to EOF.
Plain terminals have an empty structured event stream.

For recent history, call `messages` with the session's exact `started`
timestamp. Each page contains 1–30 typed items when available. Use
`previous` as the next exclusive `before` offset. The oldest retained
page sets `truncated` if events were evicted from the 2 MiB history.
Start `events` with the first page's `cursor` to follow live updates.
The page and stream use identical response types and source IDs. Both
stay subject to the enclosing terminal-read policy. Provider grants
separately control launching and mutating a profiled session.

| Family | Response tags |
| --- | --- |
| Lifecycle | `session.started`, `run.ended`, `turn.started`, `turn.parked`, `turn.terminal` |
| Conversation | `user.message`, `text.delta`, `thinking.delta`, `message` |
| Work | `tool.call`, `tool.result`, `tokens` |
| Human input | `input.requested`, `input.resolved`, `input.rerouted`, `input.outcome_unknown` |
| Delegation | `subagent.started`, `subagent.progress`, `subagent.ended`, `task.started`, `task.ended` |
| Extension | `native` with a name and public JSON data |
| Codex | `codex.plan`, `codex.diff`, `codex.goal` |
| Claude | `claude.status`, `claude.rate_limit`, `claude.compact` |
| Stream loss | `gap` |

The first six rows cover the 22 shared harness kinds. A final message or
tool snapshot replaces matching deltas. Use source IDs to distinguish
concurrent actors and turns. `thinking.delta` carries a published plan,
a summary or an empty activity marker. Private reasoning and control
requests stay with the agent. Render extension data as untrusted text.

For Claude, Dispatch makes a session UUID, copies the bundled mod into a temporary
launch directory and checks that copy with the configured CLI's `plugin validate`
under a temporary home. It passes the validated mod via `--plugin-dir`. Its HTTP receiver uses a
private Unix socket and a per-launch bearer secret. The mod copies composer
submissions, streamed response chunks, tool outcomes and turn boundaries. A
public response of unfamiliar shape can travel as `native`. A Claude engine chunk
contains an opaque reference whose contents the mod cannot read. The mod takes
selected fields from hooks that also receive model inputs. A missed heartbeat
appears as a gap while the screen remains available.

If validation fails or Dispatch cannot prepare the mod, an ordinary launch
can use newline-delimited `stream-json` on stdin and stdout. A profiled
interactive launch fails closed. A machine whose Claude installation blocks
mods can list a program with `"screen": false` to select this mode at launch.
Once an interactive session is running, missing check-ins leave the person in
that session. To switch, start the configured screenless program. It accepts
`send` on the same process across turns. Raw `write` and `type` split on lines.

For Codex, the TUI joins a session-specific app-server on a Unix socket in a
0700 directory. The observer retries until the thread has a persisted message.
It catches up from thread history and follows live notifications. History holds
item snapshots, so a late observer cannot reconstruct the original spacing or
every earlier delta. Ambiguous overlap or an observer disconnect appears as a
gap. Keyboard input and approval decisions stay in the TUI. In the 0.173.0
schema, `requiredHumanApproval` allows pending requests to be replayed to a
compatible client. Notification opt-outs apply only to notifications. Dispatch
omits the approval capability and ignores every inbound request ID. Approval
delivery to the TUI still depends on the experimental server's routing.

### Existing conversations on a computer

In App2, open History. Reading prior conversations starts no process.
The local index suppresses native copies of running or remembered sessions
on the same profile. Each remaining row has an opaque `reference`,
`resumable` and a reason when continuation is unavailable.

Only an explicit `adopt` by a writer continues one of these references.
Dispatch reopens the indexed file, checks its ownership, identity, activity
and profile, and resolves the original project against the current launch
list. The configured environment must select the profile explicitly. The
route must identify one compatible unprofiled program. Archived copies,
ambiguous routes, unfinished logs and files over 128 MiB stay readable.
The request never supplies a native ID, path or command.

Dispatch joins a matching managed process or passes the original native
ID to the harness resume command. It does not attach to arbitrary external
terminals. An external harness that ignores file locks may still be open
after a completed turn. Finish work there before continuing. A successful
continuation preserves published user and assistant text as local turns.
The imported session and its live output remain private to that owner and
registration, including through the older terminal methods.

On Unix, `history` scans the selected profile's Codex sessions and archives
and Claude Code project logs. Supply `CODEX_HOME` or `CLAUDE_CONFIG_DIR` in
the machine's launch environment to choose a profile. An explicit `HOME`
uses its own default harness directories before the service environment.
The reader checks ownership, file type, links and permissions. It uses
only published user and assistant text. The index holds local file
identities. App2 receives a temporary reference, title, project name,
harness, last activity and archive status. No session filename is accepted
as input. The reference expires when the host restarts or the file changes
identity.

Omit `after` to refresh, then use the returned `next` with the same filter.
Each list request considers up to 60 candidates for 1–30 results. A scan
examines up to 50,000 entries per harness. Missing profiles are empty.
`unavailable` identifies inaccessible sources. `truncated` warns about
partial coverage. Use the returned `previous` to page through
`conversation`. Each read inspects a bounded window of the file. The
offsets refer to that saved file and are independent of live events.

The local stdio owner and Locus machine-key listener can use these reads.
Other mounts default to disabled. App2 issues a separate signed history
decision to the owner of both the group and registered computer. An
explicit history grant plus terminal read permits browsing without input.
Existing owner-writers keep access until a history policy is set. Locus
rechecks the private route and live grant on each call. Continuing, assigning,
submitting and replicating also require terminal write.

## Run it

It listens on loopback only, and only over mutually pinned TLS: a plain
WebSocket (`--ws`) is refused, because one on loopback is open to every
program on the machine and to any web page its browser loads, and this one
starts programs and types into them. With no flags it is served over stdin
and stdout, to the process that started it.

```sh
cargo build
target/debug/plexus-dispatch key ~/.plexus/keys/dispatch.key        # makes a key (0600) if absent; prints its principal
target/debug/plexus-dispatch key ~/.plexus/keys/me.key           # the caller's
PLEXUS_DISPATCH_CONFIG=/path/to/dispatch.json target/debug/plexus-dispatch --wss 127.0.0.1:4617 --key-file ~/.plexus/keys/dispatch.key --allow-key key:…me…
```

With both keys pinned, use Axon to connect.

```sh
A="-P 4617 --key-file ~/.plexus/keys/me.key --server-key key:…dispatch…"
axon $A dispatch start --kind claude --cwd ~/project
axon $A -j dispatch watch --id 1 > watch.jsonl              # a frame a line, as it comes
axon $A dispatch screen --id 1                              # the screen now, as text among its fields
printf 'Reply with the single word: hello' > p; axon $A dispatch type --id 1 --input @p
printf '\r' > enter; axon $A dispatch type --id 1 --input @enter
axon $A dispatch type --id 1 --input -                      # type from stdin as it is read
axon $A dispatch resize --id 1 --cols 80 --rows 24
axon $A dispatch stop --id 1
cargo run --example replay -- watch.jsonl                # draw a saved watch as a renderer would
```

Use `send` for chat prompts. When using raw terminal input, send text
and Enter separately so the agent can distinguish Enter from a paste.

### First run of each agent

Each agent asks its own first-run questions in the terminal, and someone has
to answer them by typing (onboarding has to say so):

- **Claude Code** in a folder it has not seen asks whether to trust it, with
  *No, exit* selected: Down (`\x1b[B`), then Enter. After its first answer it
  may offer to "Teach auto mode about your environment": Down, Enter is *Not
  now*.
- **Codex** in a git repository it has not seen asks whether to trust the
  folder, *Trust and continue* selected: Enter. In a folder that is not a
  repository it asked nothing.

Both remember the answer, so the question comes once per folder.

## How it is built

- **The terminal is a PTY held in this process** (`portable-pty`), its
  output read on a thread of its own and drawn into a terminal model
  (`vt100`), so "what is on the screen now" is
  answered from memory, at once, with nothing outside to ask. It sits behind
  a small trait (`terminal::Terminal`, `terminal::Backend`: start, snapshot,
  watch, write, resize, stop), so a multiplexer could be put behind it.
  Whether what ships should instead be a multiplexer (tmux or zellij: a
  session that outlives this process, and a person who can attach to it on
  the laptop) is undecided; this one was chosen for the first build because
  it needs nothing installed, owns its process group, and gives the screen
  model and the byte stream from one place with no ordering gap between them.
- A snapshot and its offset are taken under the lock that draws the
  screen and appends output. Each reader follows the shared anonymous
  temporary file with its own offset. Ended sessions remain readable
  until the service exits. The file grows with the PTY output. An
  in-memory index records each output position and resize.
- **Queries are answered here.** An agent's interface asks its terminal
  where the cursor is, what it is, how large it is and what its colours are,
  and some wait for the answer before they draw. Nobody is at this terminal,
  so the model answers each from the screen as it stands at that byte
  (`terminal/queries.rs`). A renderer that answers queries itself (xterm.js
  does) must not send its answers as typing, or the program reads two.

## Tests

```sh
cargo test --locked
node --test tests/claude_mod.test.mjs
```

The integration tests copy a stand-in into a temporary launch directory
and exercise the native activation over Plexus. They check launch
restrictions, actual child arguments and environment, streamed input
during a downgrade, separate live and replay cursors, resize, process
group cleanup and query replies.

The Locus host shares the same Dispatch sessions between the owner’s
terminal and the paired browser. See the sibling [plexus-relay README](../plexus-relay/README.md).

Part of Plexus. This Linux backend uses `/proc` for process-group cleanup
and directory descriptors.

MIT.
