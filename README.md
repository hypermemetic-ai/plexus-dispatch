# Plexus Dispatch

`plexus-dispatch` starts Claude Code or Codex on this computer, manages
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
| `catalog` | `kind`, `cwd` | models, efforts, modes and commands visible to a writer |
| `start` | `kind` (listed program), `cwd` (listed folder), `name?`, `cols?` (120), `rows?` (40), `options?` | `session` |
| `sessions` | | every `session`, running or ended, oldest first |
| `screen` | `id` | `snapshot`: the screen now (an ended session's last one) |
| `watch` | `id`, `after?` | the screen now or events after an offset, then live output, resizes and exit |
| `events` | `id`, `after?` | replay structured items after the offset and follow until the session ends |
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
  "models": [{"id": "gpt-5.5", "label": "GPT-5.5", "efforts": ["low", "high"]}],
  "efforts": ["low"],
  "commands": [{"name": "/plan"}, {"name": "/status"}],
  "skills": [{"name": "$audit", "description": "Check the project"}]
}
```

Each explicit list replaces the corresponding defaults. An empty list
disables those suggestions. The top-level `efforts` applies to the default
model. If absent, it is the intersection of the listed models’ levels.
Explicitly selected models have their own lists. Without `models` the
picker uses the Codex model cache where available and otherwise built-in
provider choices. The provider account determines actual model access.
Fixed program arguments take precedence. Set `"plan": false` to hide
the plan mode choice. The catalog itself starts no processes.

By default, the catalog reads public shortcut metadata from the configured
user and project skill directories and Claude command files. It skips links
and non-invocable skills. Codex uses `$name` and Claude uses `/name`.
The picker helps compose a prompt. The CLI interprets the resulting text.

`start` checks the model, effort and mode again, then adds approved arguments
without a shell. An omitted option leaves the program default in place.
Claude uses its plan permission mode. Codex uses `/plan` on its first prompt.
A saved session resumes with its original launch choices.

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

If validation fails or Dispatch cannot prepare the mod, it starts Claude using newline-delimited
`stream-json` on stdin and stdout. A machine whose Claude installation blocks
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
terminal and the paired browser. See the sibling [simple-relay README](../simple-relay/README.md).

Part of Plexus. This Linux backend uses `/proc` for process-group cleanup
and directory descriptors.

MIT.
