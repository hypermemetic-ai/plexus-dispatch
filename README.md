# Plexus Agent Terminal

A locus controls services on a computer. This service manages Codex and Claude terminals. Existing clients continue to use the `locus.*` RPC routes.

A coding agent (Claude Code or Codex) started in a virtual terminal on this
machine, its screen watched and typed into by a caller over Plexus. One
activation, `locus`, written with `#[plexus::activation]` and served with one
line of `main`.

It rewrites, on the fresh Plexus stack, the part of the older Locus
(`../../plexus-zelij`: workspaces over the old Plexus RPC, zellij and tmux
behind a `TerminalBackend` trait) that an agent needs: a named session in a
terminal, its screen, its input. Tabs, panes, layouts, the compositor and
recording are not carried over.

## The activation

| method | parameters | answers |
|---|---|---|
| `start` | `kind` (machine-listed program name), `cwd` (machine-listed folder), `name?`, `cols?` (120), `rows?` (40) | `session` |
| `sessions` | | every `session`, running or ended, oldest first |
| `screen` | `id` | `snapshot`: the screen now (an ended session's last one) |
| `watch` | `id`, `after?` | the screen now or events after an offset, then live output, resizes and exit |
| `events` | `id`, `after?` | replay structured items after the offset and follow until the session ends |
| `write` | `id`, `keys` (bytes) | number of bytes accepted |
| `type` | `id`, and bytes streamed in (`Input<Bytes>`) | how many bytes went in, when the input ends |
| `resize` | `id`, `cols`, `rows` | `session` |
| `stop` | `id` | `session`, once it has ended |

- **session**: `id`, `name`, `kind`, `cwd`, `started` (ms since the epoch),
  `cols`, `rows`, `alive`, `exit-code` or `signal` once ended, `pid` (also
  its process group and session), optional structured `agent`, and `screen`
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

The standalone binary reads this file at startup from `LOCUS_CONFIG`.
An absent file or empty list disables launches. Both folder names are
resolved by the machine and must match exactly. The child starts in the
checked directory held open through spawn. Its initial environment is
`SHELL=/bin/sh` plus the file's explicit values, including any override
of `SHELL`. The integrated local relay supplies this same configuration
through its own startup path.

### Launch choices

`Locus::launch_choices()` supplies project folders and structured program
names with their agent kind to an authorized picker. It omits program
arguments, environment values, generic commands and session history.
Callers must check read and write access before returning these choices.
Starting a program still checks its configured name and directory.

### Structured messages

Each item has `session`, `offset` (starting at 1), `time` (Unix milliseconds),
`agent`, `kind`, and `data` (native JSON). Save an offset after applying its
item. Omitting `after` or supplying zero starts at the beginning. Each reader
advances independently. A reader behind the 512 KiB per-session budget gets
a `gap` at the last lost offset, followed by the retained suffix. Oversized
items and collector failures also produce gaps. Ended sessions replay to EOF.
The older array form still starts a plain terminal with an empty event stream.

For Claude, the agent terminal makes a session UUID, copies the bundled mod into a temporary
launch directory and checks that copy with the configured CLI's `plugin validate`
under a temporary home. It passes the validated mod via `--plugin-dir`. Its HTTP receiver uses a
private Unix socket and a per-launch bearer secret. The mod copies composer
submissions, streamed response chunks, tool outcomes and turn boundaries. A
response chunk of unfamiliar shape travels as `unknown`. A Claude engine chunk
contains an opaque reference whose contents the mod cannot read. The mod takes
selected fields from hooks that also receive model inputs. A missed heartbeat
appears as a gap while the screen remains available.

If validation fails or the agent terminal cannot prepare the mod, it starts Claude using newline-delimited
`stream-json` on stdin and stdout. A machine whose Claude installation blocks
mods can list a program with `"screen": false` to select this mode at launch.
Once an interactive session is running, missing check-ins leave the person in
that session. To switch, start the configured screenless program. It accepts
each submitted line through `write` or `type` on the same process across turns.

For Codex, the TUI joins a session-specific app-server on a Unix socket in a
0700 directory. The observer retries until the thread has a persisted message.
It catches up from thread history and follows live notifications. History holds
item snapshots, so a late observer cannot reconstruct the original spacing or
every earlier delta. Ambiguous overlap or an observer disconnect appears as a
gap. Keyboard input and approval decisions stay in the TUI. In the 0.173.0
schema, `requiredHumanApproval` allows pending requests to be replayed to a
compatible client. Notification opt-outs apply only to notifications. The agent terminal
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
target/debug/agent-terminal key ~/.plexus/keys/locus.key        # makes a key (0600) if absent; prints its principal
target/debug/agent-terminal key ~/.plexus/keys/me.key           # the caller's
AGENT_TERMINAL_CONFIG=/path/to/locus.json target/debug/agent-terminal --wss 127.0.0.1:4617 --key-file ~/.plexus/keys/locus.key --allow-key key:…me…
```

With axon (`../axon`), pinned both ways:

```sh
A="-P 4617 --key-file ~/.plexus/keys/me.key --server-key key:…locus…"
axon $A locus start --kind claude --cwd ~/project
axon $A -j locus watch --id 1 > watch.jsonl              # a frame a line, as it comes
axon $A locus screen --id 1                              # the screen now, as text among its fields
printf 'Reply with the single word: hello' > p; axon $A locus type --id 1 --input @p
printf '\r' > enter; axon $A locus type --id 1 --input @enter
axon $A locus type --id 1 --input -                      # type from stdin as it is read
axon $A locus resize --id 1 --cols 80 --rows 24
axon $A locus stop --id 1
cargo run --example replay -- watch.jsonl                # draw a saved watch as a renderer would
```

Text and Enter are best sent apart: sent in one write, an agent's interface
may take the Enter as part of a paste.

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
  (`vt100`, as the old Locus used), so "what is on the screen now" is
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
cargo test --locked --test shell
cargo test --locked --lib terminal::queries::tests
```

The integration tests copy a stand-in into a temporary launch directory
and exercise the native activation over Plexus. They check launch
restrictions, actual child arguments and environment, streamed input
during a downgrade, separate live and replay cursors, resize, process
group cleanup and query replies.

The relay's sealed browser channel and the owner's terminal share this
activation on the machine. See the sibling [simple-relay README](../simple-relay/README.md).

Part of Plexus. This Linux backend uses `/proc` for process-group cleanup
and directory descriptors.

MIT.
