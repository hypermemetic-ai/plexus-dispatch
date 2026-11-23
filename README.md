# locus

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
| `start` | `kind` (`claude` \| `codex`), `cwd` (absolute, existing), `name?`, `cols?` (120), `rows?` (40) | `session` |
| `sessions` | | every `session`, running or ended, oldest first |
| `screen` | `id` | `snapshot`: the screen now (an ended session's last one) |
| `watch` | `id` | a stream of `frame`: `screen` first, then `output`, `resized`, `ended` |
| `type` | `id`, and bytes streamed in (`Input<Bytes>`) | how many bytes went in, when the input ends |
| `resize` | `id`, `cols`, `rows` | `session` |
| `stop` | `id` | `session`, once it has ended |

- **session**: `id`, `name`, `kind`, `cwd`, `started` (ms since the epoch),
  `cols`, `rows`, `alive`, `exit-code` or `signal` once ended, `pid` (also
  its process group and session).
- **snapshot**: `cols`, `rows`, `cursor-row`, `cursor-col` (zero-based),
  `cursor-hidden`, `alternate` (on the alternate screen), `title`, `ansi`
  (bytes: escape sequences that draw the screen, colours, attributes, input
  modes, title and cursor included, into an empty terminal of that size; an
  xterm-style renderer writes them as they are) and `text` (the rows as plain
  text).
- **frame**: `screen` (a snapshot; the first item, and again if the watcher
  fell more than 4096 frames behind and starts over), `output` (bytes as the
  program wrote them), `resized {cols, rows}`, `ended {exit-code, signal}`
  (the last item), `missing` (no such session; the only item).
- **errors**: `not-found`, `ended` (no more input or resize), `no-directory`,
  `bad-size` (cols 10–1000, rows 2–500), `failed`. A kind it does not know is
  refused before anything runs (`invalid-params`, naming `claude` and
  `codex`).

A session that exits on its own is `ended` in its watches and in `sessions`,
and its last screen stays readable. `stop` hangs up on the program and sends
it `SIGTERM`, with everything in its process group and in its session (a
shell puts each job in a group of its own); what is left after three seconds
is killed. When the program ends, by `stop` or by itself, whatever it left in
its group or session is ended too, and the terminal is freed.

## Run it

It listens on loopback only, and only over mutually pinned TLS: a plain
WebSocket (`--ws`) is refused, because one on loopback is open to every
program on the machine and to any web page its browser loads, and this one
starts programs and types into them. With no flags it is served over stdin
and stdout, to the process that started it.

```sh
cargo build
target/debug/locus key ~/.plexus/keys/locus.key        # makes a key (0600) if absent; prints its principal
target/debug/locus key ~/.plexus/keys/me.key           # the caller's
target/debug/locus --wss 127.0.0.1:4617 --key-file ~/.plexus/keys/locus.key --allow-key key:…me…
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
- **A late watcher misses nothing**: the snapshot is taken and the watcher
  added under the same lock the reading thread draws under, so the first
  output a watcher gets is the first after its snapshot.
- **Queries are answered here.** An agent's interface asks its terminal
  where the cursor is, what it is, how large it is and what its colours are,
  and some wait for the answer before they draw. Nobody is at this terminal,
  so the model answers each from the screen as it stands at that byte
  (`terminal/queries.rs`). A renderer that answers queries itself (xterm.js
  does) must not send its answers as typing, or the program reads two.
- **The agent's environment** is this process's, with `TERM=xterm-256color`
  and `COLORTERM=truecolor`, less what says it is already inside another
  agent or multiplexer (when locus is started from a Claude Code session,
  Claude Code otherwise turns its transcripts off and inherits that
  session's messaging credentials).
- Methods run on the activation's own thread (a `LocalPool`, no tokio), so
  everything that blocks (reading, writing, waiting for the program) is on
  threads of its own; the activation only takes a lock.

## Tests

```sh
cargo test     # the activation over an in-memory connection, /bin/sh standing in for the agent
```

Start, list and refuse; type a command and see its output; a late watcher's
first item is the screen with that output, drawn from its `ansi` into an
empty terminal; two watchers, one leaving; resize, seen by the watcher and by
`stty size`; stop, with two background jobs in groups of their own, leaves
nothing in the session; a shell that exits on its own is reported with its
code and its last screen stays readable; a cursor-position query is
answered.

## Open

Not built: menger reaching this activation, and menger's page drawing the
terminal. What that needs:

- **A way across the laptop's outbound connection.** Today the laptop
  attaches to menger's `agent` activation with `agent attach`, a duplex
  stream of ACP JSON-RPC envelopes (`Input<AcpMessage> -> Stream<AcpMessage>`,
  each a `json` string up to 1 MiB, validated as JSON-RPC 2.0). Terminal
  frames are not ACP messages, and instructions (start, type, resize, stop)
  are calls the page makes, not messages the agent sends. Either the relay
  carries a second kind of item beside ACP (a terminal frame, an
  instruction, each tagged with a session), or the laptop offers this
  activation itself to menger over the same connection, and menger mounts
  it as a held child (`Remote`) at a place under the person, so the page
  calls `locus.watch` and `locus.type` through menger as it would any
  activation. The second keeps one shape for every call and lets credit and
  cancel cross each hop as they do now; it needs the laptop's connection to
  serve calls in the other direction, which the ACP rendezvous does not.
- **Who may call.** Only the person the laptop is attached as: menger checks
  that before a call is passed on, and the laptop admits only menger's key
  (as `--allow-key` does here). A caller's identity crossing the hop is
  `Remote::wss_for_caller` and `trust_forwarder` in `../plexus`.
- **Frames on a page.** `output` is raw bytes; a page writes them to
  xterm.js as they are, and `screen.ansi` into a fresh one first. Bytes are
  base64 in JSON today; a WebSocket can carry them raw. The watch sends every
  byte; a page that is slow is cut off at 4096 frames and starts over from a
  new snapshot, which is the right shape for a browser tab that sleeps.
  Scrollback is kept (1000 lines) but not sent: a snapshot is the screen.
- **Keys from a page.** xterm.js's `onData` is what to send to `type`, minus
  its answers to terminal queries (this side answers those). A page's
  `type` is one long call with input streamed in, not one call a key.
- **The ACP chat and the terminal.** The same agent can be run under ACP
  (`claude-agent-acp`) or in a terminal, not both at once: they are two
  programs. Seeing one session two ways would need the agent to offer both.
- **Sessions outlive nothing.** They are held in this process; restarting it
  ends them all. A multiplexer backend would keep them.
- **Size.** Each terminal has one size. Two pages of different sizes
  watching one session need a rule (the last to resize wins, today).

Part of Plexus, built from scratch. Its sibling crates are expected beside
it: `../plexus`, `../plexus-macros`, `../plexus-proto`.

MIT.
