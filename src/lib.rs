//! Locus: a coding agent started in a virtual terminal on this machine, its
//! screen watched and typed into by a caller over Plexus.

pub mod terminal;

use std::cell::{Cell, RefCell};
use std::path::PathBuf;
use std::sync::Arc;

use terminal::{Backend, Event, Events, Size, Spec, Status, Terminal};

/// The program each kind of agent runs, as argv, and what its environment
/// gets. The defaults are `claude` and `codex` from `PATH`.
#[derive(Clone, Debug)]
pub struct Programs {
    pub claude: Vec<String>,
    pub codex: Vec<String>,
    pub env: Vec<(String, String)>,
}

impl Default for Programs {
    fn default() -> Programs {
        Programs {
            claude: vec!["claude".into()],
            codex: vec!["codex".into()],
            env: vec![("TERM".into(), "xterm-256color".into()), ("COLORTERM".into(), "truecolor".into())],
        }
    }
}

/// Taken out of an agent's environment: what says it is already inside
/// another agent or another multiplexer, when locus itself was started
/// from one, and that agent's own session credentials.
const NOT_INHERITED: &[&str] = &[
    "AI_AGENT",
    "CLAUDECODE",
    "CLAUDE_PID",
    "CLAUDE_EFFORT",
    "CLAUDE_CODE_ENTRYPOINT",
    "CLAUDE_CODE_EXECPATH",
    "CLAUDE_CODE_SSE_PORT",
    "CLAUDE_CODE_CHILD_SESSION",
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_CODE_SESSION_ATTENDED",
    "CLAUDE_CODE_MESSAGING_SOCKET",
    "CLAUDE_CODE_MESSAGING_TOKEN",
    "CODEX_SANDBOX",
    "CODEX_SANDBOX_NETWORK_DISABLED",
    "TMUX",
    "TMUX_PANE",
    "ZELLIJ",
    "ZELLIJ_SESSION_NAME",
    "ZELLIJ_PANE_ID",
    "STY",
];

const DEFAULT_SIZE: Size = Size { cols: 120, rows: 40 };

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

/// Agents in virtual terminals on this machine: start one, list them, watch
/// a terminal, type into it, resize it, end it.
#[plexus::activation(injections(input))]
pub mod locus {
    use super::*;
    use futures::{Stream, StreamExt};
    use plexus::{Bytes, Input};

    /// Which agent a session runs.
    pub enum Kind {
        /// Claude Code: the `claude` command line.
        Claude,
        /// The Codex command line: `codex`.
        Codex,
    }

    /// A session: one agent in one terminal.
    pub struct Session {
        pub id: String,
        pub name: Option<String>,
        pub kind: Kind,
        /// The directory it was started in.
        pub cwd: String,
        /// When it started, in milliseconds since the Unix epoch.
        pub started: u64,
        pub cols: u16,
        pub rows: u16,
        /// Still running. An ended session's last screen stays readable.
        pub alive: bool,
        /// How it ended: its exit code, or the signal that ended it.
        pub exit_code: Option<i32>,
        pub signal: Option<String>,
        /// Its process id, which is also its process group and session.
        pub pid: Option<u32>,
    }

    /// The screen as it is now: enough for a renderer that starts empty to
    /// draw it.
    pub struct Snapshot {
        pub cols: u16,
        pub rows: u16,
        /// Zero-based.
        pub cursor_row: u16,
        pub cursor_col: u16,
        pub cursor_hidden: bool,
        /// The program has switched to the alternate screen.
        pub alternate: bool,
        pub title: String,
        /// Escape sequences that draw this screen, with its colours,
        /// attributes, input modes, title and cursor, into a fresh terminal
        /// of this size: an xterm-style renderer writes them as they are.
        pub ansi: Bytes,
        /// The visible rows as plain text, a line each.
        pub text: String,
    }

    /// What a watch gives: the screen first, then what follows, in order.
    pub enum Frame {
        /// The screen as it is now. The first item; sent again, to start
        /// over from, if the watcher fell too far behind.
        Screen(Snapshot),
        /// Bytes as the program wrote them, to be written to the renderer
        /// as they are.
        Output(Bytes),
        /// The terminal is now this size.
        Resized { cols: u16, rows: u16 },
        /// The program ended. Nothing follows.
        Ended { exit_code: Option<i32>, signal: Option<String> },
        /// No session has this id. Nothing follows.
        Missing(String),
    }

    pub enum LocusError {
        /// No session has this id.
        NotFound(String),
        /// The session has ended: it takes no more input and no resize.
        Ended(String),
        /// The directory is not an absolute path to a directory that exists.
        NoDirectory(String),
        /// Columns from 10 to 1000, rows from 2 to 500.
        BadSize(String),
        /// The program could not be started, or the terminal refused.
        Failed(String),
    }

    pub struct Locus {
        backend: Box<dyn Backend>,
        programs: Programs,
        sessions: RefCell<Vec<Held>>,
        next: Cell<u64>,
    }

    impl Default for Locus {
        fn default() -> Locus {
            Locus::new(Box::new(terminal::pty::Pty), Programs::default())
        }
    }

    impl Locus {
        /// Terminals from `backend`, each kind running its program from
        /// `programs`.
        pub fn new(backend: Box<dyn Backend>, programs: Programs) -> Locus {
            Locus { backend, programs, sessions: RefCell::new(Vec::new()), next: Cell::new(1) }
        }

        fn term(&self, id: &str) -> Result<Arc<dyn Terminal>, LocusError> {
            self.sessions.borrow().iter().find(|h| h.id == id).map(|h| h.term.clone()).ok_or_else(|| LocusError::NotFound(id.to_owned()))
        }

        fn session(&self, id: &str) -> Result<Session, LocusError> {
            self.sessions.borrow().iter().find(|h| h.id == id).map(describe).ok_or_else(|| LocusError::NotFound(id.to_owned()))
        }

        /// Start an agent in a new terminal in `cwd`; answers its session.
        /// The terminal is `cols` by `rows`, 120 by 40 unless said.
        pub fn start(&self, kind: Kind, cwd: String, name: Option<String>, cols: Option<u16>, rows: Option<u16>) -> Result<Session, LocusError> {
            let size = size(cols.unwrap_or(DEFAULT_SIZE.cols), rows.unwrap_or(DEFAULT_SIZE.rows))?;
            let dir = PathBuf::from(&cwd);
            if !dir.is_absolute() || !dir.is_dir() {
                return Err(LocusError::NoDirectory(cwd));
            }
            let argv = match kind {
                Kind::Claude => self.programs.claude.clone(),
                Kind::Codex => self.programs.codex.clone(),
            };
            let spec = Spec {
                argv,
                cwd: dir,
                env: self.programs.env.clone(),
                env_remove: NOT_INHERITED.iter().map(|s| s.to_string()).collect(),
                size,
            };
            let term = self.backend.start(spec).map_err(|e| LocusError::Failed(e.to_string()))?;
            let n = self.next.get();
            self.next.set(n + 1);
            let held = Held { id: n.to_string(), name, kind, cwd, started: now_ms(), term: Arc::from(term) };
            let session = describe(&held);
            self.sessions.borrow_mut().push(held);
            Ok(session)
        }

        /// Every session, running or ended, oldest first.
        pub fn sessions(&self) -> Vec<Session> {
            self.sessions.borrow().iter().map(describe).collect()
        }

        /// A session's screen as it is now; an ended session's last screen.
        pub fn screen(&self, id: String) -> Result<Snapshot, LocusError> {
            Ok(screen(self.term(&id)?.snapshot()))
        }

        /// Watch a session's terminal: the screen now, then what follows.
        /// The first item is the screen as it is; then the program's output
        /// as it is written, each resize, and its end. Two watchers each
        /// get all of it; one leaving does not touch the other.
        pub fn watch(&self, id: String) -> impl Stream<Item = Frame> {
            let start = match self.term(&id) {
                Ok(term) => Watching::Joining(term),
                Err(_) => Watching::Missing(id),
            };
            futures::stream::unfold(start, |w| async move {
                match w {
                    Watching::Done => None,
                    Watching::Missing(id) => Some((Frame::Missing(id), Watching::Done)),
                    Watching::Joining(term) => {
                        let (snapshot, events) = term.watch();
                        Some((Frame::Screen(screen(snapshot)), Watching::Following(term, events)))
                    }
                    Watching::Following(term, mut events) => match events.next().await {
                        Some(Event::Output(bytes)) => Some((Frame::Output(bytes), Watching::Following(term, events))),
                        Some(Event::Resized(s)) => Some((Frame::Resized { cols: s.cols, rows: s.rows }, Watching::Following(term, events))),
                        Some(Event::Ended(status)) => Some((ended(status), Watching::Done)),
                        // Cut off: it ended, or this watcher fell behind and
                        // starts over from the screen.
                        None => match term.status() {
                            Status::Running => {
                                let (snapshot, events) = term.watch();
                                Some((Frame::Screen(screen(snapshot)), Watching::Following(term, events)))
                            }
                            status => Some((ended(status), Watching::Done)),
                        },
                    },
                }
            })
        }

        /// Type into a session: the bytes streamed in, as they come.
        /// Control keys included (Enter is `\r`, Ctrl-C `\x03`, Down
        /// `\x1b[B`). Answers how many bytes went in, once the input ends.
        pub async fn type_(&self, id: String, keys: Input<Bytes>) -> Result<u64, LocusError> {
            let term = self.term(&id)?;
            let mut keys = keys;
            let mut sent = 0u64;
            while let Some(chunk) = keys.next().await {
                let chunk = chunk.map_err(|f| LocusError::Failed(f.message))?;
                sent += chunk.len() as u64;
                term.write(chunk).map_err(|_| LocusError::Ended(id.clone()))?;
            }
            Ok(sent)
        }

        /// Resize a session's terminal to `cols` by `rows`.
        /// The program is told, and every watcher gets the new size.
        pub fn resize(&self, id: String, cols: u16, rows: u16) -> Result<Session, LocusError> {
            let size = size(cols, rows)?;
            self.term(&id)?.resize(size).map_err(|_| LocusError::Ended(id.clone()))?;
            self.session(&id)
        }

        /// End a session, its whole process group, and free its terminal.
        /// Everything in its process group and session is hung up on and
        /// told to end, and killed after three seconds if it has not.
        /// Answers once it has ended; its last screen stays readable.
        pub async fn stop(&self, id: String) -> Result<Session, LocusError> {
            let term = self.term(&id)?;
            let _ = term.stop().await;
            self.session(&id)
        }
    }
}

use crate::locus::{Frame, Kind, LocusError, Session, Snapshot};

struct Held {
    id: String,
    name: Option<String>,
    kind: Kind,
    cwd: String,
    started: u64,
    term: Arc<dyn Terminal>,
}


enum Watching {
    Missing(String),
    Joining(Arc<dyn Terminal>),
    Following(Arc<dyn Terminal>, Events),
    Done,
}

fn size(cols: u16, rows: u16) -> Result<Size, LocusError> {
    if !(10..=1000).contains(&cols) || !(2..=500).contains(&rows) {
        return Err(LocusError::BadSize(format!("{cols}x{rows}")));
    }
    Ok(Size { cols, rows })
}

fn ended(status: Status) -> Frame {
    match status {
        Status::Ended { code, signal } => Frame::Ended { exit_code: code, signal },
        Status::Running => Frame::Ended { exit_code: None, signal: None },
    }
}

fn screen(s: terminal::Snapshot) -> Snapshot {
    Snapshot {
        cols: s.size.cols,
        rows: s.size.rows,
        cursor_row: s.cursor.0,
        cursor_col: s.cursor.1,
        cursor_hidden: s.cursor_hidden,
        alternate: s.alternate,
        title: s.title,
        ansi: s.ansi,
        text: s.text,
    }
}

fn describe(h: &Held) -> Session {
    let size = h.term.size();
    let (alive, exit_code, signal) = match h.term.status() {
        Status::Running => (true, None, None),
        Status::Ended { code, signal } => (false, code, signal),
    };
    Session {
        id: h.id.clone(),
        name: h.name.clone(),
        kind: h.kind,
        cwd: h.cwd.clone(),
        started: h.started,
        cols: size.cols,
        rows: size.rows,
        alive,
        exit_code,
        signal,
        pid: h.term.pid(),
    }
}
