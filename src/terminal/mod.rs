//! A terminal a program runs in, behind a trait small enough that a
//! multiplexer (tmux, zellij) could be put behind it later.
//!
//! The one built here is [`pty::Pty`]: a pseudo-terminal held by this
//! process, its output read on a thread and fed to a terminal model
//! (`vt100`), so "what is on the screen now" is answered without asking
//! anything outside.

#[cfg(unix)]
pub mod pty;
#[cfg(windows)]
pub mod pty {
    use super::*;
    #[derive(Default)]
    pub struct Pty;
    impl Backend for Pty {
        fn start(&self, _: Spec) -> io::Result<Box<dyn Terminal>> {
            Err(io::Error::new(io::ErrorKind::Unsupported, "Native Windows terminal unavailable"))
        }
    }
}
mod queries;
pub use queries::DisplayFilter;

use std::io;
use std::path::PathBuf;

use futures::channel::oneshot;
use futures::stream::BoxStream;

/// Columns and rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Size {
    pub cols: u16,
    pub rows: u16,
}

/// What to start, where, and in how large a terminal.
#[derive(Clone)]
pub struct Spec {
    /// The program and its arguments, as argv: no shell reads them.
    pub argv: Vec<String>,
    pub cwd: PathBuf,
    /// Explicit environment from the machine's configuration.
    pub env: std::collections::BTreeMap<String, String>,
    pub size: Size,
}

impl std::fmt::Debug for Spec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Spec").field("size", &self.size).finish_non_exhaustive()
    }
}

/// How a program ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Status {
    Running,
    Ended { code: Option<i32>, signal: Option<String> },
}

/// The screen as it is: enough for a renderer that starts empty to draw it.
#[derive(Clone, Debug)]
pub struct Snapshot {
    pub offset: u64,
    pub size: Size,
    /// Zero-based.
    pub cursor: (u16, u16),
    pub cursor_hidden: bool,
    /// The program has switched to the alternate screen.
    pub alternate: bool,
    pub title: String,
    /// Escape sequences that draw this screen into a fresh terminal of the
    /// same size: contents with their attributes, input modes, title,
    /// cursor.
    pub ansi: Vec<u8>,
    /// The visible rows as plain text, a line each, trailing blanks cut.
    pub text: String,
}

/// What a terminal says after a snapshot, in order.
#[derive(Clone, Debug)]
pub enum Event {
    /// Bytes as the program wrote them.
    Output(Vec<u8>),
    Resized(Size),
    /// The program ended; nothing follows.
    Ended(Status),
    Failed(String),
}

/// Events from an independent reader of the session log.
pub type Events = BoxStream<'static, Event>;

/// A program in a terminal.
pub trait Terminal: Send + Sync {
    /// The program's process id, which is also its process group and
    /// session: it was started as a session leader.
    fn pid(&self) -> Option<u32>;
    fn size(&self) -> Size;
    fn status(&self) -> Status;
    /// Register cleanup to run once the program has ended and its output has drained.
    fn on_exit(&self, done: Box<dyn FnOnce() + Send>);
    fn snapshot(&self) -> Snapshot;
    /// The screen now and every event after it, with nothing lost between.
    fn watch(&self, after: Option<u64>) -> (Option<Snapshot>, Events);
    /// Send bytes to the program, as typed.
    fn write(&self, bytes: Vec<u8>) -> io::Result<()>;
    /// Screenless adapters use framed messages and their own turn controls.
    fn agent_input(&self, _: crate::dispatch::AgentInput) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
    /// Only a framed adapter holding this exact request can accept a reply.
    fn answer(&self, _: &str, _: &str) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
    fn resize(&self, size: Size) -> io::Result<()>;
    /// End the program and everything in its process group and session,
    /// and free the terminal. Answers once it has ended.
    fn stop(&self) -> oneshot::Receiver<Status>;
}

/// What starts terminals.
pub trait Backend: Send + Sync {
    fn start(&self, spec: Spec) -> io::Result<Box<dyn Terminal>>;
}
