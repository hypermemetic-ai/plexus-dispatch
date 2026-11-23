//! A terminal a program runs in, behind a trait small enough that a
//! multiplexer (tmux, zellij) could be put behind it later.
//!
//! The one built here is [`pty::Pty`]: a pseudo-terminal held by this
//! process, its output read on a thread and fed to a terminal model
//! (`vt100`), so "what is on the screen now" is answered without asking
//! anything outside.

pub mod pty;
mod queries;

use std::io;
use std::path::PathBuf;

use futures::channel::{mpsc, oneshot};

/// Columns and rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Size {
    pub cols: u16,
    pub rows: u16,
}

/// What to start, where, and in how large a terminal.
#[derive(Clone, Debug)]
pub struct Spec {
    /// The program and its arguments, as argv: no shell reads them.
    pub argv: Vec<String>,
    pub cwd: PathBuf,
    /// Set in the program's environment, over what this process has.
    pub env: Vec<(String, String)>,
    /// Taken out of the program's environment.
    pub env_remove: Vec<String>,
    pub size: Size,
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
}

/// A watcher's events. It ends after [`Event::Ended`]; it also ends, without
/// one, when the watcher fell too far behind, and then a new
/// [`Terminal::watch`] gives a fresh snapshot to start over from.
pub type Events = mpsc::Receiver<Event>;

/// A program in a terminal.
pub trait Terminal: Send + Sync {
    /// The program's process id, which is also its process group and
    /// session: it was started as a session leader.
    fn pid(&self) -> Option<u32>;
    fn size(&self) -> Size;
    fn status(&self) -> Status;
    fn snapshot(&self) -> Snapshot;
    /// The screen now and every event after it, with nothing lost between.
    fn watch(&self) -> (Snapshot, Events);
    /// Send bytes to the program, as typed.
    fn write(&self, bytes: Vec<u8>) -> io::Result<()>;
    fn resize(&self, size: Size) -> io::Result<()>;
    /// End the program and everything in its process group and session,
    /// and free the terminal. Answers once it has ended.
    fn stop(&self) -> oneshot::Receiver<Status>;
}

/// What starts terminals.
pub trait Backend: Send + Sync {
    fn start(&self, spec: Spec) -> io::Result<Box<dyn Terminal>>;
}
