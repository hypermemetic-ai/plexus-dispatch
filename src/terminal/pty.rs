//! A pseudo-terminal held by this process, and the screen read from it.
//!
//! Three threads per session, none of them the activation's: one reads the
//! program's output, draws it into the model, answers the queries in it and
//! appends it to the shared log; one writes what is typed; one waits for the
//! program to end. The activation's thread only takes a lock to read the
//! screen or to add a watcher.

use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, BorrowedFd};
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex, MutexGuard, mpsc as std_mpsc};
use std::time::Duration;

use futures::channel::oneshot;
use futures::StreamExt;
use tokio::sync::watch;
use portable_pty::{CommandBuilder, MasterPty, PtySize, native_pty_system};

use super::queries::Scanner;
use super::{Backend, Event, Events, Size, Snapshot, Spec, Status, Terminal};

/// How long a program has, after the hang-up and the terminate signal, before
/// it is killed.
const GRACE: Duration = Duration::from_secs(3);
/// How long the output still read after the program ends may take.
const DRAIN: Duration = Duration::from_millis(500);
/// Lines kept above the screen as the session log is drawn.
const SCROLLBACK: usize = 1000;
const RECORD_BYTES: usize = 64 * 1024;

fn reader(master: &dyn MasterPty) -> io::Result<File> {
    let fd = master.as_raw_fd().ok_or_else(|| failed("missing PTY descriptor"))?;
    // Give the reader ownership of its duplicate, including while stop/exit
    // removes the master from the shared session.
    Ok(File::from(unsafe { BorrowedFd::borrow_raw(fd) }.try_clone_to_owned()?))
}

// A PTY may split one write into reads of about 4 KiB. Block for the
// first byte only, then drain what is readable into this same log record.
fn read_record(reader: &mut File, buf: &mut [u8]) -> io::Result<usize> {
    let mut n = reader.read(buf)?;
    let mut fd = libc::pollfd { fd: reader.as_raw_fd(), events: libc::POLLIN, revents: 0 };
    while n > 0 && n < buf.len() {
        if unsafe { libc::poll(&mut fd, 1, 0) } != 1 || fd.revents & libc::POLLIN == 0 {
            break;
        }
        match reader.read(&mut buf[n..]) {
            Ok(0) | Err(_) => break,
            Ok(more) => n += more,
        }
    }
    Ok(n)
}

/// Starts programs in pseudo-terminals of this process.
#[derive(Default)]
pub struct Pty;

impl Backend for Pty {
    fn start(&self, spec: Spec) -> io::Result<Box<dyn Terminal>> {
        Ok(Box::new(Session::start(spec)?))
    }
}

struct State {
    parser: vt100::Parser,
    scanner: Scanner,
    log: Log,
    status: Status,
    /// What writes to the program; gone once it has ended.
    writer: Option<std_mpsc::Sender<Vec<u8>>>,
    master: Option<Box<dyn MasterPty + Send>>,
    stopped: Vec<oneshot::Sender<Status>>,
    on_exit: Vec<Box<dyn FnOnce() + Send>>,
}

struct Shared {
    state: Mutex<State>,
    pid: Option<u32>,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Store output once. Readers keep an event offset without queuing copies of
/// the terminal output or holding up the PTY. The anonymous file lives as
/// long as this session does (ended sessions are kept by the registry).
enum Record {
    Output { at: u64, len: usize },
    Resized(Size),
}

struct Log {
    file: File,
    length: u64,
    records: Vec<Record>,
    error: Option<String>,
    changed: watch::Sender<()>,
}

impl Log {
    fn output(&mut self, bytes: &[u8]) {
        if self.error.is_some() {
            return;
        }
        match self.file.write_all(bytes) {
            Ok(()) => {
                self.records.push(Record::Output { at: self.length, len: bytes.len() });
                self.length += bytes.len() as u64;
            }
            Err(e) => self.error = Some(e.to_string()),
        }
        self.changed.send_replace(());
    }
}

impl State {
    fn attach(&mut self) -> Snapshot {
        let mut snapshot = self.snapshot();
        if snapshot.alternate { return snapshot; }
        // The parser is the rendered view of the same ordered output log.
        // Send at most one previous page and 16K cells. Sending rendered
        // rows avoids replaying partial escapes, queries and old OSCs.
        let Size { rows, cols } = snapshot.size;
        self.parser.set_scrollback(usize::from(rows).min(16_384 / usize::from(cols)));
        let past = self.parser.screen();
        let count = past.scrollback();
        if count != 0 {
            let mut ansi = Vec::new();
            for (i, row) in past.rows_formatted(0, cols).take(count).enumerate() {
                if i == 0 || !past.row_wrapped(i as u16 - 1) {
                    write!(ansi, "\x1b[{};1H", i + 1).unwrap();
                }
                ansi.extend_from_slice(b"\x1b[0m");
                ansi.extend(row);
            }
            write!(ansi, "\x1b[{rows};1H").unwrap();
            for _ in 0..count { ansi.extend_from_slice(b"\r\n"); }
            ansi.append(&mut snapshot.ansi);
            snapshot.ansi = ansi;
        }
        self.parser.set_scrollback(0);
        snapshot
    }

    fn event(&self, offset: u64) -> Option<Event> {
        if offset > self.log.records.len() as u64 {
            return Some(Event::Failed("offset is past the end of the terminal log".into()));
        }
        match self.log.records.get(offset as usize) {
            Some(Record::Output { at, len }) => {
                let mut bytes = vec![0; *len];
                Some(match self.log.file.read_exact_at(&mut bytes, *at) {
                    Ok(()) => Event::Output(bytes),
                    Err(e) => Event::Failed(e.to_string()),
                })
            }
            Some(Record::Resized(size)) => Some(Event::Resized(*size)),
            None => match &self.log.error {
                Some(error) => Some(Event::Failed(error.clone())),
                None if self.status == Status::Running => None,
                None => Some(Event::Ended(self.status.clone())),
            },
        }
    }

    fn snapshot(&self) -> Snapshot {
        let screen = self.parser.screen();
        let (rows, cols) = screen.size();
        let mut ansi = Vec::new();
        if screen.alternate_screen() {
            ansi.extend_from_slice(b"\x1b[?1049h");
        }
        ansi.extend(screen.state_formatted());
        ansi.extend(screen.cursor_state_formatted());
        ansi.extend(screen.attributes_formatted());
        let text = screen
            .rows(0, cols)
            .map(|row| row.trim_end().to_owned())
            .collect::<Vec<_>>()
            .join("\n");
        Snapshot {
            offset: self.log.records.len() as u64,
            size: Size { cols, rows },
            cursor: screen.cursor_position(),
            cursor_hidden: screen.hide_cursor(),
            alternate: screen.alternate_screen(),
            title: screen.title().to_owned(),
            ansi,
            text: text.trim_end_matches('\n').to_owned(),
        }
    }
}

/// One program in one pseudo-terminal.
pub struct Session {
    shared: Arc<Shared>,
}

fn pty_size(size: Size) -> PtySize {
    PtySize { rows: size.rows, cols: size.cols, pixel_width: 0, pixel_height: 0 }
}

impl Session {
    pub fn start(spec: Spec) -> io::Result<Session> {
        let log = Log { file: tempfile::tempfile()?, records: Vec::new(), length: 0, error: None, changed: watch::channel(()).0 };
        let pair = native_pty_system().openpty(pty_size(spec.size)).map_err(failed)?;
        let mut cmd = CommandBuilder::from_argv(spec.argv.iter().map(Into::into).collect());
        cmd.cwd(&spec.cwd);
        cmd.env_clear();
        cmd.env("SHELL", "/bin/sh");
        for (key, value) in &spec.env {
            cmd.env(key, value);
        }
        let mut child = pair.slave.spawn_command(cmd).map_err(failed)?;
        // The program holds the only other end now; when it and everything
        // it started have closed it, reading ends.
        drop(pair.slave);
        let pid = child.process_id();
        let mut reader = reader(&*pair.master)?;
        let mut writer = pair.master.take_writer().map_err(failed)?;
        let (typed, keys) = std_mpsc::channel::<Vec<u8>>();
        let shared = Arc::new(Shared {
            pid,
            state: Mutex::new(State {
                parser: vt100::Parser::new(spec.size.rows, spec.size.cols, SCROLLBACK),
                scanner: Scanner::default(),
                log,
                status: Status::Running,
                writer: Some(typed),
                master: Some(pair.master),
                stopped: Vec::new(),
                on_exit: Vec::new(),
            }),
        });

        std::thread::Builder::new().name("dispatch-write".into()).spawn(move || {
            for bytes in keys {
                if writer.write_all(&bytes).and_then(|()| writer.flush()).is_err() {
                    break;
                }
            }
        })?;

        let (drained, drain) = std_mpsc::channel::<()>();
        let reading = shared.clone();
        std::thread::Builder::new().name("dispatch-read".into()).spawn(move || {
            let mut buf = vec![0u8; RECORD_BYTES];
            loop {
                let n = match read_record(&mut reader, &mut buf) {
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                let bytes = &buf[..n];
                let mut state = reading.lock();
                let state = &mut *state;
                if state.status != Status::Running {
                    break;
                }
                // Draw up to each query, then answer it from that screen.
                let mut from = 0;
                for (end, query) in state.scanner.scan(bytes) {
                    state.parser.process(&bytes[from..end]);
                    from = end;
                    if let Some(w) = &state.writer {
                        let _ = w.send(query.answer(state.parser.screen()));
                    }
                }
                state.parser.process(&bytes[from..]);
                state.log.output(bytes);
            }
            let _ = drained.send(());
        })?;

        let waiting = shared.clone();
        std::thread::Builder::new().name("dispatch-wait".into()).spawn(move || {
            let status = match child.wait() {
                Ok(s) => match s.signal() {
                    Some(signal) => Status::Ended { code: None, signal: Some(signal.to_owned()) },
                    None => Status::Ended { code: Some(s.exit_code() as i32), signal: None },
                },
                Err(_) => Status::Ended { code: None, signal: None },
            };
            // What it wrote last is drawn before it is said to have ended.
            let _ = drain.recv_timeout(DRAIN);
            let (stopped, on_exit) = {
                let mut state = waiting.lock();
                state.status = status.clone();
                state.log.changed.send_replace(());
                state.writer = None;
                state.master = None;
                (std::mem::take(&mut state.stopped), std::mem::take(&mut state.on_exit))
            };
            // Whatever it started and left behind in its group or session
            // goes with it.
            if let Some(pid) = pid {
                end_all(pid, libc::SIGHUP);
                std::thread::sleep(Duration::from_millis(200));
                end_all(pid, libc::SIGKILL);
            }
            for done in on_exit { done(); }
            for s in stopped {
                let _ = s.send(status.clone());
            }
        })?;

        Ok(Session { shared })
    }
}

impl Terminal for Session {
    fn pid(&self) -> Option<u32> {
        self.shared.pid
    }

    fn size(&self) -> Size {
        let (rows, cols) = self.shared.lock().parser.screen().size();
        Size { cols, rows }
    }

    fn status(&self) -> Status {
        self.shared.lock().status.clone()
    }

    fn on_exit(&self, done: Box<dyn FnOnce() + Send>) {
        let mut state = self.shared.lock();
        if state.status == Status::Running {
            state.on_exit.push(done);
        } else {
            drop(state);
            done();
        }
    }

    fn snapshot(&self) -> Snapshot {
        self.shared.lock().snapshot()
    }

    fn watch(&self, after: Option<u64>) -> (Option<Snapshot>, Events) {
        let mut state = self.shared.lock();
        let first = after.is_none().then(|| state.attach());
        let offset = after.unwrap_or(state.log.records.len() as u64);
        let changed = state.log.changed.subscribe();
        let shared = self.shared.clone();
        let events = futures::stream::unfold(Some((shared, offset, changed)), |reader| async move {
            let (shared, offset, mut changed) = reader?;
            loop {
                let event = shared.lock().event(offset);
                if let Some(event) = event {
                    let next = matches!(event, Event::Output(_) | Event::Resized(_)).then_some((shared, offset + 1, changed));
                    return Some((event, next));
                }
                changed.changed().await.ok()?;
            }
        });
        (first, events.boxed())
    }

    fn write(&self, bytes: Vec<u8>) -> io::Result<()> {
        match &self.shared.lock().writer {
            Some(w) => w.send(bytes).map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe)),
            None => Err(io::Error::from(io::ErrorKind::BrokenPipe)),
        }
    }

    fn resize(&self, size: Size) -> io::Result<()> {
        let mut state = self.shared.lock();
        let Some(master) = &state.master else {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe));
        };
        master.resize(pty_size(size)).map_err(failed)?;
        state.parser.set_size(size.rows, size.cols);
        if state.log.error.is_none() {
            state.log.records.push(Record::Resized(size));
        }
        state.log.changed.send_replace(());
        Ok(())
    }

    fn stop(&self) -> oneshot::Receiver<Status> {
        let (tx, rx) = oneshot::channel();
        {
            let mut state = self.shared.lock();
            if let Status::Ended { .. } = state.status {
                let _ = tx.send(state.status.clone());
                return rx;
            }
            state.stopped.push(tx);
        }
        if let Some(pid) = self.shared.pid {
            // As a terminal closing would: hang up, and ask it to end.
            end_all(pid, libc::SIGHUP);
            end_all(pid, libc::SIGTERM);
            let shared = self.shared.clone();
            let _ = std::thread::Builder::new().name("dispatch-stop".into()).spawn(move || {
                let deadline = std::time::Instant::now() + GRACE;
                while std::time::Instant::now() < deadline {
                    if !matches!(shared.lock().status, Status::Running) {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
                end_all(pid, libc::SIGKILL);
            });
        }
        rx
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if let (Some(pid), Status::Running) = (self.shared.pid, self.shared.lock().status.clone()) {
            end_all(pid, libc::SIGKILL);
        }
    }
}

/// Signal the program's process group and every process in its session:
/// a shell with job control puts each job in a group of its own, but they
/// all stay in the session the program leads.
pub fn end_all(leader: u32, signal: libc::c_int) {
    let leader = leader as libc::pid_t;
    unsafe {
        libc::kill(-leader, signal);
    }
    for pid in in_session(leader as u32) {
        unsafe {
            libc::kill(pid as libc::pid_t, signal);
        }
    }
}

/// Every process whose session or process group is `leader`'s, by /proc.
pub fn in_session(leader: u32) -> Vec<u32> {
    let Ok(dir) = std::fs::read_dir("/proc") else { return Vec::new() };
    dir.filter_map(|e| {
        let pid: u32 = e.ok()?.file_name().to_str()?.parse().ok()?;
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        // After the command's closing parenthesis: state ppid pgrp session.
        let rest = &stat[stat.rfind(')')? + 2..];
        let mut fields = rest.split(' ');
        let state = fields.next()?;
        let (_ppid, pgrp, session) = (fields.next()?, fields.next()?, fields.next()?);
        let ours = pgrp.parse() == Ok(leader) || session.parse() == Ok(leader);
        // A zombie is already gone; it waits only to be reaped.
        (ours && state != "Z").then_some(pid)
    })
    .collect()
}

/// portable-pty's errors are `anyhow::Error`; only their text is kept.
fn failed(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readable_redraw_is_one_record_and_lone_byte_needs_no_followup() {
        let pair = native_pty_system().openpty(PtySize::default()).unwrap();
        let mut input = reader(&*pair.master).unwrap();
        let mut slave = File::options().write(true).open(pair.master.tty_name().unwrap()).unwrap();
        let mut redraw = b"\x1b[2J\x1b[H".to_vec();
        for row in 1..=40 {
            write!(redraw, "\x1b[{row};1H{}", "x".repeat(120)).unwrap();
        }
        slave.write_all(&redraw).unwrap();
        let (tx, rx) = std_mpsc::channel();
        let read = std::thread::spawn(move || {
            let mut buffer = vec![0; RECORD_BYTES];
            for _ in 0..2 {
                let n = read_record(&mut input, &mut buffer).unwrap();
                tx.send(buffer[..n].to_vec()).unwrap();
            }
        });
        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), redraw);
        slave.write_all(b"x").unwrap();
        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), b"x");
        read.join().unwrap();
    }
}
