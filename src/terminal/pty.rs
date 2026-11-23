//! A pseudo-terminal held by this process, and the screen read from it.
//!
//! Three threads per session, none of them the activation's: one reads the
//! program's output, draws it into the model, answers the queries in it and
//! hands it to every watcher; one writes what is typed; one waits for the
//! program to end. The activation's thread only takes a lock to read the
//! screen or to add a watcher.

use std::io::{self, Read, Write};
use std::sync::{Arc, Mutex, MutexGuard, mpsc as std_mpsc};
use std::time::Duration;

use futures::channel::{mpsc, oneshot};
use portable_pty::{CommandBuilder, MasterPty, PtySize, native_pty_system};

use super::queries::Scanner;
use super::{Backend, Event, Events, Size, Snapshot, Spec, Status, Terminal};

/// How many events a watcher may have waiting before it is cut off and
/// has to start over from a fresh snapshot.
const BACKLOG: usize = 4096;
/// How long a program has, after the hang-up and the terminate signal, before
/// it is killed.
const GRACE: Duration = Duration::from_secs(3);
/// How long the output still read after the program ends may take.
const DRAIN: Duration = Duration::from_millis(500);
/// Lines kept above the screen. Not sent yet: the snapshot is the screen.
const SCROLLBACK: usize = 1000;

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
    watchers: Vec<mpsc::Sender<Event>>,
    status: Status,
    /// What writes to the program; gone once it has ended.
    writer: Option<std_mpsc::Sender<Vec<u8>>>,
    master: Option<Box<dyn MasterPty + Send>>,
    stopped: Vec<oneshot::Sender<Status>>,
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

impl State {
    fn send(&mut self, event: Event) {
        // A watcher that is gone, or so far behind that its backlog is full,
        // is dropped; the second starts over from a snapshot.
        self.watchers.retain_mut(|w| w.try_send(event.clone()).is_ok());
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
        let pair = native_pty_system().openpty(pty_size(spec.size)).map_err(failed)?;
        let mut cmd = CommandBuilder::from_argv(spec.argv.iter().map(Into::into).collect());
        cmd.cwd(&spec.cwd);
        for key in &spec.env_remove {
            cmd.env_remove(key);
        }
        for (key, value) in &spec.env {
            cmd.env(key, value);
        }
        let mut child = pair.slave.spawn_command(cmd).map_err(failed)?;
        // The program holds the only other end now; when it and everything
        // it started have closed it, reading ends.
        drop(pair.slave);
        let pid = child.process_id();
        let mut reader = pair.master.try_clone_reader().map_err(failed)?;
        let mut writer = pair.master.take_writer().map_err(failed)?;
        let (typed, keys) = std_mpsc::channel::<Vec<u8>>();
        let shared = Arc::new(Shared {
            pid,
            state: Mutex::new(State {
                parser: vt100::Parser::new(spec.size.rows, spec.size.cols, SCROLLBACK),
                scanner: Scanner::default(),
                watchers: Vec::new(),
                status: Status::Running,
                writer: Some(typed),
                master: Some(pair.master),
                stopped: Vec::new(),
            }),
        });

        std::thread::Builder::new().name("locus-write".into()).spawn(move || {
            for bytes in keys {
                if writer.write_all(&bytes).and_then(|()| writer.flush()).is_err() {
                    break;
                }
            }
        })?;

        let (drained, drain) = std_mpsc::channel::<()>();
        let reading = shared.clone();
        std::thread::Builder::new().name("locus-read".into()).spawn(move || {
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                let n = match reader.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                let bytes = &buf[..n];
                let mut state = reading.lock();
                let state = &mut *state;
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
                state.send(Event::Output(bytes.to_vec()));
            }
            let _ = drained.send(());
        })?;

        let waiting = shared.clone();
        std::thread::Builder::new().name("locus-wait".into()).spawn(move || {
            let status = match child.wait() {
                Ok(s) => match s.signal() {
                    Some(signal) => Status::Ended { code: None, signal: Some(signal.to_owned()) },
                    None => Status::Ended { code: Some(s.exit_code() as i32), signal: None },
                },
                Err(_) => Status::Ended { code: None, signal: None },
            };
            // What it wrote last is drawn before it is said to have ended.
            let _ = drain.recv_timeout(DRAIN);
            let stopped = {
                let mut state = waiting.lock();
                state.status = status.clone();
                state.send(Event::Ended(status.clone()));
                state.watchers.clear();
                state.writer = None;
                state.master = None;
                std::mem::take(&mut state.stopped)
            };
            // Whatever it started and left behind in its group or session
            // goes with it.
            if let Some(pid) = pid {
                end_all(pid, libc::SIGHUP);
                std::thread::sleep(Duration::from_millis(200));
                end_all(pid, libc::SIGKILL);
            }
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

    fn snapshot(&self) -> Snapshot {
        self.shared.lock().snapshot()
    }

    fn watch(&self) -> (Snapshot, Events) {
        let mut state = self.shared.lock();
        let (mut tx, rx) = mpsc::channel(BACKLOG);
        match &state.status {
            Status::Running => state.watchers.push(tx),
            ended => {
                let _ = tx.try_send(Event::Ended(ended.clone()));
            }
        }
        (state.snapshot(), rx)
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
        state.send(Event::Resized(size));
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
            let _ = std::thread::Builder::new().name("locus-stop".into()).spawn(move || {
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
