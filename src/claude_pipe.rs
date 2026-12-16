//! Structured prompts preserve whitespace. Terminal input is line-oriented.
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, mpsc};

use futures::{StreamExt, channel::oneshot};
use serde_json::{Value, json};

use crate::events::{EventLog, claude::ClaudeEvents};
use crate::dispatch::AgentInput;
use crate::jsonl::Adapter;
use crate::terminal::{Event, Events, Size, Snapshot, Spec, Status, Terminal, pty::end_all};

const MAX_LINE: usize = 1024 * 1024;

enum Input {
    Keys(Vec<u8>),
    Action(AgentInput),
    Frame(Value),
}

struct State {
    status: Status,
    input: Option<mpsc::SyncSender<Input>>,
    on_exit: Vec<Box<dyn FnOnce() + Send>>,
}
struct Pipe {
    pid: u32,
    size: Size,
    state: Arc<Mutex<State>>,
    adapter: Option<Arc<Adapter>>,
}

// Also reaps on a failure to start any of the I/O threads.
struct Running(Child);
impl Drop for Running {
    fn drop(&mut self) {
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            end_all(self.0.id(), libc::SIGKILL);
            let _ = self.0.wait();
        }
    }
}

pub(crate) fn headless(spec: Spec, log: Arc<EventLog>) -> io::Result<Box<dyn Terminal>> {
    launch(spec, log, None)
}

pub(crate) fn launch(spec: Spec, log: Arc<EventLog>, adapter: Option<Arc<Adapter>>) -> io::Result<Box<dyn Terminal>> {
    let (flag,id) = match log.resume_id() {
        Some(id) => ("--resume",id.to_owned()),
        None => ("--session-id",super::session_id()?),
    };
    log.protect(&spec);
    let mut cmd = Command::new(&spec.argv[0]);
    cmd.args(&spec.argv[1..]);
    if adapter.is_none() {
        cmd.args([flag, &id, "--print", "--verbose",
            "--input-format", "stream-json", "--output-format", "stream-json", "--include-partial-messages"]);
    }
    cmd.env_clear().envs(spec.env).current_dir(spec.cwd)
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null());
    // Every descendant of this session goes away with the session.
    unsafe { cmd.pre_exec(|| if libc::setsid() == -1 { Err(io::Error::last_os_error()) } else { Ok(()) }); }
    let mut running = Running(cmd.spawn()?);
    if adapter.is_none() { log.remember(&id); }
    let pid = running.0.id();
    let stdin = running.0.stdin.take().unwrap();
    let stdout = running.0.stdout.take().unwrap();
    let (input, rx) = mpsc::sync_channel(16);
    let state = Arc::new(Mutex::new(State { status: Status::Running, input: Some(input), on_exit: vec![] }));
    let events = Arc::new(Mutex::new(ClaudeEvents::new(&id)));
    let sending = events.clone();
    let writing = log.clone();
    let output = adapter.clone();
    let input = adapter.clone();
    std::thread::Builder::new().name("dispatch-agent-input".into())
        .spawn(move || {
            if write_lines(stdin, rx, &writing, &sending, input.as_deref()).is_err() {
                writing.gap("Agent input could not be delivered", None);
            }
        })?;
    let reader = std::thread::Builder::new().name("dispatch-agent-output".into())
        .spawn(move || {
            if read_lines(BufReader::new(stdout), &log, &events, output.as_deref()).is_err() {
                log.gap("Agent stream read failed; items may be missing", None);
            }
        })?;
    let waiting = state.clone();
    std::thread::Builder::new().name("dispatch-claude-wait".into()).spawn(move || {
        let exit = running.0.wait().ok();
        end_all(pid, libc::SIGKILL);
        let _ = reader.join();
        let callbacks = {
            let mut state = waiting.lock().unwrap();
            state.status = Status::Ended { code: exit.and_then(|s| s.code()), signal: exit.and_then(|s| s.signal()).map(|s| s.to_string()) };
            state.input.take();
            std::mem::take(&mut state.on_exit)
        };
        for done in callbacks { done(); }
    })?;
    Ok(Box::new(Pipe { pid, size: spec.size, state, adapter }))
}

fn write_message(stdin: &mut impl Write, events: &Mutex<ClaudeEvents>, log: &EventLog, prompt: &str) -> io::Result<()> {
    let item = json!({"type":"user","message":{"role":"user","content":[{"type":"text","text":prompt}]}});
    serde_json::to_writer(&mut *stdin, &item)?;
    // Reserve the turn before Claude can see the line terminator.
    // Never hold the collector mutex while writing to the pipe.
    events.lock().unwrap().submit(log, prompt);
    stdin.write_all(b"\n")?;
    stdin.flush()
}

fn write_lines(
    mut stdin: impl Write,
    rx: mpsc::Receiver<Input>,
    log: &EventLog,
    events: &Mutex<ClaudeEvents>,
    adapter: Option<&Adapter>,
) -> io::Result<()> {
    let mut line = Vec::new();
    let mut cr = false;
    let mut overflow = false;
    for input in rx {
        let bytes = match input {
            Input::Frame(frame) => {
                if adapter.is_some_and(|a| a.current(&frame)) {
                    serde_json::to_writer(&mut stdin, &frame)?;
                    stdin.write_all(b"\n")?;
                    stdin.flush()?;
                }
                continue;
            }
            Input::Keys(bytes) => bytes,
            Input::Action(AgentInput::Prompt(prompt)) => {
                write_message(&mut stdin, events, log, &prompt)?;
                continue;
            }
            Input::Action(AgentInput::Interrupt) => {
                let item = json!({"type":"control_request","request_id":super::session_id()?,
                    "request":{"subtype":"interrupt"}});
                serde_json::to_writer(&mut stdin, &item)?;
                stdin.write_all(b"\n")?;
                stdin.flush()?;
                continue;
            }
        };
        for b in bytes {
            if b == b'\n' && cr { cr = false; continue }
            cr = b == b'\r';
            match b {
                b'\r' | b'\n' => {
                    if overflow {
                        log.gap("input line exceeds 1 MiB", Some(1));
                    } else if !line.is_empty() {
                        let prompt = String::from_utf8_lossy(&line);
                        write_message(&mut stdin, events, log, &prompt)?;
                    }
                    line.clear();
                    overflow = false;
                }
                3 => { line.clear(); overflow = false; }
                8 | 127 => { line.pop(); }
                _ if line.len() < MAX_LINE => line.push(b),
                _ => overflow = true,
            }
        }
    }
    Ok(())
}

fn read_lines(mut reader: impl BufRead, log: &EventLog, events: &Mutex<ClaudeEvents>, adapter: Option<&Adapter>) -> io::Result<()> {
    let mut line = Vec::new();
    let mut overflow = false;
    loop {
        let buf = reader.fill_buf()?;
        let eof = buf.is_empty();
        let end = buf.iter().position(|&b| b == b'\n');
        let n = end.unwrap_or(buf.len());
        if !overflow && line.len() + n <= MAX_LINE { line.extend_from_slice(&buf[..n]); }
        else { overflow = true; }
        reader.consume(n + usize::from(end.is_some()));
        if end.is_some() || eof {
            if overflow {
                log.gap("stream-json line exceeds 1 MiB", Some(1));
            } else if !line.is_empty() {
                if let Ok(item) = serde_json::from_slice::<Value>(&line) {
                    match adapter {
                        Some(a) => a.stream(&item),
                        None => events.lock().unwrap().stream(log, &item),
                    }
                } else {
                    log.gap("invalid stream-json line", Some(1));
                }
            }
            line.clear();
            overflow = false;
        }
        if eof {
            if let Some(a) = adapter { a.close(); }
            else if events.lock().unwrap().in_turn() { log.gap("Claude stream-json ended during a turn", None); }
            break
        }
    }
    Ok(())
}

impl Pipe {
    fn enqueue(&self, input: Input) -> io::Result<()> {
        self.state.lock().unwrap().input.as_ref().ok_or(io::ErrorKind::BrokenPipe)?.try_send(input)
            .map_err(|e| match e {
                mpsc::TrySendError::Full(_) => io::ErrorKind::WouldBlock.into(),
                mpsc::TrySendError::Disconnected(_) => io::ErrorKind::BrokenPipe.into(),
            })
    }

    fn exit(&self) -> oneshot::Receiver<Status> {
        let (tx, rx) = oneshot::channel();
        let state = self.state.clone();
        self.on_exit(Box::new(move || { let _ = tx.send(state.lock().unwrap().status.clone()); }));
        rx
    }
}

impl Terminal for Pipe {
    fn pid(&self) -> Option<u32> { Some(self.pid) }
    fn size(&self) -> Size { self.size }
    fn status(&self) -> Status { self.state.lock().unwrap().status.clone() }
    fn on_exit(&self, done: Box<dyn FnOnce() + Send>) {
        let mut state = self.state.lock().unwrap();
        if state.status == Status::Running { state.on_exit.push(done) }
        else { drop(state); done() }
    }
    fn snapshot(&self) -> Snapshot {
        Snapshot { size: self.size, offset: 0, cursor: (0, 0), cursor_hidden: true,
            alternate: false, title: String::new(), ansi: vec![], text: String::new() }
    }
    fn watch(&self, _: Option<u64>) -> (Option<Snapshot>, Events) {
        (None, futures::stream::once(async { Event::Failed("session has no screen".into()) }).boxed())
    }
    fn write(&self, bytes: Vec<u8>) -> io::Result<()> {
        if self.adapter.is_some() { return Err(io::ErrorKind::Unsupported.into()); }
        if bytes.len() > MAX_LINE { return Err(io::Error::other("input exceeds 1 MiB")) }
        self.enqueue(Input::Keys(bytes))
    }
    fn agent_input(&self, action: AgentInput) -> io::Result<()> {
        if let Some(adapter) = &self.adapter {
            return adapter.send(action, |value| self.enqueue(Input::Frame(value)));
        }
        self.enqueue(Input::Action(action))
    }
    fn answer(&self, request: &str, decision: &str) -> io::Result<()> {
        self.adapter.as_ref().ok_or(io::ErrorKind::Unsupported)?
            .answer(request, decision, |value| self.enqueue(Input::Frame(value)))
    }
    fn resize(&self, _: Size) -> io::Result<()> { Err(io::Error::other("session has no screen")) }
    fn stop(&self) -> oneshot::Receiver<Status> {
        let rx = self.exit();
        if self.status() == Status::Running { end_all(self.pid, libc::SIGKILL); }
        rx
    }
}
impl Drop for Pipe {
    fn drop(&mut self) {
        if self.status() == Status::Running { end_all(self.pid, libc::SIGKILL); }
    }
}
