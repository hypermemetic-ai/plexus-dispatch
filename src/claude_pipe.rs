//! The screenless Claude mode accepts input via dispatch.write and dispatch.type.
//! Each submitted line becomes one user message on the same process's stdin.
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, mpsc};

use futures::{StreamExt, channel::oneshot};
use serde_json::{Value, json};

use crate::events::EventLog;
use crate::terminal::{Event, Events, Size, Snapshot, Spec, Status, Terminal, pty::end_all};

const MAX_LINE: usize = 1024 * 1024;

struct State {
    status: Status,
    input: Option<mpsc::SyncSender<Vec<u8>>>,
    on_exit: Vec<Box<dyn FnOnce() + Send>>,
}
struct Pipe {
    pid: u32,
    size: Size,
    state: Arc<Mutex<State>>,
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
    let (flag,id) = match log.resume_id() {
        Some(id) => ("--resume",id.to_owned()),
        None => ("--session-id",super::session_id()?),
    };
    let mut cmd = Command::new(&spec.argv[0]);
    cmd.args(&spec.argv[1..]).args([flag, &id, "--print", "--verbose",
        "--input-format", "stream-json", "--output-format", "stream-json", "--include-partial-messages"])
        .env_clear().envs(spec.env).current_dir(spec.cwd)
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null());
    // Every descendant of this session goes away with the session.
    unsafe { cmd.pre_exec(|| if libc::setsid() == -1 { Err(io::Error::last_os_error()) } else { Ok(()) }); }
    let mut running = Running(cmd.spawn()?);
    log.remember(&id);
    let pid = running.0.id();
    let stdin = running.0.stdin.take().unwrap();
    let stdout = running.0.stdout.take().unwrap();
    let (input, rx) = mpsc::sync_channel(16);
    let state = Arc::new(Mutex::new(State { status: Status::Running, input: Some(input), on_exit: vec![] }));
    let writing = log.clone();
    std::thread::Builder::new().name("dispatch-claude-input".into())
        .spawn(move || { let _ = write_lines(stdin, rx, &writing); })?;
    let reader = std::thread::Builder::new().name("dispatch-claude-output".into())
        .spawn(move || {
            if read_lines(BufReader::new(stdout), &log).is_err() {
                log.push("gap", json!({"reason":"Claude stream-json read failed; items may be missing"}));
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
    Ok(Box::new(Pipe { pid, size: spec.size, state }))
}

fn write_lines(mut stdin: impl Write, rx: mpsc::Receiver<Vec<u8>>, log: &EventLog) -> io::Result<()> {
    let mut line = Vec::new();
    let mut cr = false;
    let mut overflow = false;
    for bytes in rx {
        for b in bytes {
            if b == b'\n' && cr { cr = false; continue }
            cr = b == b'\r';
            match b {
                b'\r' | b'\n' => {
                    if overflow {
                        log.push("gap", json!({"dropped":1,"reason":"input line exceeds 1 MiB"}));
                    } else if !line.is_empty() {
                        let item = json!({"type":"user","message":{"role":"user","content":[{"type":"text","text":String::from_utf8_lossy(&line)}]}});
                        serde_json::to_writer(&mut stdin, &item)?;
                        stdin.write_all(b"\n")?;
                        stdin.flush()?;
                        log.push("user", item);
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

fn read_lines(mut reader: impl BufRead, log: &EventLog) -> io::Result<()> {
    let mut line = Vec::new();
    let mut overflow = false;
    let mut in_turn = false;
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
                log.push("gap", json!({"dropped":1,"reason":"stream-json line exceeds 1 MiB"}));
            } else if !line.is_empty() {
                if let Ok(item) = serde_json::from_slice::<Value>(&line) {
                    collect(item, log, &mut in_turn);
                } else {
                    log.push("gap", json!({"dropped":1,"reason":"invalid stream-json line"}));
                }
            }
            line.clear();
            overflow = false;
        }
        if eof {
            if in_turn { log.push("gap", json!({"reason":"Claude stream-json ended during a turn"})); }
            break
        }
    }
    Ok(())
}

fn collect(item: Value, log: &EventLog, in_turn: &mut bool) {
    let kind = match item["type"].as_str() {
        // System and control messages can carry configuration or requests.
        Some("system" | "control_request" | "control_response" | "control_cancel_request") => return,
        Some("result") => { *in_turn = false; "turn-end" }
        Some("user") if item["message"]["content"].as_array().is_some_and(|blocks|
            blocks.iter().any(|b| b["type"] == "tool_result")) => "tool",
        // The input path already recorded the prompt. The assistant snapshot
        // repeats the blocks just received as stream_event deltas.
        Some("user" | "assistant") => return,
        Some("stream_event") => {
            let event = &item["event"];
            match event["type"].as_str() {
                Some("message_start") if !*in_turn => { *in_turn = true; "turn-start" }
                Some("content_block_delta") => match event["delta"]["type"].as_str() {
                    Some("text_delta") => "text",
                    Some("thinking_delta") => "thinking",
                    Some("input_json_delta") => "tool",
                    _ => "unknown",
                },
                Some("content_block_start") if event["content_block"]["type"] == "tool_use" => "tool",
                Some("message_start" | "message_delta" | "message_stop" | "content_block_start" | "content_block_stop") => "engine",
                _ => "unknown",
            }
        }
        _ => "unknown",
    };
    log.push(kind, item);
}

impl Pipe {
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
        if bytes.len() > MAX_LINE { return Err(io::Error::other("input exceeds 1 MiB")) }
        self.state.lock().unwrap().input.as_ref().ok_or(io::ErrorKind::BrokenPipe)?.try_send(bytes)
            .map_err(|e| match e {
                mpsc::TrySendError::Full(_) => io::ErrorKind::WouldBlock.into(),
                mpsc::TrySendError::Disconnected(_) => io::ErrorKind::BrokenPipe.into(),
            })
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
