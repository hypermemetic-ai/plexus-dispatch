//! The TUI owns input and approvals. Its private app-server also serves a
//! WebSocket observer on the session's Unix socket.
use std::collections::HashMap;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tungstenite::{Message, WebSocket, protocol::WebSocketConfig};

use crate::dispatch::AgentResponse;
use crate::events::{EventLog, Source, codex::CodexEvents};
use crate::terminal::{
    Spec,
    pty::{end_all, in_session},
};

const RETRY: Duration = Duration::from_millis(150);
const MAX_FRAME: usize = 4 * 1024 * 1024;

pub(crate) struct Codex {
    child: Child,
    _directory: tempfile::TempDir,
    stopping: Arc<AtomicBool>,
    reader: Option<JoinHandle<()>>,
}

pub(crate) fn prepare(spec: &mut Spec, log: Arc<EventLog>) -> io::Result<Codex> {
    log.protect(spec);
    let directory = tempfile::Builder::new()
        .prefix("dispatch-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let socket = directory.path().join("rpc.sock");
    let address = format!("unix://{}", socket.display());
    let mut server = Command::new(&spec.argv[0]);
    server
        .args(&spec.argv[1..])
        .args(["app-server", "--listen", &address])
        .current_dir(&spec.cwd)
        .env_clear()
        .env("SHELL", "/bin/sh")
        .envs(&spec.env)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // A separate session lets us clean up app-server's own children, too.
    unsafe {
        server.pre_exec(|| {
            if libc::setsid() < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut guard = Codex {
        child: server.spawn()?,
        _directory: directory,
        stopping: Arc::new(AtomicBool::new(false)),
        reader: None,
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while !socket.exists() {
        if let Some(status) = guard.child.try_wait()? {
            return Err(io::Error::other(format!(
                "Codex app-server exited ({status}) before opening its socket"
            )));
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Codex app-server did not open its socket",
            ));
        }
        thread::sleep(Duration::from_millis(10));
    }
    let resume = log.resume_id().map(str::to_owned);
    let stopping = guard.stopping.clone();
    guard.reader = Some(
        thread::Builder::new()
            .name("dispatch-codex".into())
            .spawn(move || observe(&socket, stopping, log))?,
    );
    spec.argv.extend(["--remote".into(), address]);
    if let Some(id) = resume { spec.argv.extend(["resume".into(),id]); }
    Ok(guard)
}

impl Drop for Codex {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        // Codex may publish our requested path as an alias to a socket
        // elsewhere. Let the server unlink its own socket. Keep the leader
        // unreaped until any remaining children have been accounted for.
        let pid = self.child.id();
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGINT);
        }
        let deadline = Instant::now() + Duration::from_secs(1);
        while !in_session(pid).is_empty() {
            if Instant::now() >= deadline {
                end_all(pid, libc::SIGKILL);
                break;
            }
            thread::sleep(Duration::from_millis(25));
        }
        let _ = self.child.wait();
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

fn observe(socket: &Path, stopping: Arc<AtomicBool>, log: Arc<EventLog>) {
    let mut history = History::default();
    let mut thread_id = None;
    let mut reported = false;
    while !stopping.load(Ordering::Acquire) {
        let result = Client::connect(socket, stopping.clone()).and_then(|mut client| {
            client.follow(&mut thread_id, &mut history, &log, &mut reported)
        });
        if result.is_err() && !reported && !stopping.load(Ordering::Acquire) {
            log.gap("Codex observer disconnected; retrying from thread history", None);
            reported = true;
        }
        thread::sleep(RETRY);
    }
}

fn invalid() -> io::Error {
    io::Error::other("invalid Codex app-server response")
}

// Server requests (including approvals) have a method AND an id. They
// never get a response or enter the log, even while awaiting our own RPC.
fn is_notification(event: &Value, id: &str) -> bool {
    if event.get("id").is_some() {
        return false;
    }
    let Some(method) = event["method"].as_str() else {
        return false;
    };
    let params = &event["params"];
    // Only known process-level public status notifications are unscoped.
    match params.get("threadId") {
        Some(thread) => thread == id,
        None => matches!(
            method,
            "skills/changed" | "skills/updated" | "mcpServer/startupStatus/updated" | "mcpServer/status/updated"
        ),
    }
}

struct Client {
    ws: WebSocket<UnixStream>,
    next: u64,
    thread_id: Option<String>,
    pending: Vec<Value>,
    bytes: usize,
    overflow: bool,
    stopping: Arc<AtomicBool>,
}

impl Client {
    fn connect(path: &Path, stopping: Arc<AtomicBool>) -> io::Result<Self> {
        let socket = UnixStream::connect(path)?;
        socket.set_read_timeout(Some(Duration::from_secs(3)))?;
        socket.set_write_timeout(Some(Duration::from_secs(3)))?;
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_FRAME))
            .max_frame_size(Some(MAX_FRAME));
        let (ws, _) =
            tungstenite::client::client_with_config("ws://localhost/rpc", socket, Some(config))
                .map_err(|_| invalid())?;
        ws.get_ref()
            .set_read_timeout(Some(Duration::from_millis(250)))?;
        Ok(Self {
            ws,
            next: 0,
            thread_id: None,
            pending: vec![],
            bytes: 0,
            overflow: false,
            stopping,
        })
    }

    fn root_thread(&mut self) -> io::Result<Option<String>> {
        let loaded = self.call("thread/loaded/list", json!({}))?;
        let ids = loaded["data"].as_array().ok_or_else(invalid)?;
        // Only the TUI connects to this newly launched server. If the TUI
        // already has subagents, identify its root before subscribing.
        if ids.len() == 1 {
            return Ok(ids[0].as_str().map(str::to_owned));
        }
        let mut root = None;
        for id in ids.iter().filter_map(Value::as_str) {
            let meta = self.call("thread/read", json!({"threadId":id}))?;
            if meta["thread"]["id"] == id && meta["thread"]["parentThreadId"].is_null() {
                if root.is_some() {
                    return Err(invalid());
                }
                root = Some(id.to_owned());
            }
        }
        Ok(root)
    }

    fn follow(
        &mut self,
        pinned: &mut Option<String>,
        history: &mut History,
        log: &EventLog,
        reported: &mut bool,
    ) -> io::Result<()> {
        self.call(
            "initialize",
            json!({"clientInfo":{"name":"dispatch-reader","version":"1"},
            "capabilities":{"experimentalApi":true}}),
        )?;
        self.send(json!({"method":"initialized"}))?;
        let (id, thread) = loop {
            if self.stopping.load(Ordering::Acquire) {
                return Ok(());
            }
            if pinned.is_none() {
                *pinned = self.root_thread()?;
            }
            if let Some(id) = pinned.as_ref() {
                self.thread_id = Some(id.clone());
                let mut resume = self.call("thread/resume", json!({"threadId":id}))?;
                if resume.get("thread").is_some() {
                    let thread = resume["thread"].take();
                    if thread["id"] != *id || !thread["parentThreadId"].is_null() {
                        *pinned = None;
                        return Err(invalid());
                    }
                    break (id.clone(), thread);
                }
                // No rollout exists until the first message on the screen.
            }
            thread::sleep(RETRY);
        };
        if log.resume_id().is_some_and(|expected| expected != id) { return Err(invalid()); }
        log.remember(&id);
        self.backfill(&thread, history, log)?;
        for event in std::mem::take(&mut self.pending) {
            history.notify(event, log, true);
        }
        *reported = false;
        while !self.stopping.load(Ordering::Acquire) {
            let event = self.read(None)?;
            if is_notification(&event, &id) {
                history.notify(event, log, false);
            }
        }
        Ok(())
    }

    fn backfill(
        &mut self,
        thread: &Value,
        history: &mut History,
        log: &EventLog,
    ) -> io::Result<()> {
        let mut replay = Replay::new(history);
        if thread["historyMode"] == "paginated" {
            let mut cursor = Value::Null;
            loop {
                let page = self.call(
                    "thread/turns/list",
                    json!({"threadId":thread["id"],"cursor":cursor,
                    "itemsView":"full","sortDirection":"asc","limit":16}),
                )?;
                replay.turns(&page["data"], history, &mut self.pending, log)?;
                let next = &page["nextCursor"];
                if next.is_null() {
                    break;
                }
                if next == &cursor || !next.is_string() {
                    return Err(invalid());
                }
                cursor = next.clone();
            }
        } else {
            replay.turns(&thread["turns"], history, &mut self.pending, log)?;
        }
        if replay.skip_through.is_some() {
            log.gap("Codex history no longer contains the previous turn", None);
        }
        if self.overflow {
            log.gap("Codex notifications exceeded the join buffer", None);
        }
        Ok(())
    }

    fn send(&mut self, value: Value) -> io::Result<()> {
        self.ws
            .send(Message::text(value.to_string()))
            .map_err(|_| invalid())
    }

    fn read(&mut self, deadline: Option<Instant>) -> io::Result<Value> {
        loop {
            if self.stopping.load(Ordering::Acquire) {
                return Err(io::ErrorKind::Interrupted.into());
            }
            if deadline.is_some_and(|t| Instant::now() >= t) {
                return Err(io::ErrorKind::TimedOut.into());
            }
            let message = match self.ws.read() {
                Ok(message) => message,
                Err(tungstenite::Error::Io(e))
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(_) => return Err(invalid()),
            };
            match message {
                Message::Text(s) => return Ok(serde_json::from_str(&s)?),
                Message::Ping(_) => self.ws.flush().map_err(|_| invalid())?,
                Message::Close(_) => return Err(io::ErrorKind::UnexpectedEof.into()),
                _ => {}
            }
        }
    }

    fn call(&mut self, method: &str, params: Value) -> io::Result<Value> {
        self.next += 1;
        self.send(json!({"id":self.next,"method":method,"params":params}))?;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let mut msg = self.read(Some(deadline))?;
            if msg.get("method").is_none() && msg["id"] == self.next {
                if msg.get("result").is_some() {
                    return Ok(msg["result"].take());
                }
                if method == "thread/resume"
                    && msg["error"]["message"]
                        .as_str()
                        .is_some_and(|s| s.contains("no rollout found"))
                {
                    return Ok(Value::Null);
                }
                return Err(invalid());
            }
            if self
                .thread_id
                .as_deref()
                .is_some_and(|id| is_notification(&msg, id))
            {
                let size = msg.to_string().len();
                if self.bytes + size <= MAX_FRAME {
                    self.bytes += size;
                    self.pending.push(msg);
                } else {
                    self.overflow = true;
                }
            }
        }
    }
}

// Only retained history needs a watermark: completed turns up to one id,
// and the latest state of items in the current turn. Identical lifecycle
// snapshots replay once. Deltas are never deduplicated by their text.
#[derive(Default)]
struct History {
    last_turn: Option<String>,
    active: Option<String>,
    items: HashMap<String, (u64, bool)>,
    saturated: bool,
    events: CodexEvents,
}

fn signature(value: &Value) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

impl History {
    fn begin(&mut self, id: &str, origin: &str, log: &EventLog) {
        if self.active.as_deref() != Some(id) && self.last_turn.as_deref() != Some(id) {
            self.active = Some(id.into());
            self.items.clear();
            self.saturated = false;
            Source::turn(id).emit(log, AgentResponse::TurnStarted { origin: origin.into() });
        }
    }

    fn end(&mut self, id: &str, turn: &Value, log: &EventLog) {
        if self.last_turn.as_deref() != Some(id) {
            self.last_turn = Some(id.into());
            self.active = None;
            self.items.clear();
            let status = turn["status"].as_str().unwrap_or("completed");
            Source::turn(id).terminal(log, status, turn);
        }
    }

    fn item(&mut self, turn: Option<&str>, item: &Value, completed: bool, replay: bool, log: &EventLog) {
        let mut new = true;
        if let Some(id) = item["id"].as_str() {
            let sig = signature(item);
            if let Some((old, done)) = self.items.get(id) {
                if *done || (*old == sig && replay && !completed) {
                    return;
                }
                new = false;
            }
            if self.items.len() < 4096 && id.len() <= 160 {
                self.items.insert(id.into(), (sig, completed));
            } else if !self.saturated {
                self.saturated = true;
                log.gap("Codex active turn exceeded the backfill index", None);
            }
        }
        if !(self.saturated && replay) {
            self.events.item(log, turn.map(str::to_owned).or_else(|| self.active.clone()), item, completed, new);
        }
    }

    fn notify(&mut self, event: Value, log: &EventLog, pending: bool) {
        let method = event["method"].as_str().unwrap_or("");
        let p = &event["params"];
        let turn = p["turnId"].as_str().or_else(|| p["turn"]["id"].as_str());
        if turn.is_some() && turn == self.last_turn.as_deref() && lifecycle_or_delta(method) {
            return;
        }
        match method {
            "turn/started" | "turn/completed" => {
                let Some(id) = turn else {
                    return;
                };
                if method == "turn/started" {
                    let origin = p["turn"]["origin"].as_str().unwrap_or("prompt");
                    self.begin(id, origin, log);
                } else {
                    // Completion may carry the only final snapshots. Reuse
                    // the replay watermark so already-complete items stay single.
                    if let Some(items) = p["turn"]["items"].as_array() {
                        for item in items {
                            self.item(Some(id), item, true, true, log);
                        }
                    }
                    self.end(id, &p["turn"], log);
                }
            }
            "item/started" | "item/completed" => {
                self.item(
                    turn,
                    &p["item"],
                    method == "item/completed" || p["item"]["type"] == "userMessage",
                    pending,
                    log,
                );
            }
            _ => {
                let source = Source {
                    turn: turn.map(str::to_owned).or_else(|| self.active.clone()),
                    actor: None,
                    item: p["itemId"].as_str().map(str::to_owned),
                };
                self.events.notification(log, &source, method, p);
            }
        }
    }
}

// Only these messages can have an equivalent in persisted turn history.
fn lifecycle_or_delta(method: &str) -> bool {
    matches!(
        method,
        "turn/started"
            | "turn/completed"
            | "item/started"
            | "item/completed"
            | "item/agentMessage/delta"
            | "item/plan/delta"
            | "item/reasoning/textDelta"
            | "item/reasoning/summaryTextDelta"
            | "item/commandExecution/outputDelta"
            | "item/fileChange/outputDelta"
            | "item/fileChange/patchUpdated"
            | "item/mcpToolCall/progress"
    )
}

struct Replay {
    skip_through: Option<String>,
}

impl Replay {
    fn new(history: &History) -> Self {
        Self {
            skip_through: history.last_turn.clone(),
        }
    }

    fn turns(
        &mut self,
        turns: &Value,
        history: &mut History,
        pending: &mut Vec<Value>,
        log: &EventLog,
    ) -> io::Result<()> {
        for turn in turns.as_array().ok_or_else(invalid)? {
            let id = turn["id"].as_str().ok_or_else(invalid)?;
            let done = matches!(
                turn["status"].as_str(),
                Some("completed" | "interrupted" | "failed")
            );
            let items = turn["items"].as_array().ok_or_else(invalid)?;
            // A subscription can precede the RPC reply. Reconcile only the
            // notifications already received when this page was captured.
            // An unknown method has no equivalent in persisted history.
            let snapshot: HashMap<_, _> = items
                .iter()
                .filter_map(|item| Some((item["id"].as_str()?, item)))
                .collect();
            let mut ambiguous = false;
            pending.retain(|event| {
                let method = event["method"].as_str().unwrap_or("");
                let params = &event["params"];
                let turn_id = params["turnId"]
                    .as_str()
                    .or_else(|| params["turn"]["id"].as_str());
                if turn_id != Some(id) || !lifecycle_or_delta(method) {
                    return true;
                }
                if done {
                    return false;
                }
                let Some(item) = params["itemId"].as_str().and_then(|i| snapshot.get(i)) else {
                    return true;
                };
                if method == "item/agentMessage/delta" && item["text"] == "" {
                    return true;
                }
                // There is no sequence number tying a delta to an active
                // snapshot. Preserve the snapshot and expose the ambiguity.
                ambiguous |= !item["completedAtMs"].is_number();
                false
            });
            if ambiguous {
                log.gap("Codex deltas overlapped an active history snapshot", None);
            }
            if let Some(last) = &self.skip_through {
                if last == id {
                    self.skip_through = None;
                }
                continue;
            }
            history.begin(id, "resume", log);
            for item in items {
                let complete =
                    done || item["completedAtMs"].is_number() || item["type"] == "userMessage";
                history.item(Some(id),item,complete,true,log);
            }
            if done {
                history.end(id, turn, log);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod approval_events {
    use super::*;

    #[test]
    fn tui_wait_is_public_but_the_request_is_private() {
        let log = EventLog::new("origin", "codex");
        let mut history = History::default();
        history.begin("turn", "prompt", &log);
        let request = json!({"id":"approval-id","method":"item/commandExecution/requestApproval",
            "params":{"threadId":"thread","secret":"not public"}});
        assert!(!is_notification(&request,"thread"));
        let status = |flags: Value| json!({"method":"thread/status/changed",
            "params":{"threadId":"thread","status":{"type":"active","activeFlags":flags,"private":"not public"}}});
        history.notify(status(json!(["waitingOnApproval"])),&log,false);
        history.notify(json!({"method":"serverRequest/resolved","params":{"requestId":"approval-id"}}),&log,false);
        history.notify(status(json!([])),&log,false);
        history.item(None,&json!({"id":"execution","type":"commandExecution","status":"declined"}),true,false,&log);
        history.end("turn",&json!({"status":"interrupted"}),&log);
        let rows=log.page(None,30).messages;
        assert!(rows.iter().all(|row|row.turn.as_deref()==Some("turn")));
        assert!(matches!(&rows[1].response, AgentResponse::Native{name,data} if
            name=="thread/status/changed" && data.0.contains("waitingOnApproval") && !data.0.contains("not public")));
        assert!(rows.iter().any(|row| matches!(&row.response,
            AgentResponse::InputResolved {outcome,by:None,..} if outcome=="resolved")));
        assert!(rows.iter().any(|row| matches!(&row.response,
            AgentResponse::ToolResult {status:Some(status),is_error:true,..} if status=="declined")));
        assert!(matches!(&rows.last().unwrap().response,AgentResponse::TurnTerminal {status,..} if status=="interrupted"));
    }
}
