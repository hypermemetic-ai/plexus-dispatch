//! Exercise marked and ordinary launches with the shipped JS mod in a stand-in.
use std::path::PathBuf;
use std::time::Duration;

use futures::{Stream, StreamExt};
use plexus::PeerInterface;
use plexus_dispatch::dispatch::{AgentInput, AgentItem, AgentResponse as R, Session};
use plexus_dispatch::terminal::pty::Pty;
use plexus_dispatch::{Dispatch, Programs};
use serde_json::{Value, json};

struct Fixture {
    files: tempfile::TempDir,
    dispatch: Dispatch,
}
fn node() -> PathBuf {
    std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|d| d.join("node")).find(|p| p.is_file()).expect("Node for stand-in")
}
impl Fixture {
    fn new() -> Self {
        let files = tempfile::tempdir().unwrap();
        let driver = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/claude_standin.mjs");
        let argv = json!([node(), driver]);
        let config = files.path().join("dispatch.json");
        std::fs::write(&config, json!({
            "folders":[files.path()], "env":{"STANDIN_MACHINE_SETTING":"configured"}, "programs":{
                "rejected":{"argv":[node(),driver,"--standin-reject-mod"],"agent":"claude"},
                "screen":{"argv":argv,"agent":"claude"},
                "pipe":{"argv":argv,"agent":"claude","screen":false},
                "ordinary": argv
            }
        }).to_string()).unwrap();
        Self { files, dispatch: Dispatch::new(Box::new(Pty), Programs::load(&config).unwrap()) }
    }
    async fn start(&self, kind: &str) -> Session {
        self.dispatch.start(kind.into(), self.files.path().to_string_lossy().into_owned(), None, None, None, None).await.unwrap()
    }
    fn write(&self, id: &str, text: &str) {
        self.dispatch.write(id.into(), text.as_bytes().to_vec()).unwrap();
    }
    async fn screen_shows(&self, id: &str, text: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let screen = self.dispatch.screen(id.into()).unwrap().text;
            if screen.contains(text) { break }
            assert!(tokio::time::Instant::now() < deadline, "expected {text} in {screen}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
async fn next(stream: &mut (impl Stream<Item = AgentItem> + Unpin)) -> AgentItem {
    tokio::time::timeout(Duration::from_secs(12), stream.next()).await.expect("next item").expect("open stream")
}
fn response(item: &AgentItem, kind: &str) -> Value {
    let value = serde_json::to_value(item).unwrap();
    assert!(!value.to_string().contains("PRIVATE-"));
    assert!(!value.to_string().contains("considering"));
    let decoded: AgentItem = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), value);
    value["response"].get(kind).unwrap_or_else(|| panic!("expected {kind}, got {value}")).clone()
}

#[tokio::test]
async fn chat_actions_are_writer_only_and_preserve_one_multiline_message() {
    let f = Fixture::new();
    let id = f.start("pipe").await.id;
    let reader = f.dispatch.with_write_access(|| false);
    for action in [AgentInput::Prompt("blocked".into()), AgentInput::Interrupt] {
        assert!(matches!(reader.send(id.clone(), action).await,
            Err(plexus_dispatch::DispatchError::Refused(_))));
    }
    let mut events = f.dispatch.events(id.clone(), None).unwrap();
    assert!(matches!(next(&mut events).await.response, R::SessionStarted { .. }));
    for body in ["".into(), " \t ".into(), "escaped\x1b[201~".into(), "line\rfeed".into(), "x".repeat(1024 * 1024 + 1)] {
        assert!(matches!(f.dispatch.send(id.clone(), AgentInput::Prompt(body)).await,
            Err(plexus_dispatch::DispatchError::Refused(_))));
    }
    let prompt = "Look at this:\nfn main() {\n\tprint!(\"hello\");\n}";
    f.dispatch.send(id.clone(), AgentInput::Prompt(prompt.into())).await.unwrap();
    assert_eq!(response(&next(&mut events).await, "user.message")["text"], prompt);
    assert!(matches!(next(&mut events).await.response, R::TurnStarted { .. }));
    assert_eq!(response(&next(&mut events).await, "text.delta")["text"], prompt);
    assert_eq!(response(&next(&mut events).await, "message")["text"], prompt);
    assert_eq!(response(&next(&mut events).await, "turn.terminal")["status"], "completed");
    f.dispatch.stop(id).await.unwrap();
    assert!(matches!(next(&mut events).await.response, R::RunEnded {..}));
    assert!(events.next().await.is_none());
}

#[tokio::test]
async fn generated_dispatch_client_resumes_a_cancelled_stream() {
    let f = Fixture::new();
    let mut server = plexus::Server::new();
    plexus::serve(f.dispatch, &mut server);
    let (wire, incoming) = plexus::pair();
    tokio::spawn(std::sync::Arc::new(server).serve(incoming));
    let (conn, driver) = plexus::Connection::new(wire, Some(Dispatch::HASH));
    tokio::spawn(driver);

    assert_eq!(Dispatch::NAMESPACE, "dispatch");
    let ir = conn.call("dispatch._ir", json!({})).await.unwrap();
    let ir: Value = serde_json::from_str(ir.get()).unwrap();
    assert_eq!(ir["activation"], Dispatch::NAMESPACE);
    assert_eq!(ir["hash"], Dispatch::HASH);

    let client = Dispatch::client(conn);
    let cwd = f.files.path().to_string_lossy().into_owned();
    let session = client.start("pipe".into(), cwd, None, None, None, None).await.unwrap();
    let id = session.id;
    let mut stream = client.events(id.clone(), None).unwrap().map(Result::unwrap);
    let written = client.write(id.clone(), b"one\n".to_vec()).await.unwrap();
    assert_eq!(written, 4);
    let started = next(&mut stream).await;
    assert_eq!(response(&started, "session.started")["session"], id);
    let first = next(&mut stream).await;
    assert_eq!(response(&first, "user.message")["text"], "one");
    drop(stream);

    let mut resumed = client.events(id.clone(), Some(first.offset)).unwrap().map(Result::unwrap);
    let mut identity = None;
    for (n, kind) in ["turn.started", "text.delta", "message", "turn.terminal"].into_iter().enumerate() {
        let item = next(&mut resumed).await;
        assert_eq!(item.session, id);
        assert_eq!(item.turn, first.turn);
        assert_eq!(item.offset, first.offset + n as u64 + 1);
        let data = response(&item, kind);
        if matches!(kind, "text.delta" | "message") {
            assert_eq!(data["text"], "one");
            assert_eq!(identity.get_or_insert_with(|| item.item.clone().unwrap()), item.item.as_ref().unwrap());
        }
    }
    assert!(!client.stop(id.clone()).await.unwrap().alive);
    response(&next(&mut resumed).await, "run.ended");
    assert!(tokio::time::timeout(Duration::from_secs(5), resumed.next()).await.unwrap().is_none());
    // An invalid cursor is an error in the generated stream, never a raw null.
    let mut invalid = client.events(id, Some(u64::MAX)).unwrap();
    assert!(invalid.next().await.unwrap().is_err());
}

#[tokio::test]
async fn claude_live_screen_tool_and_offset_replay() {
    let f = Fixture::new();
    let id = f.start("screen").await.id;
    f.screen_shows(&id, "observer ready").await;
    let mut stream = Box::pin(f.dispatch.events(id.clone(), None).unwrap());
    f.write(&id, "ask\r");
    for (offset, kind) in ["session.started", "user.message", "turn.started", "text.delta"].into_iter().enumerate()
    {
        let item = next(&mut stream).await;
        assert_eq!(
            (item.offset, item.session.as_str(), item.agent.as_str()),
            (offset as u64 + 1, id.as_str(), "claude")
        );
        let data = response(&item, kind);
        if offset > 0 {
            assert_eq!(item.turn.as_deref(), Some("turn-1"));
        }
        if kind == "text.delta" {
            assert_eq!(data["text"], "first word");
        }
    }
    f.screen_shows(&id, "first word").await;
    assert!(!f.dispatch.screen(id.clone()).unwrap().text.contains("last word"));
    drop(stream);
    f.write(&id, "continue\r");
    f.screen_shows(&id, "last word").await;
    let mut resumed = Box::pin(f.dispatch.events(id.clone(), Some(4)).unwrap());
    let mut tail = Vec::new();
    for kind in [
        "thinking.delta",
        "tool.call",
        "tool.call",
        "tool.call",
        "tool.call",
        "native",
        "text.delta",
        "tool.result",
        "turn.terminal",
    ] {
        let item = next(&mut resumed).await;
        assert_eq!(item.offset as usize, 5 + tail.len());
        assert_eq!(item.turn.as_deref(), Some("turn-1"));
        if matches!(kind, "tool.call" | "tool.result") {
            assert_eq!(item.item.as_deref(), Some("tool-1"));
        }
        tail.push(response(&item, kind));
    }
    assert_eq!(tail[0]["kind"], "activity");
    assert_eq!(tail[0]["text"], "");
    assert_eq!(tail[1]["name"], "Bash");
    assert_eq!(tail[2]["delta"], "{\"command\":");
    assert_eq!(tail[3]["delta"], "\"echo demo\"}");
    assert_eq!(tail[4]["input"], json!({"command":"echo demo"}));
    assert_eq!(tail[5]["name"], "future-shape");
    assert_eq!(tail[5]["data"]["any"], json!([1, 2]));
    assert_eq!(tail[6]["text"], "last word");
    assert_eq!(tail[7]["output"]["stdout"], "demo");
    f.dispatch.stop(id.clone()).await.unwrap();
    response(&next(&mut resumed).await, "run.ended");
    assert!(resumed.next().await.is_none());
}

#[tokio::test]
async fn missing_collector_reports_loss_while_screen_continues() {
    let f = Fixture::new();
    let id = f.start("screen").await.id;
    f.screen_shows(&id, "observer ready").await;
    f.write(&id, "disconnect\rask\rcontinue\r");
    f.screen_shows(&id, "last word").await;
    let screen = f.dispatch.screen(id.clone()).unwrap().text;
    assert!(!screen.contains("receiver gone"));
    let mut stream = Box::pin(f.dispatch.events(id.clone(), None).unwrap());
    response(&next(&mut stream).await, "session.started");
    let gap = next(&mut stream).await;
    assert!(response(&gap, "gap")["reason"].as_str().unwrap().contains("not checked in"));
    // A heartbeat reports the exact loss after recovery, without a new turn.
    f.write(&id, "restore\r");
    let gap = next(&mut stream).await;
    assert_eq!(response(&gap, "gap")["dropped"], 11);
    f.dispatch.stop(id).await.unwrap();
}

#[tokio::test]
async fn screenless_two_turns_share_one_stream_json_process() {
    check_two_turns("pipe").await;
}

async fn check_two_turns(kind: &str) {
    let f = Fixture::new();
    let s = f.start(kind).await;
    let mut stream = Box::pin(f.dispatch.events(s.id.clone(), None).unwrap());
    response(&next(&mut stream).await, "session.started");
    let mut previous = None;
    for (prompt, answer) in [("one", "one"), ("two", "onetwo")] {
        f.write(&s.id, prompt);
        f.write(&s.id, "\r\n");
        let user = next(&mut stream).await;
        assert_eq!(response(&user, "user.message")["text"], prompt);
        assert!(user.turn.is_some());
        assert_ne!(previous, user.turn);
        previous = user.turn.clone();
        response(&next(&mut stream).await, "turn.started");
        let mut text = String::new();
        let mut identity = None;
        loop {
            let item = next(&mut stream).await;
            assert_eq!(item.turn, user.turn);
            assert!(item.item.is_some());
            assert_eq!(identity.get_or_insert_with(|| item.item.clone().unwrap()), item.item.as_ref().unwrap());
            if matches!(item.response, R::Message { .. }) {
                assert_eq!(response(&item, "message")["text"], answer);
                break;
            }
            text.push_str(response(&item, "text.delta")["text"].as_str().unwrap());
        }
        assert_eq!(text, answer);
        assert_eq!(response(&next(&mut stream).await, "turn.terminal")["status"], "completed");
    }
    assert!(!s.screen);
    f.dispatch.stop(s.id.clone()).await.unwrap();
    response(&next(&mut stream).await, "run.ended");
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn ordinary_claude_launch_inherits_no_capture_or_setting() {
    let f = Fixture::new();
    let config = std::fs::read(f.files.path().join("dispatch.json")).unwrap();
    let marked = f.start("screen").await;
    f.screen_shows(&marked.id, "observer ready").await;
    let plain = f.start("ordinary").await;
    f.screen_shows(&plain.id, "ordinary launch").await;
    assert!(f.dispatch.events(plain.id, None).unwrap().boxed().next().await.is_none());
    // Starting the stand-in outside Dispatch should also see its own environment.
    let standalone = std::process::Command::new(node()).arg(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/claude_standin.mjs"))
        .current_dir(f.files.path()).output().unwrap();
    assert!(standalone.status.success());
    assert_eq!(standalone.stdout, b"ordinary launch\n");
    assert_eq!(std::fs::read(f.files.path().join("dispatch.json")).unwrap(), config);
    assert_eq!(std::fs::read_dir(f.files.path()).unwrap().count(), 1);
    f.dispatch.stop(marked.id).await.unwrap();
}

#[tokio::test]
async fn a_collector_that_cannot_bind_falls_back_before_starting_claude() {
    const NAME: &str = "a_collector_that_cannot_bind_falls_back_before_starting_claude";
    if std::env::var_os("DISPATCH_TEST_LONG_SOCKET").is_some() {
        check_two_turns("screen").await;
        return;
    }
    // sun_path on this machine is 108 bytes. Confine TMPDIR to this one
    // child test process so the concurrently running PTY checks are unaffected.
    let files = tempfile::tempdir().unwrap();
    let long = files.path().join("s".repeat(120));
    std::fs::create_dir(&long).unwrap();
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", NAME, "--nocapture"]).env("DISPATCH_TEST_LONG_SOCKET", "1")
        .env("TMPDIR", long).output().unwrap();
    assert!(result.status.success(), "{}{}", String::from_utf8_lossy(&result.stdout), String::from_utf8_lossy(&result.stderr));
}

#[tokio::test]
async fn a_host_rejecting_the_mod_automatically_starts_the_two_turn_fallback() {
    check_two_turns("rejected").await;
}
