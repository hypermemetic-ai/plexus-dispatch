//! Exercise marked and ordinary launches with the shipped JS mod in a stand-in.
use std::path::PathBuf;
use std::time::Duration;

use futures::{Stream, StreamExt};
use plexus::PeerInterface;
use plexus_dispatch::dispatch::{AgentItem, Session};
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
        self.dispatch.start(kind.into(), self.files.path().to_string_lossy().into_owned(), None, None, None).await.unwrap()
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
fn data(item: &AgentItem) -> Value { serde_json::from_str(&item.data.0).unwrap() }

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
    let session = client.start("pipe".into(), cwd, None, None, None).await.unwrap();
    let id = session.id;
    let mut stream = client.events(id.clone(), None).unwrap().map(Result::unwrap);
    let written = client.write(id.clone(), b"one\n".to_vec()).await.unwrap();
    assert_eq!(written, 4);
    let first = next(&mut stream).await;
    assert_eq!(first.kind, "user");
    drop(stream);

    let mut resumed = client.events(id.clone(), Some(first.offset)).unwrap().map(Result::unwrap);
    let mut text = String::new();
    for (n, kind) in ["turn-start", "text", "text", "turn-end"].into_iter().enumerate() {
        let item = next(&mut resumed).await;
        assert_eq!(item.session, id);
        assert_eq!(item.offset, first.offset + n as u64 + 1);
        assert_eq!(item.kind, kind);
        if kind == "text" { text.push_str(data(&item)["event"]["delta"]["text"].as_str().unwrap()); }
    }
    assert_eq!(text, "one");
    assert!(!client.stop(id).await.unwrap().alive);
    assert!(tokio::time::timeout(Duration::from_secs(5), resumed.next()).await.unwrap().is_none());
}

#[tokio::test]
async fn claude_live_screen_tool_and_offset_replay() {
    let f = Fixture::new();
    let id = f.start("screen").await.id;
    f.screen_shows(&id, "observer ready").await;
    let mut stream = Box::pin(f.dispatch.events(id.clone(), None).unwrap());
    f.write(&id, "ask\r");
    for (offset, kind) in [(1, "user"), (2, "turn-start"), (3, "text")] {
        let item = next(&mut stream).await;
        assert_eq!((item.offset, item.kind.as_str(), item.session.as_str(), item.agent.as_str()), (offset, kind, id.as_str(), "claude"));
        assert!(!item.data.0.contains("PRIVATE-"));
        if kind == "text" { assert_eq!(data(&item)["chunk"]["text"], "first word"); }
    }
    f.screen_shows(&id, "first word").await;
    assert!(!f.dispatch.screen(id.clone()).unwrap().text.contains("last word"));
    drop(stream);
    f.write(&id, "continue\r");
    f.screen_shows(&id, "last word").await;
    let mut resumed = Box::pin(f.dispatch.events(id.clone(), Some(3)).unwrap());
    let mut tail = Vec::new();
    for kind in ["thinking", "tool", "tool", "tool", "unknown", "text", "tool", "turn-end"] {
        let item = next(&mut resumed).await;
        assert_eq!(item.offset as usize, 4 + tail.len());
        assert_eq!(item.kind, kind);
        assert!(!item.data.0.contains("PRIVATE-"));
        tail.push(data(&item));
    }
    assert_eq!(tail[1]["chunk"]["name"], "Bash");
    assert_eq!(tail[2]["chunk"]["json"], "{\"command\":");
    assert_eq!(tail[3]["chunk"]["json"], "\"echo demo\"}");
    assert_eq!(tail[4]["chunk"]["any"], json!([1, 2]));
    assert_eq!(tail[5]["chunk"]["text"], "last word");
    assert_eq!(tail[6]["tool_response"]["stdout"], "demo");
    f.dispatch.stop(id.clone()).await.unwrap();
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
    let gap = next(&mut stream).await;
    assert_eq!(gap.kind, "gap");
    assert!(data(&gap)["reason"].as_str().unwrap().contains("not checked in"));
    // A heartbeat reports the exact loss after recovery, without a new turn.
    f.write(&id, "restore\r");
    let gap = next(&mut stream).await;
    assert_eq!(gap.kind, "gap");
    assert_eq!(data(&gap)["dropped"], 11);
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
    let mut sid = None;
    for (prompt, answer) in [("one", "one"), ("two", "onetwo")] {
        f.write(&s.id, prompt);
        f.write(&s.id, "\r\n");
        let mut text = String::new();
        for kind in ["user", "turn-start", "text", "text", "turn-end"] {
            let item = next(&mut stream).await;
            assert_eq!(item.kind, kind);
            let raw = data(&item);
            assert!(!item.data.0.contains("PRIVATE-"));
            if kind == "user" { assert_eq!(raw["message"]["content"][0]["text"], prompt); }
            else {
                let actual = raw["session_id"].as_str().unwrap();
                assert_eq!(sid.get_or_insert_with(|| actual.to_string()), actual);
            }
            if kind == "text" { text.push_str(raw["event"]["delta"]["text"].as_str().unwrap()); }
        }
        assert_eq!(text, answer);
    }
    assert!(!s.screen);
    f.dispatch.stop(s.id.clone()).await.unwrap();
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
