//! The activation over a Plexus connection, in memory, with a plain shell
//! standing in for the agent: no agent, no network.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use locus::Programs;
use locus::locus::Locus;
use locus::terminal::pty::{Pty, in_session};
use plexus::{Connection, Serve, Server, pair};
use serde_json::{Value, json};

/// A shell for each kind, with a prompt of its own.
fn connect() -> Connection {
    let programs = Programs {
        claude: vec!["/bin/sh".into()],
        codex: vec!["/bin/sh".into()],
        env: vec![("TERM".into(), "xterm-256color".into()), ("PS1".into(), "shell$ ".into()), ("ENV".into(), "/dev/null".into())],
    };
    let mut server = Server::new();
    Locus::new(Box::new(Pty), programs).serve(&mut server, "locus");
    let (a, b) = pair();
    tokio::spawn(Arc::new(server).serve(b));
    let (conn, driving) = Connection::new(a, None);
    tokio::spawn(driving);
    conn
}

fn parse(raw: &plexus::Raw) -> Value {
    serde_json::from_str(raw.get()).unwrap()
}

async fn call(conn: &Connection, method: &str, params: Value) -> Value {
    parse(&conn.call(&format!("locus.{method}"), params).await.unwrap_or_else(|e| panic!("{method}: {e}")))
}

async fn start(conn: &Connection, dir: &str) -> Value {
    call(conn, "start", json!({ "kind": "claude", "cwd": dir, "cols": 80, "rows": 24 })).await
}

async fn type_(conn: &Connection, id: &str, keys: &str) {
    let chunk = plexus::bytes::Bytes::copy_from_slice(keys.as_bytes());
    let sent = conn.call_with_byte_input("locus.type", json!({ "id": id }), futures::stream::iter([Ok(chunk)])).await.unwrap();
    assert_eq!(parse(&sent), json!(keys.len()));
}

/// A watch drawn the way a renderer would: the snapshot's escape sequences
/// into an empty terminal, then each output as it is.
struct Watch {
    frames: plexus::Items,
    screen: vt100::Parser,
    ended: Option<Value>,
    first: Option<Value>,
}

impl Watch {
    async fn open(conn: &Connection, id: &str) -> Watch {
        let mut frames = conn.stream("locus.watch", json!({ "id": id })).unwrap();
        let first = parse(&frames.next().await.unwrap().unwrap());
        let snap = first.get("screen").unwrap_or_else(|| panic!("the first item is the screen: {first}"));
        let mut screen = vt100::Parser::new(snap["rows"].as_u64().unwrap() as u16, snap["cols"].as_u64().unwrap() as u16, 0);
        screen.process(&plexus_proto::bytes::decode(snap["ansi"].as_str().unwrap()).unwrap());
        Watch { frames, screen, ended: None, first: Some(first) }
    }

    fn text(&self) -> String {
        self.screen.screen().contents()
    }

    /// Read frames until `done` holds of the drawn screen, or the stream ends.
    async fn until(&mut self, what: &str, done: impl Fn(&Watch) -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !done(self) {
            let frame = tokio::time::timeout_at(deadline, self.frames.next()).await.unwrap_or_else(|_| panic!("waiting for {what}; the screen:\n{}", self.text()));
            let Some(frame) = frame else { panic!("the watch ended waiting for {what}; the screen:\n{}", self.text()) };
            let frame = parse(&frame.unwrap());
            if let Some(out) = frame.get("output") {
                self.screen.process(&plexus_proto::bytes::decode(out.as_str().unwrap()).unwrap());
            } else if let Some(size) = frame.get("resized") {
                self.screen.set_size(size["rows"].as_u64().unwrap() as u16, size["cols"].as_u64().unwrap() as u16);
            } else if let Some(end) = frame.get("ended") {
                self.ended = Some(end.clone());
            } else if frame.get("screen").is_some() {
                // Fell behind and started over: drawn afresh.
                let snap = &frame["screen"];
                self.screen = vt100::Parser::new(snap["rows"].as_u64().unwrap() as u16, snap["cols"].as_u64().unwrap() as u16, 0);
                self.screen.process(&plexus_proto::bytes::decode(snap["ansi"].as_str().unwrap()).unwrap());
            }
        }
    }

    async fn shows(&mut self, text: &str) {
        self.until(text, |w| w.text().contains(text)).await
    }

    async fn ends(mut self) -> Value {
        self.until("the end", |w| w.ended.is_some()).await;
        let end = self.ended.take().unwrap();
        let after = tokio::time::timeout(Duration::from_secs(5), self.frames.next()).await.expect("the watch ends after its end");
        assert!(after.is_none(), "nothing follows the end: {after:?}");
        end
    }
}

fn dir() -> String {
    let d = std::env::temp_dir().join(format!("locus-test-{}", std::process::id()));
    std::fs::create_dir_all(&d).unwrap();
    d.to_str().unwrap().to_owned()
}

fn gone(pid: u64) -> bool {
    let pid = pid as libc::pid_t;
    unsafe { libc::kill(-pid, 0) != 0 && libc::kill(pid, 0) != 0 }
}

#[tokio::test(flavor = "current_thread")]
async fn start_type_watch_late_resize_stop() {
    let conn = connect();
    let d = dir();
    let session = start(&conn, &d).await;
    let id = session["id"].as_str().unwrap().to_owned();
    let pid = session["pid"].as_u64().unwrap();
    assert_eq!((session["kind"].clone(), session["cwd"].clone(), session["alive"].clone()), (json!("claude"), json!(d), json!(true)));
    assert_eq!((session["cols"].clone(), session["rows"].clone()), (json!(80), json!(24)));

    // Watching from the start: the prompt, then a command typed and its output.
    let mut first = Watch::open(&conn, &id).await;
    first.shows("shell$").await;
    type_(&conn, &id, "echo hi-$((6*7)); pwd\r").await;
    first.shows("hi-42").await;
    first.shows(&d).await;

    // A second watcher, late: its first item is the screen with the answer on it.
    let mut late = Watch::open(&conn, &id).await;
    let snap = &late.first.take().unwrap()["screen"];
    assert!(snap["text"].as_str().unwrap().contains("hi-42"), "the snapshot's text: {snap}");
    assert!(late.text().contains("hi-42"), "the snapshot drawn:\n{}", late.text());
    // `screen` says the same at once.
    assert!(call(&conn, "screen", json!({ "id": id })).await["text"].as_str().unwrap().contains("hi-42"));

    // Both see what follows; one leaving does not stop the other.
    type_(&conn, &id, "echo both-$((2+3))\r").await;
    first.shows("both-5").await;
    late.shows("both-5").await;
    drop(late);
    type_(&conn, &id, "echo still-$((1+1))\r").await;
    first.shows("still-2").await;

    // Resize: the watcher is told, and the program sees it.
    let resized = call(&conn, "resize", json!({ "id": id, "cols": 100, "rows": 30 })).await;
    assert_eq!((resized["cols"].clone(), resized["rows"].clone()), (json!(100), json!(30)));
    type_(&conn, &id, "stty size\r").await;
    first.shows("30 100").await;
    assert_eq!(first.screen.screen().size(), (30, 100));

    // A job of its own process group in the session, then stop: all gone.
    type_(&conn, &id, "sleep 1000 & sleep 1001 &\r").await;
    first.shows("[2]").await;
    assert!(in_session(pid as u32).len() >= 3, "the shell and two sleeps: {:?}", in_session(pid as u32));
    let stopped = call(&conn, "stop", json!({ "id": id })).await;
    assert_eq!(stopped["alive"], json!(false));
    let end = first.ends().await;
    assert!(end["signal"].is_string() || end["exit-code"].is_number(), "{end}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(gone(pid), "the session leader's group: {:?}", in_session(pid as u32));
    assert_eq!(in_session(pid as u32), Vec::<u32>::new(), "nothing is left in its session");

    // Listed as ended, its last screen readable, and a late watch gets it and the end.
    let listed = call(&conn, "sessions", json!({})).await;
    assert_eq!(listed[0]["alive"], json!(false));
    let last = Watch::open(&conn, &id).await;
    assert!(last.text().contains("30 100"), "{}", last.text());
    last.ends().await;
    let e = conn.call("locus.resize", json!({ "id": id, "cols": 90, "rows": 20 })).await.unwrap_err();
    assert_eq!(e.code(), Some("ended"), "{e}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_program_that_exits_is_reported() {
    let conn = connect();
    let session = start(&conn, &dir()).await;
    let id = session["id"].as_str().unwrap().to_owned();
    let mut watch = Watch::open(&conn, &id).await;
    watch.shows("shell$").await;
    type_(&conn, &id, "echo last-words; exit 3\r").await;
    let end = watch.ends().await;
    assert_eq!(end, json!({ "exit-code": 3 }));
    let listed = call(&conn, "sessions", json!({})).await;
    assert_eq!((listed[0]["alive"].clone(), listed[0]["exit-code"].clone()), (json!(false), json!(3)));
    assert!(call(&conn, "screen", json!({ "id": id })).await["text"].as_str().unwrap().contains("last-words"));
    let e = conn.call_with_byte_input("locus.type", json!({ "id": id }), futures::stream::iter([Ok(plexus::bytes::Bytes::from_static(b"x"))])).await.unwrap_err();
    assert_eq!(e.code(), Some("ended"), "{e}");
}

#[tokio::test(flavor = "current_thread")]
async fn two_sessions_listed_and_refusals() {
    let conn = connect();
    let d = dir();
    start(&conn, &d).await;
    call(&conn, "start", json!({ "kind": "codex", "cwd": "/tmp", "name": "second" })).await;
    let listed = call(&conn, "sessions", json!({})).await;
    let kinds: Vec<_> = listed.as_array().unwrap().iter().map(|s| (s["kind"].clone(), s["cwd"].clone(), s["alive"].clone())).collect();
    assert_eq!(kinds, vec![(json!("claude"), json!(d), json!(true)), (json!("codex"), json!("/tmp"), json!(true))]);
    assert_eq!((listed[1]["name"].clone(), listed[1]["cols"].clone(), listed[1]["rows"].clone()), (json!("second"), json!(120), json!(40)));

    // A kind it does not know: refused, naming the kinds, and nothing starts.
    let e = conn.call("locus.start", json!({ "kind": "emacs", "cwd": "/tmp" })).await.unwrap_err();
    assert_eq!(e.code(), Some("invalid-params"), "{e}");
    assert!(e.to_string().contains("claude") && e.to_string().contains("codex"), "{e}");
    let e = conn.call("locus.start", json!({ "kind": "claude", "cwd": "relative" })).await.unwrap_err();
    assert_eq!(e.code(), Some("no-directory"), "{e}");
    let e = conn.call("locus.start", json!({ "kind": "claude", "cwd": "/tmp", "cols": 5 })).await.unwrap_err();
    assert_eq!(e.code(), Some("bad-size"), "{e}");
    assert_eq!(call(&conn, "sessions", json!({})).await.as_array().unwrap().len(), 2);

    let e = conn.call("locus.screen", json!({ "id": "99" })).await.unwrap_err();
    assert_eq!(e.code(), Some("not-found"), "{e}");
    let missing: Vec<_> = conn.stream("locus.watch", json!({ "id": "99" })).unwrap().map(|f| parse(&f.unwrap())).collect().await;
    assert_eq!(missing, vec![json!({ "missing": "99" })]);

    for s in call(&conn, "sessions", json!({})).await.as_array().unwrap() {
        call(&conn, "stop", json!({ "id": s["id"] })).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_cursor_query_is_answered() {
    // A program that asks where the cursor is and waits for the answer, as
    // the agents' interfaces do, gets one with nobody at the terminal.
    let conn = connect();
    let session = start(&conn, &dir()).await;
    let id = session["id"].as_str().unwrap().to_owned();
    let mut watch = Watch::open(&conn, &id).await;
    watch.shows("shell$").await;
    type_(&conn, &id, "stty -echo; printf 'ab\\033[6n'; IFS= read -r -d R reply; stty echo; printf 'got%s\\n' \"${reply#?}\" | cat -v\r").await;
    watch.shows("got[").await;
    let text = watch.text();
    assert!(text.lines().any(|l| l.ends_with("abgot[3;3")), "{text}");
    call(&conn, "stop", json!({ "id": id })).await;
}
