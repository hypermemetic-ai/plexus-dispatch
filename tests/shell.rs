//! Exercise the mounted activation over an in-memory Plexus connection with
//! a temporary stand-in executable and machine-owned configuration.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use plexus_dispatch::{Dispatch, Programs};
use plexus_dispatch::terminal::pty::{Pty, in_session};
use plexus::{Connection, PeerInterface, Server, pair};
use serde_json::{Value, json};

use std::os::unix::fs::{PermissionsExt, symlink};
use std::sync::atomic::{AtomicBool, Ordering};

struct Fixture {
    temp: tempfile::TempDir,
    dispatch: Dispatch,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let program = temp.path().join("standin");
        std::fs::write(&program, include_str!("standin.py")).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
        let second = temp.path().join("second");
        std::fs::create_dir(&second).unwrap();
        let path = temp.path().join("config.json");
        std::fs::write(&path, json!({
            "programs": {"claude": [&program, "machine argument"], "codex": [&program]},
            "folders": [temp.path(), second],
            "env": {"TERM": "xterm-256color"}
        }).to_string()).unwrap();
        let programs = Programs::load(&path).unwrap();
        Self { temp, dispatch: Dispatch::new(Box::new(Pty), programs) }
    }

    fn dir(&self) -> &str {
        self.temp.path().to_str().unwrap()
    }
}

fn connect(dispatch: Dispatch) -> Connection {
    let mut server = Server::new();
    plexus::serve(dispatch, &mut server);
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
    parse(&conn.call(&format!("dispatch.{method}"), params).await.unwrap_or_else(|e| panic!("{method}: {e}")))
}

async fn start(conn: &Connection, dir: &str) -> Value {
    call(conn, "start", json!({ "kind": "claude", "cwd": dir, "cols": 80, "rows": 24 })).await
}

async fn type_(conn: &Connection, id: &str, keys: &str) {
    let chunk = plexus::bytes::Bytes::copy_from_slice(keys.as_bytes());
    let sent = conn.call_with_byte_input("dispatch.type", json!({ "id": id }), futures::stream::iter([Ok(chunk)])).await.unwrap();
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
        let mut frames = conn.stream("dispatch.watch", json!({ "id": id })).unwrap();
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
                // Draw snapshots from an empty renderer.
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

fn gone(pid: u64) -> bool {
    let pid = pid as libc::pid_t;
    unsafe { libc::kill(-pid, 0) != 0 && libc::kill(pid, 0) != 0 }
}

#[tokio::test]
async fn standalone_loads_only_the_dispatch_launch_list() {
    let fixture = Fixture::new();
    let config = fixture.temp.path().join("config.json");
    for setting in ["AGENT_TERMINAL_CONFIG", "LOCUS_CONFIG", "PLEXUS_DISPATCH_CONFIG"] {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_plexus-dispatch"));
        command.env_clear().env(setting, &config).kill_on_drop(true);
        let (mut child, channel) = plexus::stdio::child(&mut command).unwrap();
        let (conn, driver) = Connection::new(channel, Some(Dispatch::HASH));
        tokio::spawn(driver);
        let client = Dispatch::client(conn);
        let result = client.start("claude".into(), fixture.dir().into(), None, None, None, None).await;
        if setting == "PLEXUS_DISPATCH_CONFIG" {
            let session = result.unwrap();
            assert!(session.alive);
            client.stop(session.id).await.unwrap();
        } else {
            let error = result.expect_err("a retired setting must never enable launches");
            assert_eq!(error.code(), Some("refused"), "{setting}: {error}");
            assert!(client.sessions().await.unwrap().is_empty());
        }
        drop(client);
        let status = tokio::time::timeout(Duration::from_secs(5), child.wait()).await.unwrap().unwrap();
        assert!(status.success(), "{setting}: {status}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn start_type_watch_late_resize_stop() {
    let fixture = Fixture::new();
    let conn = connect(fixture.dispatch.clone());
    let d = fixture.dir();
    let session = start(&conn, d).await;
    let id = session["id"].as_str().unwrap().to_owned();
    let pid = session["pid"].as_u64().unwrap();
    assert_eq!((session["kind"].clone(), session["cwd"].clone(), session["alive"].clone()), (json!("claude"), json!(d), json!(true)));
    assert_eq!((session["cols"].clone(), session["rows"].clone()), (json!(80), json!(24)));

    // Watching from the start: the prompt, then a command typed and its output.
    let mut first = Watch::open(&conn, &id).await;
    first.shows("ready").await;
    type_(&conn, &id, "where\r").await;
    first.shows("hi-42").await;
    first.shows(d).await;

    // A second watcher, late: its first item is the screen with the answer on it.
    let mut late = Watch::open(&conn, &id).await;
    let snap = &late.first.take().unwrap()["screen"];
    assert!(snap["text"].as_str().unwrap().contains("hi-42"), "the snapshot's text: {snap}");
    assert!(late.text().contains("hi-42"), "the snapshot drawn:\n{}", late.text());
    // `screen` says the same at once.
    assert!(call(&conn, "screen", json!({ "id": id })).await["text"].as_str().unwrap().contains("hi-42"));

    // Both see what follows; one leaving does not stop the other.
    type_(&conn, &id, "shared\r").await;
    first.shows("received=shared").await;
    late.shows("received=shared").await;
    drop(late);
    type_(&conn, &id, "still\r").await;
    first.shows("received=still").await;

    // Resize: the watcher is told, and the program sees it.
    let resized = call(&conn, "resize", json!({ "id": id, "cols": 100, "rows": 30 })).await;
    assert_eq!((resized["cols"].clone(), resized["rows"].clone()), (json!(100), json!(30)));
    type_(&conn, &id, "size\r").await;
    first.shows("30 100").await;
    assert_eq!(first.screen.screen().size(), (30, 100));

    // A job of its own process group in the session, then stop: all gone.
    type_(&conn, &id, "jobs\r").await;
    first.shows("jobs ready").await;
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
    let e = conn.call("dispatch.resize", json!({ "id": id, "cols": 90, "rows": 20 })).await.unwrap_err();
    assert_eq!(e.code(), Some("ended"), "{e}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_program_that_exits_is_reported() {
    let fixture = Fixture::new();
    let conn = connect(fixture.dispatch.clone());
    let session = start(&conn, fixture.dir()).await;
    let id = session["id"].as_str().unwrap().to_owned();
    let mut watch = Watch::open(&conn, &id).await;
    watch.shows("ready").await;
    type_(&conn, &id, "exit\r").await;
    let end = watch.ends().await;
    assert_eq!(end, json!({ "exit-code": 3 }));
    let listed = call(&conn, "sessions", json!({})).await;
    assert_eq!((listed[0]["alive"].clone(), listed[0]["exit-code"].clone()), (json!(false), json!(3)));
    assert!(call(&conn, "screen", json!({ "id": id })).await["text"].as_str().unwrap().contains("last-words"));
    let e = conn.call_with_byte_input("dispatch.type", json!({ "id": id }), futures::stream::iter([Ok(plexus::bytes::Bytes::from_static(b"x"))])).await.unwrap_err();
    assert_eq!(e.code(), Some("ended"), "{e}");
}

#[tokio::test(flavor = "current_thread")]
async fn two_sessions_listed_and_refusals() {
    let fixture = Fixture::new();
    let conn = connect(fixture.dispatch.clone());
    let d = fixture.dir();
    start(&conn, d).await;
    let second = fixture.temp.path().join("second");
    call(&conn, "start", json!({ "kind": "codex", "cwd": second, "name": "second" })).await;
    let listed = call(&conn, "sessions", json!({})).await;
    let kinds: Vec<_> = listed.as_array().unwrap().iter().map(|s| (s["kind"].clone(), s["cwd"].clone(), s["alive"].clone())).collect();
    assert_eq!(kinds, vec![(json!("claude"), json!(d), json!(true)), (json!("codex"), json!(second), json!(true))]);
    assert_eq!((listed[1]["name"].clone(), listed[1]["cols"].clone(), listed[1]["rows"].clone()), (json!("second"), json!(120), json!(40)));

    // A program name missing from the machine list is refused.
    let e = conn.call("dispatch.start", json!({ "kind": "emacs", "cwd": "/tmp" })).await.unwrap_err();
    assert_eq!(e.code(), Some("refused"), "{e}");
    let e = conn.call("dispatch.start", json!({ "kind": "claude", "cwd": "relative" })).await.unwrap_err();
    assert_eq!(e.code(), Some("no-directory"), "{e}");
    let e = conn.call("dispatch.start", json!({ "kind": "claude", "cwd": "/tmp", "cols": 5 })).await.unwrap_err();
    assert_eq!(e.code(), Some("bad-size"), "{e}");
    assert_eq!(call(&conn, "sessions", json!({})).await.as_array().unwrap().len(), 2);

    let e = conn.call("dispatch.screen", json!({ "id": "99" })).await.unwrap_err();
    assert_eq!(e.code(), Some("not-found"), "{e}");
    let missing: Vec<_> = conn.stream("dispatch.watch", json!({ "id": "99" })).unwrap().map(|f| parse(&f.unwrap())).collect().await;
    assert_eq!(missing, vec![json!({ "missing": "99" })]);

    for s in call(&conn, "sessions", json!({})).await.as_array().unwrap() {
        call(&conn, "stop", json!({ "id": s["id"] })).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_cursor_query_is_answered() {
    // A program that asks where the cursor is and waits for the answer, as
    // the agents' interfaces do, gets one with nobody at the terminal.
    let fixture = Fixture::new();
    let conn = connect(fixture.dispatch.clone());
    let session = start(&conn, fixture.dir()).await;
    let id = session["id"].as_str().unwrap().to_owned();
    let mut watch = Watch::open(&conn, &id).await;
    watch.shows("ready").await;
    type_(&conn, &id, "cursor\r").await;
    watch.shows("got[").await;
    let text = watch.text();
    assert!(text.lines().any(|l| l.ends_with("abgot[3;3")), "{text}");
    call(&conn, "stop", json!({ "id": id })).await;
}

#[tokio::test(flavor = "current_thread")]
async fn unlisted_program_and_canonical_folder_start_nothing() {
    let fixture = Fixture::new();
    let root = fixture.temp.path();
    let outside = tempfile::tempdir().unwrap();
    symlink(outside.path(), root.join("escape")).unwrap();
    let conn = connect(fixture.dispatch.clone());
    let executable = root.join("standin");
    for (kind, cwd) in [
        ("absent", root.to_path_buf()),
        (executable.to_str().unwrap(), root.to_path_buf()),
        ("claude", outside.path().to_path_buf()),
        ("claude", root.join("escape")),
        ("claude", root.join("second/../..")),
    ] {
        let err = conn.call("dispatch.start", json!({ "kind": kind, "cwd": cwd })).await.unwrap_err();
        assert_eq!(err.code(), Some("refused"), "{err}");
    }
    let empty = Programs::load(&root.join("absent.json")).unwrap();
    let disabled = connect(Dispatch::new(Box::new(Pty), empty));
    let err = disabled.call("dispatch.start", json!({ "kind": "claude", "cwd": root })).await.unwrap_err();
    assert_eq!(err.code(), Some("refused"));
    assert_eq!(call(&conn, "sessions", json!({})).await, json!([]));
    assert_eq!(call(&disabled, "sessions", json!({})).await, json!([]));
    assert!(!root.join("starts").exists());
    assert!(!outside.path().join("starts").exists());

    for extra in ["args", "env"] {
        let mut request = json!({"kind":"claude", "cwd":root});
        request[extra] = json!(["untrusted"]);
        let err = conn.call("dispatch.start", request).await.unwrap_err();
        assert_eq!(err.code(), Some("invalid-params"));
    }
    assert!(!root.join("starts").exists());

    // A symlink and .. resolving to the listed folder work. Inspect the
    // actual child's arguments and initial environment.
    symlink(root, root.join("alias")).unwrap();
    let session = call(&conn, "start", json!({
        "kind": "claude", "cwd": root.join("alias/second/..")
    })).await;
    let id = session["id"].as_str().unwrap();
    let mut reader = Watch::open(&conn, id).await;
    reader.shows("ready").await;
    type_(&conn, id, "environment\r").await;
    reader.shows("ARGS=['machine argument']").await;
    assert!(reader.text().lines().any(|s| s == "ENV=SHELL=/bin/sh|TERM=xterm-256color"), "{}", reader.text());
    assert_eq!(std::fs::read_to_string(root.join("starts")).unwrap(), "started\n");
    call(&conn, "stop", json!({ "id": id })).await;
}

#[tokio::test(flavor = "current_thread")]
async fn watch_only_denies_mutations_and_rechecks_an_open_input() {
    let fixture = Fixture::new();
    let owner = connect(fixture.dispatch.clone());
    let allowed = Arc::new(AtomicBool::new(true));
    let checked = allowed.clone();
    let device = connect(fixture.dispatch.with_write_access(move || checked.load(Ordering::SeqCst)));
    let session = start(&owner, fixture.dir()).await;
    let id = session["id"].as_str().unwrap();
    let mut screen = Watch::open(&device, id).await;
    screen.shows("ready").await;

    let (tx, input) = futures::channel::mpsc::unbounded();
    let typing = tokio::spawn(device.call_with_byte_input("dispatch.type", json!({"id": id}), input));
    tx.unbounded_send(Ok(plexus::bytes::Bytes::from_static(b"before\r"))).unwrap();
    screen.shows("received=before").await;
    allowed.store(false, Ordering::SeqCst);
    tx.unbounded_send(Ok(plexus::bytes::Bytes::from_static(b"forbidden\r"))).unwrap();
    drop(tx);
    assert_eq!(typing.await.unwrap().unwrap_err().code(), Some("refused"));

    for (method, args) in [
        ("start", json!({"kind":"claude","cwd":fixture.dir()})),
        ("write", json!({"id":id,"keys":"Zm9yYmlkZGVuDQ=="})),
        ("resize", json!({"id":id,"cols":50,"rows":20})),
        ("stop", json!({"id":id})),
    ] {
        let e = device.call(&format!("dispatch.{method}"), args).await.unwrap_err();
        assert_eq!(e.code(), Some("refused"), "{e}");
    }
    type_(&owner, id, "after\r").await;
    screen.shows("received=after").await;
    assert!(!screen.text().contains("forbidden"));
    assert_eq!(call(&device, "sessions", json!({})).await.as_array().unwrap().len(), 1);
    call(&owner, "stop", json!({"id":id})).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_late_reader_can_resume_the_same_log_by_offset() {
    let fixture = Fixture::new();
    let conn = connect(fixture.dispatch.clone());
    let session = start(&conn, fixture.dir()).await;
    let id = session["id"].as_str().unwrap();
    let mut live = Watch::open(&conn, id).await;
    live.shows("ready").await;
    type_(&conn, id, "history\r").await;
    live.shows("received=history").await;
    let offset = call(&conn, "screen", json!({"id":id})).await["offset"].as_u64().unwrap();
    type_(&conn, id, "newer\r").await;
    live.shows("received=newer").await;
    call(&conn, "resize", json!({"id":id,"cols":65,"rows":20})).await;
    type_(&conn, id, "exit\r").await;
    live.ends().await;

    let read = |after| {
        conn.stream("dispatch.watch", json!({"id":id,"after":after})).unwrap()
            .map(|item| parse(&item.unwrap())).collect::<Vec<_>>()
    };
    let all = read(0).await;
    let suffix = read(offset).await;
    assert_eq!(&all[offset as usize..], &suffix);
    assert!(suffix.iter().any(|f| f.get("resized").is_some()));
    assert_eq!(suffix.last().unwrap()["ended"]["exit-code"], 3);
    let bytes = |items: &[Value]| {
        items.iter().filter_map(|f| f.get("output"))
            .flat_map(|v| plexus_proto::bytes::decode(v.as_str().unwrap()).unwrap()).collect::<Vec<_>>()
    };
    assert!(String::from_utf8(bytes(&all[..offset as usize])).unwrap().contains("received=history"));
    assert!(String::from_utf8(bytes(&suffix)).unwrap().contains("received=newer"));
}

#[tokio::test(flavor = "current_thread")]
async fn unmarked_program_has_no_structured_items_even_with_an_agent_name() {
    let fixture = Fixture::new();
    let conn = connect(fixture.dispatch.clone());
    for name in ["claude", "codex"] {
        let session = call(&conn, "start", json!({"kind":name,"cwd":fixture.dir()})).await;
        let id = session["id"].as_str().unwrap();
        let mut screen = Watch::open(&conn, id).await;
        screen.shows("ready").await;
        type_(&conn, id, "environment\r").await;
        screen.shows("ARGS=").await;
        assert!(!screen.text().contains("--plugin-dir") && !screen.text().contains("--remote"));
        assert!(screen.text().contains("ENV=SHELL=/bin/sh|TERM=xterm-256color"));
        let mut items = conn.stream("dispatch.events", json!({"id":id})).unwrap();
        assert!(tokio::time::timeout(Duration::from_secs(1), items.next()).await.unwrap().is_none());
        call(&conn, "stop", json!({"id":id})).await;
    }
}

#[test]
fn launch_choices_exclude_plain_programs_credentials_and_arguments() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("config.json");
    let root = temp.path().canonicalize().unwrap();
    std::fs::write(
        &path,
        json!({
            "programs":{
                "shell":["/bin/sh","private argument"],
                "studio":{"agent":"claude","argv":["/bin/sh","private argument"]}
            },
            "env":{"API_TOKEN":"private value"},
            "folders":[&root]
        }).to_string()
    ).unwrap();
    let dispatch = Dispatch::new(Box::new(Pty), Programs::load(&path).unwrap());
    assert_eq!(
        json!(dispatch.launch_choices()),
        json!({"folders":[root],"agents":{"studio":"claude"}})
    );
}
