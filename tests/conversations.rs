//! Only disposable homes, mock CLIs and test registration keys are used.
#![cfg(unix)]
use futures::channel::oneshot;
use plexus_dispatch::{
    Dispatch, DispatchError, Programs,
    dispatch::{Session, Turn},
    terminal::{self, Backend, Events, Size, Snapshot, Spec, Status, Terminal},
};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{Value, json};
use std::{
    fs, io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::time::{sleep, timeout};

const A: &str = "11111111-aaaa-4000-8000-111111111111";
const B: &str = "22222222-bbbb-4000-8000-222222222222";
const C: &str = "33333333-cccc-4000-8000-333333333333";

const MOCK: &str = r#"
import json, sys, os
with open(os.path.join(os.environ["HOME"], "received"), "a", buffering=1) as log:
    args = sys.argv
    if "--resume" in args:
        print(json.dumps(["resume",args[args.index("--resume")+1]]), file=log)
    else:
        print(json.dumps(["start"]), file=log)
    for line in sys.stdin:
        text = json.loads(line)["message"]["content"][0]["text"]
        print(json.dumps(["prompt",text]), file=log)
        print(json.dumps({"type":"result","subtype":"success","result":"Answer: "+text}), flush=True)
"#;

fn host(key: u8) -> String {
    let key = Ed25519KeyPair::from_seed_unchecked(&[key; 32]).unwrap();
    let hex: String = key
        .public_key()
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    format!("key:{hex}")
}

struct Computer {
    files: tempfile::TempDir,
    key: u8,
}

impl Computer {
    fn new(key: u8) -> Self {
        let files = tempfile::tempdir().unwrap();
        let base = files.path().canonicalize().unwrap();
        let config = json!({
            "env":{"HOME":base,"OPENAI_API_KEY":"fixture-secret-value"},
            "remember_agents":true, "folders":[base],
            "programs":{"chat":{"agent":"claude","screen":false,"argv":["/usr/bin/python3","-B","-c",MOCK]}}
        });
        fs::write(files.path().join("dispatch.json"), config.to_string()).unwrap();
        Self { files, key }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.files.path().join(name)
    }

    fn load(&self) -> Dispatch {
        self.load_from(&self.path("dispatch.json"))
    }

    fn load_from(&self, config: &Path) -> Dispatch {
        Dispatch::new(
            Box::new(terminal::pty::Pty),
            Programs::load(config).unwrap(),
        )
        .with_conversation_key([self.key; 32])
        .with_harness_history(true)
        .with_conversation_scope(
            "team",
            "owner",
            &host(self.key),
            "reg-1",
            [(host(3 - self.key), "reg-1".into())].into(),
        )
    }

    async fn start(&self, d: &Dispatch) -> Session {
        d.start(
            "chat".into(),
            self.files.path().display().to_string(),
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap()
    }

    fn received(&self) -> Vec<Value> {
        fs::read_to_string(self.path("received"))
            .unwrap_or_default()
            .split_inclusive('\n')
            .filter(|s| s.ends_with('\n'))
            .map(|s| serde_json::from_str(s).unwrap())
            .collect()
    }

    async fn await_launch(&self) {
        timeout(Duration::from_secs(6), async {
            while self.received().is_empty() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    fn claude(&self, id: &str, cwd: &Path, text: &str, settled: bool) -> PathBuf {
        let rows = [
            json!({"sessionId":id,"cwd":cwd,"type":"user","message":{"role":"user","content":text}}),
            json!({"sessionId":id,"cwd":cwd,"type":"assistant","message":{"role":"assistant","content":[
                {"type":"text","text":"Original answer"},{"type":"thinking","text":"nonpublic"}]}}),
        ];
        let path = self.path(&format!(".claude/projects/test/{id}.jsonl"));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(
            &path,
            rows.iter()
                .take(if settled { 2 } else { 1 })
                .map(|v| format!("{v}\n"))
                .collect::<String>(),
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        path
    }
}

fn nonce(s: &Session, id: &str) -> String {
    format!("{}.{id}", s.destination.as_ref().unwrap())
}

async fn assign(d: &Dispatch, s: &Session, id: &str, previous: Option<&Turn>) -> Turn {
    d.assign(
        s.id.clone(),
        s.started,
        previous
            .map(|t| t.conversation.clone())
            .or_else(|| s.conversation.clone()),
        nonce(s, id),
        previous.map(|t| t.proof.clone()),
    )
    .await
    .unwrap()
}

async fn completed(d: &Dispatch, id: &str) -> Turn {
    timeout(Duration::from_secs(6), async {
        loop {
            let t = d.delivery(id.to_owned()).await.unwrap();
            if t.status == "complete" {
                break t;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn signed_handoffs_are_local_to_the_executing_registration_and_survive_reconnect() {
    let studio = Computer::new(1);
    let laptop = Computer::new(2);
    let left = studio.load();
    let right = laptop.load();
    let first = studio.start(&left).await;
    let second = laptop.start(&right).await;
    assert_ne!(first.conversation, second.conversation);
    let assignment = assign(&left, &first, A, None).await;
    let again = assign(&left, &first, A, None).await;
    assert_eq!(again.turn, assignment.turn);
    assert_eq!(assignment.status, "assigned");
    assert_eq!(
        left.delivery(nonce(&first, A)).await.unwrap().turn,
        assignment.turn
    );
    let payload = "Studio draft";
    let (one, retry) = tokio::join!(
        left.submit(assignment.turn.clone(), payload.into()),
        left.submit(assignment.turn.clone(), payload.into()),
    );
    assert_eq!(one.unwrap().turn, retry.unwrap().turn);
    let done = completed(&left, &assignment.turn).await;
    assert!(done.until.unwrap() > done.from);
    assert_eq!(done.reply.as_deref(), Some("Answer: Studio draft"));
    assert_eq!(
        studio.received(),
        [json!(["start"]), json!(["prompt", payload])]
    );
    assert!(
        left.submit(done.turn.clone(), "other input".into())
            .await
            .is_err()
    );
    assert!(
        right
            .assign(
                second.id.clone(),
                second.started,
                Some(done.conversation.clone()),
                nonce(&first, A),
                Some(done.proof.clone())
            )
            .await
            .is_err()
    );
    assert!(
        right
            .assign(
                second.id.clone(),
                second.started,
                Some(done.conversation.clone()),
                nonce(&second, B),
                Some(format!("{}x", done.proof))
            )
            .await
            .is_err()
    );
    assert!(
        right
            .assign(
                second.id.clone(),
                second.started,
                Some(done.conversation.clone()),
                nonce(&second, B),
                None
            )
            .await
            .is_err()
    );
    let stale = right.with_conversation_scope(
        "team",
        "owner",
        &host(2),
        "reg-1",
        [(host(1), "different".into())].into(),
    );
    assert!(
        stale
            .assign(
                second.id.clone(),
                second.started,
                Some(done.conversation.clone()),
                nonce(&second, B),
                Some(done.proof.clone())
            )
            .await
            .is_err()
    );
    let remote = assign(&right, &second, B, Some(&done)).await;
    assert_eq!(remote.conversation, done.conversation);
    assert_eq!(remote.sequence, done.sequence + 1);
    let audit = right
        .thread(done.conversation.clone(), None, 20)
        .await
        .unwrap();
    assert_eq!(audit.turns.len(), 1);
    assert!(!serde_json::to_string(&audit).unwrap().contains(payload));
    assert!(
        right
            .submit(done.turn.clone(), payload.into())
            .await
            .is_err()
    );
    assert!(right.delivery(done.turn.clone()).await.is_err());
    left.replicate(remote.proof.clone()).await.unwrap();
    right
        .submit(remote.turn.clone(), "Reviewed context".into())
        .await
        .unwrap();
    let replied = completed(&right, &remote.turn).await;
    left.replicate(replied.proof.clone()).await.unwrap();
    left.replicate(remote.proof.clone()).await.unwrap();
    let summary = left.threads().await.unwrap().remove(0);
    assert!(summary.shared && !summary.current);
    assert!(
        left.submit(replied.turn.clone(), "Reviewed context".into())
            .await
            .is_err()
    );
    assert!(
        left.assign(
            first.id.clone(),
            first.started,
            Some(done.conversation.clone()),
            nonce(&first, C),
            None
        )
        .await
        .is_err()
    );
    let back = assign(&left, &first, C, Some(&replied)).await;
    assert_eq!(back.sequence, replied.sequence + 1);
    left.submit(back.turn.clone(), "Back on Studio".into())
        .await
        .unwrap();
    completed(&left, &back.turn).await;
    assert_eq!(
        laptop.received(),
        [json!(["start"]), json!(["prompt", "Reviewed context"])]
    );
    let page = left
        .thread(done.conversation.clone(), None, 1)
        .await
        .unwrap();
    assert_eq!(page.turns[0].turn, back.turn);
    let prior = left
        .thread(done.conversation.clone(), page.previous, 1)
        .await
        .unwrap();
    assert_eq!(prior.turns[0].turn, done.turn);
    assert!(prior.previous.is_none());
    left.stop(first.id.clone()).await.unwrap();
    right.stop(second.id.clone()).await.unwrap();
    drop(left);
    let reopened = studio.load();
    assert_eq!(
        reopened.delivery(nonce(&first, A)).await.unwrap().status,
        "complete"
    );
    assert_eq!(
        reopened
            .submit(done.turn.clone(), payload.into())
            .await
            .unwrap()
            .status,
        "complete"
    );
    assert_eq!(studio.received().len(), 3);
    let unregistered = reopened.with_conversation_scope(
        "team",
        "owner",
        &host(1),
        "re-enrolled",
        Default::default(),
    );
    assert!(unregistered.delivery(done.turn).await.is_err());
    assert!(
        unregistered
            .thread(done.conversation, None, 30)
            .await
            .unwrap()
            .turns
            .is_empty()
    );
}

#[tokio::test]
async fn linked_home_preserves_a_legacy_session_and_its_first_handoff() {
    let computer = Computer::new(1);
    let alias = tempfile::tempdir().unwrap();
    let home = alias.path().join("home");
    std::os::unix::fs::symlink(computer.files.path(), &home).unwrap();
    // An earlier failed open left an empty owner-only file on this host.
    let storage = computer.path("dispatch-conversations");
    fs::create_dir(&storage).unwrap();
    fs::set_permissions(&storage, fs::Permissions::from_mode(0o700)).unwrap();
    let db = storage.join("history.db");
    fs::File::create(&db).unwrap();
    fs::set_permissions(&db, fs::Permissions::from_mode(0o600)).unwrap();

    let dispatch = computer.load_from(&home.join("dispatch.json"));
    let first = computer.start(&dispatch).await;
    let original = dispatch.threads().await.unwrap().remove(0);
    assert_eq!(original.sequence, 0);
    assert_eq!(first.conversation.as_ref(), Some(&original.conversation));
    assert!(first.destination.is_some());
    let next = computer.start(&dispatch).await;
    let assigned = dispatch
        .assign(
            next.id.clone(),
            next.started,
            first.conversation.clone(),
            nonce(&next, A),
            Some(original.proof),
        )
        .await
        .unwrap();
    assert_eq!(assigned.conversation, original.conversation);
    assert_eq!(assigned.sequence, 1);
    assert_ne!(assigned.session, first.id);
    dispatch
        .submit(assigned.turn.clone(), "Next agent".into())
        .await
        .unwrap();
    completed(&dispatch, &assigned.turn).await;
    assert_eq!(
        computer
            .received()
            .iter()
            .filter(|m| m[0] == "prompt")
            .count(),
        1
    );
    dispatch.stop(next.id).await.unwrap();
    dispatch.stop(first.id).await.unwrap();
    drop(dispatch);

    // Reopen using the physical path. Both handles must still agree.
    let reopened = computer.load_from(&computer.path("dispatch.json").canonicalize().unwrap());
    let records = reopened.threads().await.unwrap();
    assert_eq!(records.len(), 2);
    assert!(
        records
            .iter()
            .all(|r| r.conversation == original.conversation)
    );
    assert_eq!(
        reopened.delivery(assigned.turn).await.unwrap().status,
        "complete"
    );
}

#[tokio::test]
async fn never_follow_a_link_in_place_of_conversation_storage() {
    use std::os::unix::fs::symlink;
    let computer = Computer::new(1);
    let storage = computer.path("dispatch-conversations");
    let other = computer.path("other");
    fs::create_dir(&other).unwrap();
    fs::set_permissions(&other, fs::Permissions::from_mode(0o700)).unwrap();
    symlink(&other, &storage).unwrap();
    assert!(computer.load().threads().await.is_err());
    assert!(!other.join("history.db").exists());

    fs::remove_file(&storage).unwrap();
    fs::create_dir(&storage).unwrap();
    fs::set_permissions(&storage, fs::Permissions::from_mode(0o700)).unwrap();
    let sentinel = other.join("private");
    fs::File::create(&sentinel).unwrap();
    fs::set_permissions(&sentinel, fs::Permissions::from_mode(0o600)).unwrap();
    symlink(&sentinel, storage.join("history.db")).unwrap();
    assert!(computer.load().threads().await.is_err());
    assert_eq!(fs::metadata(sentinel).unwrap().len(), 0);
}

#[tokio::test]
async fn legacy_baseline_and_ownership_do_not_grant_input_or_leak_protected_fields() {
    let studio = Computer::new(1);
    let laptop = Computer::new(2);
    let left = studio.load();
    let right = laptop.load();
    let origin = studio.start(&left).await;
    let target = laptop.start(&right).await;
    let baseline = left.threads().await.unwrap().remove(0);
    assert_eq!(baseline.sequence, 0);
    let t = right
        .assign(
            target.id.clone(),
            target.started,
            origin.conversation.clone(),
            nonce(&target, A),
            Some(baseline.proof),
        )
        .await
        .unwrap();
    let reader = right
        .with_history_read_access(|| true)
        .with_write_access(|| false);
    assert_eq!(
        reader.delivery(t.turn.clone()).await.unwrap().status,
        "assigned"
    );
    assert!(
        reader
            .submit(t.turn.clone(), "do not send".into())
            .await
            .is_err()
    );
    assert!(reader.sessions()[0].destination.is_none());
    assert!(
        reader
            .assign(
                target.id.clone(),
                target.started,
                origin.conversation,
                nonce(&target, B),
                None
            )
            .await
            .is_err()
    );
    let unrelated = right.with_harness_history(false);
    assert!(unrelated.threads().await.is_err());
    assert!(
        unrelated
            .thread(t.conversation.clone(), None, 30)
            .await
            .is_err()
    );
    assert!(unrelated.sessions()[0].conversation.is_none());
    let calls = AtomicUsize::new(0);
    let lost = right.with_history_read_access(move || calls.fetch_add(1, Ordering::SeqCst) == 0);
    assert!(matches!(
        lost.delivery(t.turn.clone()).await,
        Err(DispatchError::Refused(_))
    ));
    right
        .submit(t.turn.clone(), "Look /tmp/private-session/image.png".into())
        .await
        .unwrap();
    let delivered = completed(&right, &t.turn).await;
    let public = serde_json::to_string(&delivered).unwrap();
    assert!(!public.contains("/tmp/private-session"));
    assert!(!public.contains("fixture-secret-value"));
    assert!(!public.contains(&laptop.files.path().display().to_string()));
    assert_eq!(delivered.prompt, "Look [local file]");
    left.stop(origin.id).await.unwrap();
    right.stop(target.id).await.unwrap();
}

#[tokio::test]
async fn continuation_is_explicit_deduplicated_and_private_even_through_session_apis() {
    let computer = Computer::new(1);
    let dir = computer.files.path();
    let file = computer.claude(A, dir, "Original question", true);
    computer.claude(B, dir, "Unsettled", false);
    computer.claude(C, Path::new("/unlisted/private"), "Wrong project", true);
    let owner = computer.load();
    let rows = owner.history(None, None, 10).await.unwrap().sessions;
    let saved = rows
        .iter()
        .find(|s| s.title == "Original question")
        .unwrap();
    assert!(saved.resumable);
    for blocked in rows.iter().filter(|s| !s.resumable) {
        assert!(blocked.reason.is_some());
        assert!(owner.adopt(blocked.reference.clone()).await.is_err());
    }
    for unknown in [A, file.to_str().unwrap(), "../test"] {
        assert!(owner.adopt(unknown.to_owned()).await.is_err());
    }
    let reader = owner
        .with_history_read_access(|| true)
        .with_write_access(|| false);
    assert_eq!(
        reader
            .conversation(saved.reference.clone(), None, 10)
            .await
            .unwrap()
            .messages
            .len(),
        2
    );
    assert!(reader.adopt(saved.reference.clone()).await.is_err());
    assert!(computer.received().is_empty());
    let (a, b) = tokio::join!(
        owner.adopt(saved.reference.clone()),
        owner.adopt(saved.reference.clone())
    );
    let session = a.unwrap();
    assert_eq!(session.id, b.unwrap().id);
    computer.await_launch().await;
    assert_eq!(computer.received(), [json!(["resume", A])]);
    assert_ne!(session.id, A);
    assert_eq!(owner.sessions().len(), 1);
    assert_eq!(
        owner.history(None, None, 10).await.unwrap().sessions.len(),
        2
    );
    let prior = reader
        .thread(session.conversation.clone().unwrap(), None, 10)
        .await
        .unwrap();
    assert_eq!(prior.turns.len(), 1);
    assert_eq!(prior.turns[0].prompt, "Original question");
    assert_eq!(prior.turns[0].reply.as_deref(), Some("Original answer"));
    let public = serde_json::to_string(&prior).unwrap();
    for private in [A, "nonpublic", ".jsonl", ".claude"] {
        assert!(!public.contains(private));
    }
    let other = owner.with_harness_history(false);
    assert!(other.sessions().is_empty());
    assert!(other.events(session.id.clone(), None).is_err());
    assert!(
        other
            .messages(session.id.clone(), session.started, None, 10)
            .is_err()
    );
    assert!(other.stop(session.id.clone()).await.is_err());
    let turn = assign(&owner, &session, B, None).await;
    assert_eq!(turn.sequence, 2);
    owner
        .submit(turn.turn.clone(), "Follow-up".into())
        .await
        .unwrap();
    completed(&owner, &turn.turn).await;
    owner.stop(session.id.clone()).await.unwrap();
    drop(owner);
    let reopened = computer.load();
    assert_eq!(reopened.sessions()[0].conversation, session.conversation);
    assert_eq!(reopened.threads().await.unwrap().len(), 1);
    assert!(
        reopened
            .with_harness_history(false)
            .start(
                format!("resume:{}", session.id),
                String::new(),
                None,
                None,
                None,
                None
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn codex_continues_the_discovered_native_id_without_sending_any_input() {
    let computer = Computer::new(1);
    let base = computer.files.path();
    let server = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/restore_standin.py");
    let config = json!({
        "env":{"HOME":base, "STANDIN_THREAD_ID":A, "STANDIN_REPORT":computer.path("report.json")},
        "folders":[base],"programs":{"code":{"agent":"codex","argv":["/usr/bin/python3","-B",server]}}
    });
    fs::write(computer.path("dispatch.json"), config.to_string()).unwrap();
    let folder = computer.path(".codex/sessions");
    fs::create_dir_all(&folder).unwrap();
    let path = folder.join(format!("rollout-{A}.jsonl"));
    let data = [
        json!({"type":"session_meta","payload":{"id":A,"cwd":base,"source":"cli"}}),
        json!({"type":"event_msg","payload":{"type":"user_message","message":"Hello"}}),
        json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Hello"}]}}),
        json!({"type":"event_msg","payload":{"type":"agent_message","message":"World"}}),
    ];
    fs::write(
        &path,
        data.iter().map(|v| format!("{v}\n")).collect::<String>(),
    )
    .unwrap();
    let owner = computer.load();
    let row = owner
        .history(None, None, 10)
        .await
        .unwrap()
        .sessions
        .remove(0);
    assert!(row.resumable);
    let session = owner.adopt(row.reference).await.unwrap();
    timeout(Duration::from_secs(6), async {
        while !computer.path("code").exists() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let actual = fs::read_to_string(computer.path("code")).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&actual).unwrap(),
        json!(["resume", A, false])
    );
    assert_eq!(
        owner
            .thread(session.conversation.clone().unwrap(), None, 30)
            .await
            .unwrap()
            .turns
            .len(),
        1
    );
    owner.stop(session.id).await.unwrap();
    let reopened = computer.load();
    assert_eq!(reopened.sessions().len(), 1);
    assert!(
        reopened
            .history(None, None, 10)
            .await
            .unwrap()
            .sessions
            .is_empty()
    );
}

// The child may already have consumed an attempted PTY write when the
// transport fails. A retry or restart must never issue a second write.
#[derive(Clone)]
struct LostAck(Arc<AtomicUsize>, Arc<AtomicBool>);
impl Backend for LostAck {
    fn start(&self, _: Spec) -> io::Result<Box<dyn Terminal>> {
        Ok(Box::new(self.clone()))
    }
}
impl Terminal for LostAck {
    fn pid(&self) -> Option<u32> {
        None
    }
    fn size(&self) -> Size {
        Size {
            cols: 120,
            rows: 40,
        }
    }
    fn status(&self) -> Status {
        if self.1.load(Ordering::SeqCst) {
            Status::Ended {
                code: None,
                signal: None,
            }
        } else {
            Status::Running
        }
    }
    fn on_exit(&self, _: Box<dyn FnOnce() + Send>) {}
    fn snapshot(&self) -> Snapshot {
        unreachable!()
    }
    fn watch(&self, _: Option<u64>) -> (Option<Snapshot>, Events) {
        unreachable!()
    }
    fn write(&self, _: Vec<u8>) -> io::Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(io::ErrorKind::BrokenPipe.into())
    }
    fn resize(&self, _: Size) -> io::Result<()> {
        Ok(())
    }
    fn stop(&self) -> oneshot::Receiver<Status> {
        self.1.store(true, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        let _ = tx.send(self.status());
        rx
    }
}

#[tokio::test]
async fn uncertain_claim_is_durable_and_never_replayed() {
    let machine = Computer::new(1);
    let config = machine.path("dispatch.json");
    fs::write(
        &config,
        json!({"folders":[machine.files.path()],"env":{"HOME":machine.files.path()},
        "programs":{"chat":{"argv":["/bin/true"],"agent":"claude"}}})
        .to_string(),
    )
    .unwrap();
    let backend = LostAck(Arc::default(), Arc::default());
    let dispatch = || {
        Dispatch::new(Box::new(backend.clone()), Programs::load(&config).unwrap())
            .with_harness_history(true)
    };
    let first = dispatch();
    let session = machine.start(&first).await;
    let assigned = assign(&first, &session, A, None).await;
    let receipt = first
        .submit(assigned.turn.clone(), "one command".into())
        .await
        .unwrap();
    assert_eq!(receipt.status, "uncertain");
    drop(first);
    let reopened = dispatch();
    for _ in 0..2 {
        assert_eq!(
            reopened
                .submit(assigned.turn.clone(), "one command".into())
                .await
                .unwrap()
                .status,
            "uncertain"
        );
    }
    assert_eq!(backend.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        reopened.delivery(nonce(&session, A)).await.unwrap().status,
        "uncertain"
    );
}

#[tokio::test]
async fn opting_out_of_remembered_agents_keeps_only_explicit_conversations_manual() {
    let computer = Computer::new(1);
    let path = computer.path("dispatch.json");
    let mut config: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    config["remember_agents"] = false.into();
    fs::write(path, config.to_string()).unwrap();
    let owner = computer.load();
    let ordinary = computer.start(&owner).await;
    let explicit = computer.start(&owner).await;
    let t = assign(&owner, &explicit, A, None).await;
    owner
        .submit(t.turn.clone(), "Keep this".into())
        .await
        .unwrap();
    completed(&owner, &t.turn).await;
    for id in [ordinary.id, explicit.id.clone()] {
        owner.stop(id).await.unwrap();
    }
    drop(owner);
    let reopened = computer.load();
    assert_eq!(reopened.restore_agents().await, 0);
    assert_eq!(reopened.sessions().len(), 1);
    assert_eq!(reopened.sessions()[0].id, explicit.id);
    let old = reopened.delivery(t.turn).await.unwrap();
    assert_eq!((old.from, old.until), (0, Some(0)));
    assert!(reopened.with_harness_history(false).sessions().is_empty());
}

#[tokio::test]
async fn changed_or_locked_files_never_become_another_launch() {
    let computer = Computer::new(1);
    let path = computer.claude(A, computer.files.path(), "Initial", true);
    let owner = computer.load();
    let saved = owner
        .history(None, None, 10)
        .await
        .unwrap()
        .sessions
        .remove(0);
    let locked = fs::File::open(&path).unwrap();
    locked.try_lock().unwrap();
    assert!(owner.adopt(saved.reference.clone()).await.is_err());
    drop(locked);
    fs::rename(&path, computer.path("moved")).unwrap();
    computer.claude(A, computer.files.path(), "Replaced", true);
    assert!(owner.adopt(saved.reference).await.is_err());
    assert!(owner.sessions().is_empty());
    assert!(computer.received().is_empty());
}
