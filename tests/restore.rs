//! Exit a private host without cleanup, then inspect harness launches and input after recovery.
//! Nothing here uses an installed agent, home directory or provider.
#![cfg(unix)]

use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use futures::StreamExt;
use plexus_dispatch::{
    Dispatch, DispatchError, ModelAvailability, Programs, ProviderAccess, ProviderStatus,
    dispatch::{AgentInput, AgentResponse, LaunchOptions, Session},
    terminal::pty::Pty,
};
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

const CODEX_THREAD: &str = "11111111-aaaa-4000-8000-111111111111";
const OLD_ID: &str = "22222222-bbbb-4000-8000-222222222222";
const OLD_NATIVE: &str = "33333333-cccc-4000-8000-333333333333";
const KINDS: [&str; 3] = ["code", "chat", "interactive"];

struct Host(PathBuf);

impl Host {
    fn configure(&self, settings: Value) {
        let agent = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/restore_standin.py");
        let argv = json!(["/usr/bin/python3", "-B", agent]);
        let mut config = json!({
            "remember_agents": true, "folders":[self.0],
            "env":{"HOME":self.0,"STANDIN_THREAD_ID":CODEX_THREAD,"STANDIN_REPORT":self.0.join("server.json")},
            "programs":{
                "code":{"argv":argv,"agent":"codex"},
                "interactive":{"argv":argv,"agent":"claude"},
                "chat":{"argv":argv,"agent":"claude","screen":false,
                    "models":[{"id":"team/writer","provider":"team","profile":"studio",
                        "access":"delegated","efforts":["high"],"argument":"local-alias"}]}
            }
        });
        config
            .as_object_mut()
            .unwrap()
            .extend(settings.as_object().unwrap().clone());
        fs::write(self.0.join("dispatch.json"), config.to_string()).unwrap();
    }

    fn local(&self) -> Dispatch {
        let programs = Programs::load(&self.0.join("dispatch.json")).unwrap();
        Dispatch::new(Box::new(Pty), programs)
    }

    fn load(&self) -> Dispatch {
        Self::authorize(&self.local())
    }

    fn authorize(local: &Dispatch) -> Dispatch {
        local
            .with_provider_access(|_| {
                Ok(ProviderStatus {
                    availability: ModelAvailability::Ready,
                    revision: "authorized".into(),
                })
            })
            .with_provider_env(|request| {
                assert_eq!(request.access, ProviderAccess::Delegated);
                assert_eq!(request.profile, "studio");
                assert_eq!(request.harness, "claude");
                Ok([("ANTHROPIC_API_KEY".into(), "fixture-only".into())].into())
            })
    }

    async fn start(&self, d: &Dispatch, kind: &str) -> Session {
        let cwd = self.0.display().to_string();
        let options = if kind == "chat" {
            let choice = d
                .catalog(kind.into(), cwd.clone())
                .await
                .unwrap()
                .models
                .remove(0);
            Some(LaunchOptions {
                model: Some(choice.id),
                selection: Some(choice.selection),
                effort: Some("high".into()),
                mode: Some("plan".into()),
            })
        } else {
            None
        };
        let session = d
            .start(kind.into(), cwd, None, None, None, options)
            .await
            .unwrap();
        // Wait for the observer to identify its thread before exercising an immediate exit.
        if kind == "code" {
            timeout(Duration::from_secs(6), async {
                while !self.path(&session.id).exists() {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("Codex observer checkpoint");
        }
        session
    }

    fn path(&self, id: &str) -> PathBuf {
        self.0.join("agent-sessions").join(id)
    }

    fn record(&self, id: &str) -> Value {
        serde_json::from_slice(&fs::read(self.path(id)).unwrap()).unwrap()
    }

    fn received(&self, kind: &str) -> Vec<Value> {
        fs::read_to_string(self.0.join(kind))
            .unwrap_or_default()
            .split_inclusive('\n')
            .filter(|line| line.ends_with('\n'))
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    async fn prompt(&self, d: &Dispatch, session: &Session, text: &str) {
        let kind = &session.kind;
        d.send(session.id.clone(), AgentInput::Prompt(text.into()))
            .await
            .unwrap();
        timeout(Duration::from_secs(6), async {
            while !self.received(kind).contains(&json!(["prompt", text])) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing {kind} delivery: {:?}", self.received(kind)));
    }
}

async fn resume(d: &Dispatch, id: &str) -> Session {
    d.start(format!("resume:{id}"), String::new(), None, None, None, None)
        .await
        .unwrap()
}

#[tokio::test]
async fn active_agents_survive_host_loss() {
    const CHILD: &str = "DISPATCH_TEST_CRASH_HOST";
    if let Some(root) = env::var_os(CHILD) {
        let host = Host(root.into());
        let d = host.load();
        for kind in KINDS {
            let session = host.start(&d, kind).await;
            host.prompt(&d, &session, "first").await;
            assert_eq!(host.record(&session.id)["started"], session.started);
        }
        // Exit without running Dispatch destructors or terminal exit callbacks.
        std::process::exit(0);
    }
    let dir = tempfile::tempdir().unwrap();
    let host = Host(dir.path().canonicalize().unwrap());
    host.configure(json!({}));
    let child = Command::new(env::current_exe().unwrap())
        .args(["--exact", "active_agents_survive_host_loss", "--nocapture"])
        .env_clear()
        .env(CHILD, &host.0)
        .env("TMPDIR", &host.0)
        .output()
        .unwrap();
    assert!(child.status.success(), "failed to start fixture host: {child:?}");

    let local = host.local();
    let before = local.sessions();
    assert_eq!(before.len(), KINDS.len());
    let profiled = before.iter().find(|session| !session.screen).unwrap();
    let checkpoint = host.record(&profiled.id);
    assert!(profiled.choice.is_none());
    assert_eq!(local.with_write_access(|| false).restore_local_agents().await, 0);
    let (a, b) = tokio::join!(local.restore_local_agents(), local.restore_local_agents());
    assert_eq!(a + b, KINDS.len() - 1);
    assert_eq!(local.restore_local_agents().await, 0);
    let waiting = local.sessions().into_iter().find(|s| !s.alive).unwrap();
    assert_eq!(waiting.id, profiled.id);
    assert_eq!(host.record(&waiting.id), checkpoint);
    assert_eq!(
        host.received("chat").len(),
        2,
        "a local login cannot use a delegated route"
    );

    let d = Host::authorize(&local);
    assert_eq!(d.with_write_access(|| false).restore_agents().await, 0);
    // A terminal writer can arrive before the writer who owns this profile.
    let unrelated_writer = d.with_provider_access(|_| {
        Ok(ProviderStatus {
            availability: ModelAvailability::SignInRequired,
            revision: String::new(),
        })
    });
    assert_eq!(unrelated_writer.restore_agents().await, 0);
    assert_eq!(host.record(&waiting.id), checkpoint);
    assert_eq!(host.received("chat").len(), 2);

    let other = d.clone();
    let (a, b, c) = tokio::join!(
        d.restore_agents(),
        other.restore_agents(),
        local.restore_local_agents()
    );
    assert_eq!(a + b, 1);
    assert_eq!(c, 0);
    assert_eq!(d.restore_agents().await, 0);
    let live = d.sessions();
    assert_eq!(live.len(), KINDS.len());
    for saved in before {
        assert!(!saved.alive);
        let session = live.iter().find(|s| s.id == saved.id).unwrap();
        assert!(session.alive);
        assert_eq!(session.started, saved.started);
        assert_eq!(session.cwd, saved.cwd);
        assert_eq!(session.agent, saved.agent);
        let kind = &session.kind;
        assert!(KINDS.contains(&kind.as_str()));
        assert_eq!(session.screen, kind != "chat");
        assert_eq!(session.screen, saved.screen);
        if kind == "chat" {
            let choice = session.choice.as_ref().unwrap();
            assert_eq!(choice.binding, checkpoint["choice"]["binding"]);
            assert_ne!(choice.selection, checkpoint["choice"]["selection"]);
            let options = session.options.as_ref().unwrap();
            assert_eq!(options.mode.as_deref(), Some("plan"));
            assert_eq!(options.effort.as_deref(), Some("high"));
            assert_eq!(options.model.as_deref(), Some("team/writer"));
        }
        // A follow-up is a barrier: a replay or extra launch would appear before it.
        host.prompt(&d, session, "next").await;
        let record = host.record(&session.id);
        let native = &record["native"];
        assert_ne!(native, &session.id);
        assert_eq!(record["running"], true);
        let delegated = kind == "chat";
        assert_eq!(
            host.received(kind),
            [
                json!(["start", native, delegated]),
                json!(["prompt", "first"]),
                json!(["resume", native, delegated]),
                json!(["prompt", "next"]),
            ]
        );
        assert!(!d.stop(session.id.clone()).await.unwrap().alive);
        assert_eq!(host.record(&session.id)["running"], false);
    }
    let next = host.load();
    assert_eq!(next.restore_agents().await, 0);
    assert_eq!(next.sessions().len(), KINDS.len());
    assert!(
        next.sessions()
            .iter()
            .all(|s| !s.alive && s.kind == format!("resume:{}", s.id))
    );
}

#[tokio::test]
async fn ordinary_exits_and_legacy_handles_wait_for_manual_resume() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host(dir.path().canonicalize().unwrap());
    host.configure(json!({}));
    let d = host.load();
    for kind in KINDS {
        let session = host.start(&d, kind).await;
        let events = d.events(session.id.clone(), None).unwrap();
        host.prompt(&d, &session, "exit").await;
        let last = timeout(Duration::from_secs(6), events.collect::<Vec<_>>())
            .await
            .unwrap();
        assert!(matches!(
            last.last().unwrap().response,
            AgentResponse::RunEnded {
                exit_code: Some(0),
                ..
            }
        ));
        assert_eq!(host.record(&session.id)["running"], false);
    }
    let legacy = json!({"id":OLD_ID,"native":OLD_NATIVE,"kind":"chat","agent":"claude",
        "cwd":host.0,"started":12345,"options":null,"route":null,"choice":null});
    fs::write(host.path(OLD_ID), legacy.to_string()).unwrap();
    let next = host.load();
    assert_eq!(next.restore_agents().await, 0);
    assert_eq!(next.sessions().len(), KINDS.len() + 1);
    assert_eq!(host.record(OLD_ID), legacy);
    let resumed = resume(&next, OLD_ID).await;
    assert_eq!(resumed.id, OLD_ID);
    assert_eq!(resumed.started, 12345);
    host.prompt(&next, &resumed, "manual").await;
    assert_eq!(host.received("chat")[2], json!(["resume", OLD_NATIVE, false]));
    next.stop(resumed.id).await.unwrap();
}

#[tokio::test]
async fn changed_provider_revision_cannot_fall_back_or_consume_a_handle() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host(dir.path().canonicalize().unwrap());
    host.configure(json!({}));
    let d = host.load();
    let session = host.start(&d, "chat").await;
    host.prompt(&d, &session, "first").await;
    let mut checkpoint = host.record(&session.id);
    d.stop(session.id.clone()).await.unwrap();
    // Restore the pre-stop bytes so the next host sees an interrupted launch.
    fs::write(host.path(&session.id), checkpoint.to_string()).unwrap();

    let same = host.load();
    let changed = same.with_provider_access(|_| {
        Ok(ProviderStatus {
            availability: ModelAvailability::Ready,
            revision: "different".into(),
        })
    });
    assert_eq!(changed.restore_agents().await, 0);
    checkpoint["running"] = json!(false);
    assert_eq!(host.record(&session.id), checkpoint);
    assert_eq!(changed.sessions().len(), 1);
    assert!(changed.sessions()[0].choice.is_none());
    assert!(matches!(
        changed
            .start(
                format!("resume:{}", session.id),
                String::new(),
                None,
                None,
                None,
                None
            )
            .await,
        Err(DispatchError::Refused(_))
    ));
    assert_eq!(same.restore_agents().await, 0);
    assert_eq!(host.load().restore_agents().await, 0);
    let reopened = resume(&same, &session.id).await;
    host.prompt(&same, &reopened, "authorized").await;
    assert_eq!(host.received("chat").len(), 4);
    assert_eq!(reopened.choice.unwrap().binding, session.choice.unwrap().binding);
    same.stop(reopened.id).await.unwrap();
}

#[tokio::test]
async fn failed_launch_leaves_one_manual_handle_and_other_agents_still_restart() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host(dir.path().canonicalize().unwrap());
    host.configure(json!({}));
    let first = host.load();
    let code = host.start(&first, "code").await;
    let chat = host.start(&first, "chat").await;
    let mut original = host.record(&code.id);
    let report: Value = serde_json::from_slice(&fs::read(host.0.join("server.json")).unwrap()).unwrap();
    let socket = Path::new(report["socket"].as_str().unwrap());
    assert!(socket.exists());
    drop(first);
    // Graceful host teardown kills its child processes too. Wait for the
    // cleanup callback before inspecting the persisted restart intent.
    timeout(Duration::from_secs(6), async {
        while socket.exists() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(host.record(&code.id), original);

    let offline = host.0.join("offline");
    fs::write(&offline, []).unwrap();
    // A malformed neighbor cannot prevent the remaining records from loading.
    fs::write(host.path(OLD_ID), b"{").unwrap();
    let next = host.load();
    assert_eq!(next.sessions().len(), 2);
    assert_eq!(next.restore_agents().await, 1);
    original["running"] = json!(false);
    assert_eq!(host.record(&code.id), original);
    assert_eq!(next.sessions().iter().find(|s| s.alive).unwrap().id, chat.id);
    next.stop(chat.id).await.unwrap();
    fs::remove_file(offline).unwrap();
    assert_eq!(next.restore_agents().await, 0);
    let later = host.load();
    assert_eq!(later.restore_agents().await, 0);
    let manual = resume(&later, &code.id).await;
    host.prompt(&later, &manual, "retried").await;
    assert_eq!(host.record(&code.id)["native"], CODEX_THREAD);
    later.stop(code.id).await.unwrap();
}

#[tokio::test]
async fn restart_and_persistence_switches_are_independent() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host(dir.path().canonicalize().unwrap());
    host.configure(json!({"remember_agents":false}));
    let no_memory = host.load();
    let transient = host.start(&no_memory, "chat").await;
    no_memory.stop(transient.id).await.unwrap();
    assert!(!host.0.join("agent-sessions").exists());

    host.configure(json!({"restart_agents":false}));
    let d = host.load();
    let record = json!({"id":OLD_ID,"native":OLD_NATIVE,"kind":"chat","agent":"claude",
        "cwd":host.0,"started":12345,"running":true});
    fs::write(host.path(OLD_ID), record.to_string()).unwrap();
    drop(d);
    let manual = host.load();
    assert_eq!(manual.restore_agents().await, 0);
    assert_eq!(manual.sessions()[0].kind, format!("resume:{OLD_ID}"));
    let reopened = resume(&manual, OLD_ID).await;
    assert_eq!(reopened.started, 12345);
    assert_eq!(host.record(OLD_ID)["running"], false);
    manual.stop(reopened.id).await.unwrap();
}

#[tokio::test]
async fn opting_out_at_startup_retires_previous_restart_requests() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host(dir.path().canonicalize().unwrap());
    host.configure(json!({"restart_agents":true}));
    let first = host.load();
    let mut sessions = Vec::new();
    for kind in ["interactive", "chat"] {
        let session = host.start(&first, kind).await;
        host.prompt(&first, &session, "first").await;
        let record = host.record(&session.id);
        assert_eq!(record["running"], true);
        sessions.push((session, record));
    }
    drop(first);

    host.configure(json!({"remember_agents":true, "restart_agents":false}));
    let disabled = host.local();
    // Loading settings or connecting a viewer must not consume restart intent.
    assert_eq!(
        disabled.with_write_access(|| false).restore_local_agents().await,
        0
    );
    for (session, original) in &sessions {
        assert_eq!(&host.record(&session.id), original);
    }
    assert_eq!(disabled.restore_local_agents().await, 0);
    for (session, original) in &sessions {
        let mut expected = original.clone();
        expected["running"] = json!(false);
        assert_eq!(host.record(&session.id), expected);
    }
    drop(disabled);

    host.configure(json!({"restart_agents":true}));
    let enabled = host.load();
    assert_eq!(enabled.restore_local_agents().await, 0);
    assert_eq!(enabled.restore_agents().await, 0);
    assert_eq!(enabled.sessions().len(), sessions.len());
    assert!(enabled.sessions().iter().all(|s| !s.alive));
    for (session, original) in sessions {
        assert_eq!(host.received(&session.kind).len(), 2);
        let manual = resume(&enabled, &session.id).await;
        host.prompt(&enabled, &manual, "explicit").await;
        assert_eq!(manual.id, session.id);
        assert_eq!(manual.started, session.started);
        let resumed = host.record(&manual.id);
        assert_eq!(resumed["native"], original["native"]);
        assert_eq!(resumed["running"], true);
        enabled.stop(manual.id).await.unwrap();
    }
}
