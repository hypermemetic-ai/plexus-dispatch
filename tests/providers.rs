//! Isolated adapter contract. The provider is a separate Unix listener,
//! never a real account or remote inference endpoint.
#![cfg(unix)]
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use futures::StreamExt;
use plexus::{Connection, PeerInterface, Server};
use plexus_dispatch::dispatch::{AgentInput, AgentResponse, LaunchOptions, ModelChoice};
use plexus_dispatch::{
    Dispatch, DispatchError, ModelAvailability as A, Programs, ProviderAccess as Access, ProviderError,
    ProviderRequest, ProviderStatus, terminal::pty::Pty,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio::time::timeout;

const MARKER: &str = "synthetic-profile-marker";

struct Machine {
    files: tempfile::TempDir,
    gateway: UnixListener,
}

fn program(harness: &str, models: Value) -> Value {
    let driver = if harness == "codex" { "codex_standin.py" } else { "provider_standin.py" };
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests").join(driver);
    json!({"agent":harness, "screen":harness=="codex", "argv":["/usr/bin/python3","-B",script], "models":models})
}

fn shared() -> Value {
    json!({"id":"team/writer","label":"Writer","efforts":["medium","high"],
        "provider":"team", "profile":"studio-1", "access":"portable_key"})
}

fn select(choice: &ModelChoice, effort: &str) -> LaunchOptions {
    LaunchOptions {
        model: Some(choice.id.clone()),
        selection: Some(choice.selection.clone()),
        effort: Some(effort.into()),
        mode: None,
    }
}

fn bindings(request: &ProviderRequest) -> Result<BTreeMap<String, String>, ProviderError> {
    let name = match request.harness.as_str() {
        "codex" => "OPENAI_API_KEY",
        "claude" => "ANTHROPIC_API_KEY",
        _ => return Err(ProviderError::Refused),
    };
    Ok(BTreeMap::from([(name.to_owned(), MARKER.to_owned())]))
}

fn ready(_: &ProviderRequest) -> Result<ProviderStatus, ProviderError> {
    Ok(ProviderStatus { availability: A::Ready, revision: "registration-1".into() })
}

impl Machine {
    fn new() -> Self {
        let files = tempfile::tempdir().unwrap();
        for dir in ["project", "other", "home"] {
            fs::create_dir(files.path().join(dir)).unwrap();
        }
        let gateway = UnixListener::bind(files.path().join("provider.sock")).unwrap();
        Self { files, gateway }
    }

    fn dir(&self, name: &str) -> String {
        self.files.path().join(name).to_str().unwrap().to_owned()
    }

    fn cwd(&self) -> String {
        self.dir("project")
    }

    fn dispatch(&self, programs: Value) -> Dispatch {
        let config = self.files.path().join("dispatch.json");
        fs::write(&config, json!({
            "remember_agents":true, "folders":[self.cwd(),self.dir("other")], "programs":programs,
            "env":{"HOME":self.dir("home"),"STANDIN_GATEWAY":self.dir("provider.sock"),
                "UNSCOPED_SECRET":"ambient-marker","ANTHROPIC_API_KEY":"ambient-marker","OPENAI_API_KEY":"ambient-marker"}
        }).to_string()).unwrap();
        let programs = Programs::load(&config).unwrap();
        assert!(!format!("{programs:?}").contains("marker"));
        Dispatch::new(Box::new(Pty), programs)
    }

    /// Assert what reached the simulated provider instead of inferring what
    /// ran from the requested launch options or the session's first event.
    async fn receive(&self, harness: &str, model: &str, prompt: &str, denied: bool) {
        timeout(Duration::from_secs(5), async {
            let (stream, _) = self.gateway.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&line).unwrap(),
                json!({"harness":harness,"model":model,"effort":"high","prompt":prompt})
            );
            let answer = if denied {
                json!({"is_error":true,"subtype":"error_provider","result":"provider refused"})
            } else {
                json!({"result":format!("served by {model}")})
            };
            reader.get_mut().write_all(format!("{answer}\n").as_bytes()).await.unwrap();
        })
        .await
        .expect("expected one model request");
    }
}

fn connect(dispatch: Dispatch) -> Connection {
    let mut server = Server::new();
    plexus::serve(dispatch, &mut server);
    let (wire, incoming) = plexus::pair();
    tokio::spawn(Arc::new(server).serve(incoming));
    let (conn, driver) = Connection::new(wire, Some(Dispatch::HASH));
    tokio::spawn(driver);
    conn
}

#[tokio::test]
async fn paired_client_reaches_the_same_model_through_two_harnesses() {
    let machine = Machine::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let service = machine
        .dispatch(json!({
            "screen":program("codex",json!([shared()])),
            "stream":program("claude",json!([shared()]))
        }))
        .with_provider_access(ready)
        .with_provider_env(move |req| {
            assert_eq!(req.profile, "studio-1");
            assert_eq!(req.provider, "team");
            assert_eq!(req.model, "team/writer");
            assert_eq!(req.access, Access::PortableKey);
            seen.fetch_add(1, Ordering::SeqCst);
            bindings(req)
        });
    let conn = connect(service);
    let hash = conn.call("dispatch._hash", json!({})).await.unwrap();
    assert_eq!(serde_json::from_str::<String>(hash.get()).unwrap(), Dispatch::HASH);
    println!("Dispatch interface {}", Dispatch::HASH);
    let client = Dispatch::client(conn);
    for (turn, (kind, harness)) in [("screen", "codex"), ("stream", "claude")].into_iter().enumerate() {
        let catalog = client.catalog(kind.into(), machine.cwd()).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), turn);
        let choice = &catalog.models[0];
        assert_eq!(choice.availability, A::Ready);
        assert!(!catalog.requires_model);
        assert_eq!(choice.binding.len(), 64);
        assert!(choice.binding.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(!serde_json::to_string(&catalog).unwrap().contains("marker"));
        let session = client
            .start(kind.into(), machine.cwd(), None, None, None, Some(select(choice, "high")))
            .await
            .unwrap();
        assert_eq!(session.agent.as_deref(), Some(harness));
        let accepted = session.choice.as_ref().unwrap();
        assert_eq!(accepted.binding, choice.binding);
        assert_eq!(accepted.provider, "team");
        assert_eq!(accepted.profile.as_deref(), Some("studio-1"));
        assert_eq!(accepted.selection, choice.selection);
        let listed = client.sessions().await.unwrap().into_iter().find(|s| s.id == session.id).unwrap();
        assert_eq!(listed.choice.unwrap().binding, choice.binding);
        assert_eq!(calls.load(Ordering::SeqCst), turn + 1);
        assert!(client.messages(session.id.clone(), session.started + 1, None, 10).await.is_err());
        let page = client.messages(session.id.clone(), session.started, None, 30).await.unwrap();
        let mut stream = client.events(session.id.clone(), Some(page.cursor)).unwrap();
        client.send(session.id.clone(), AgentInput::Prompt("ping".into())).await.unwrap();
        machine.receive(harness, "team/writer", "ping", false).await;
        timeout(Duration::from_secs(6), async {
            let mut answer = None;
            while let Some(item) = stream.next().await {
                let item = item.unwrap();
                assert!(!serde_json::to_string(&item).unwrap().contains("marker"));
                match item.response {
                    AgentResponse::Message { text } => answer = Some(text),
                    AgentResponse::TurnTerminal { status, .. } => {
                        assert_eq!(status, "completed");
                        assert_eq!(answer.as_deref(), Some("served by team/writer"));
                        return;
                    }
                    _ => (),
                }
            }
            panic!("stream closed before turn completion")
        })
        .await
        .expect("typed answer");
        let page = client.messages(session.id.clone(), session.started, None, 30).await.unwrap();
        let public = serde_json::to_string(&page).unwrap();
        assert!(public.contains("served by team/writer"));
        assert!(!public.contains("marker"));
        assert!(!serde_json::to_string(&session).unwrap().contains("marker"));
        client.stop(session.id).await.unwrap();
    }
}

#[tokio::test]
async fn client_sees_typed_discovery_errors_and_a_permitted_empty_result() {
    let machine = Machine::new();
    let service = machine.dispatch(json!({
        "team":program("claude",json!([shared()])),
        "empty":program("codex",json!([])),
        "default":{"agent":"claude","screen":false,"argv":["/bin/true"]}
    }));
    let client = Dispatch::client(connect(service.clone()));
    assert!(client.catalog("empty".into(), machine.cwd()).await.unwrap().models.is_empty());
    let default = client.catalog("default".into(), machine.cwd()).await.unwrap();
    assert!(default.models.iter().all(|m| m.availability == A::Unverified));
    assert!(
        client
            .start("default".into(), machine.cwd(), None, None, None, Some(select(&default.models[0], "high")))
            .await
            .is_err()
    );
    assert!(!default.requires_model);
    let ordinary = client.start("default".into(), machine.cwd(), None, None, None, None).await.unwrap();
    assert!(ordinary.choice.is_none());
    for (failure, code) in [
        (ProviderError::Timeout, "discovery-timeout"),
        (ProviderError::Unavailable, "discovery"),
        (ProviderError::Refused, "refused"),
    ] {
        let conn = connect(service.with_provider_access(move |_| Err(failure)));
        let error = conn.call("dispatch.catalog", json!({"kind":"team","cwd":machine.cwd()})).await.unwrap_err();
        assert_eq!(error.code(), Some(code), "{error:?}");
    }
    let conn = connect(service.with_provider_access(ready).with_write_access(|| false));
    let client = Dispatch::client(conn);
    assert!(client.catalog("team".into(), machine.cwd()).await.is_err());
    assert!(client.start("team".into(), machine.cwd(), None, None, None, None).await.is_err());
}

#[tokio::test]
async fn program_profile_project_host_and_effort_are_independently_checked() {
    let machine = Machine::new();
    let mut other = shared();
    other["provider"] = json!("other");
    other["profile"] = json!("local-account");
    other["efforts"] = json!(["medium"]);
    let account =
        json!({"id":"team/writer","profile":"sign-in","provider":"openai","access":"sign_in","efforts":["high"]});
    let models = json!([shared(),other,account,{"id":"third","provider":"unknown","access":"unsupported"}]);
    let config = json!({"team":program("claude",models.clone()),"second":program("claude",models.clone()),"code":program("codex",models)});
    let revision = Arc::new(AtomicUsize::new(1));
    let state = revision.clone();
    let service = machine
        .dispatch(config.clone())
        .with_provider_access(move |req| {
            assert!(req.cwd.ends_with("project") || req.cwd.ends_with("other"));
            Ok(ProviderStatus { availability: A::Ready, revision: state.load(Ordering::SeqCst).to_string() })
        })
        .with_provider_env(|_| panic!("refused selection must not resolve any credential"));
    let catalog = service.catalog("team".into(), machine.cwd()).await.unwrap();
    let code = service.catalog("code".into(), machine.cwd()).await.unwrap();
    assert_eq!(catalog.models[0].id, catalog.models[1].id);
    assert_ne!(catalog.models[0].selection, catalog.models[1].selection);
    assert_ne!(catalog.models[0].binding, catalog.models[1].binding);
    assert_ne!(catalog.models[0].binding, code.models[0].binding);
    let project = service.catalog("team".into(), machine.dir("other")).await.unwrap();
    assert_ne!(catalog.models[0].binding, project.models[0].binding);
    assert_eq!(catalog.models[0].availability, A::Ready);
    assert_eq!(catalog.models[1].availability, A::Ready);
    assert_eq!(catalog.models[2].availability, A::SignInRequired);
    assert_eq!(code.models[2].availability, A::Ready);
    assert_eq!(catalog.models[3].availability, A::Incompatible);
    assert!(catalog.models[3].reason.is_some());
    let other_mount = machine
        .dispatch(config)
        .with_provider_access(|_| Ok(ProviderStatus { availability: A::Ready, revision: "1".into() }))
        .with_provider_env(|_| panic!("foreign choice"));
    let revoked = service.with_write_access(|| false);
    let current = select(&catalog.models[0], "high");
    let mut wrong_model = current.clone();
    wrong_model.model = Some("unlisted".into());
    let mut expired = current.clone();
    expired.selection = Some(format!("1.0.{}", "0".repeat(64)));
    let mut absent = current.clone();
    absent.selection = None;
    for (host, kind, dir, selection) in [
        (&service, "team", machine.dir("other"), current.clone()),
        (&service, "second", machine.cwd(), current.clone()),
        (&service, "team", machine.cwd(), select(&catalog.models[1], "high")),
        (&service, "team", machine.cwd(), select(&catalog.models[2], "high")),
        (&service, "team", machine.cwd(), select(&catalog.models[3], "high")),
        (&service, "team", machine.cwd(), wrong_model),
        (&service, "team", machine.cwd(), expired),
        (&service, "team", machine.cwd(), absent),
        (&other_mount, "team", machine.cwd(), current.clone()),
        (&revoked, "team", machine.cwd(), current.clone()),
    ] {
        assert!(matches!(
            host.start(kind.into(), dir, None, None, None, Some(selection)).await,
            Err(DispatchError::Refused(_))
        ));
    }
    revision.store(2, Ordering::SeqCst);
    let changed = service.catalog("team".into(), machine.cwd()).await.unwrap();
    assert_ne!(catalog.models[0].binding, changed.models[0].binding);
    assert!(matches!(
        service.start("team".into(), machine.cwd(), None, None, None, Some(current)).await,
        Err(DispatchError::Refused(_))
    ));
    assert!(service.sessions().is_empty() && other_mount.sessions().is_empty());
    assert_eq!(fs::read_dir(machine.dir("agent-sessions")).unwrap().count(), 0);
    assert!(timeout(Duration::from_millis(50), machine.gateway.accept()).await.is_err());
}

#[tokio::test]
async fn same_provider_access_does_not_expand_another_host_or_cross_a_policy_boundary() {
    let studio = Machine::new();
    let build = Machine::new();
    let full = studio
        .dispatch(json!({"screen":program("codex",json!([shared()])), "pipe":program("claude",json!([shared()]))}))
        .with_provider_access(ready)
        .with_provider_env(bindings);
    let mut limited = shared();
    limited["efforts"] = json!(["medium"]);
    let mut incompatible = shared();
    incompatible["access"] = json!("unsupported");
    let partial = build
        .dispatch(
            json!({"screen":program("codex",json!([limited])), "pipe":program("claude",json!([incompatible])),
        "disabled":program("claude",json!([]))}),
        )
        .with_provider_access(ready)
        .with_provider_env(bindings);
    let studio_choice = full.catalog("screen".into(), studio.cwd()).await.unwrap().models.remove(0);
    let build_choice = partial.catalog("screen".into(), build.cwd()).await.unwrap().models.remove(0);
    assert_eq!(build_choice.efforts, ["medium"]);
    assert_eq!(studio_choice.efforts, ["medium", "high"]);
    assert!(partial.catalog("disabled".into(), build.cwd()).await.unwrap().models.is_empty());
    assert!(partial.catalog("missing".into(), build.cwd()).await.is_err());
    assert!(partial.catalog("pipe".into(), studio.cwd()).await.is_err());
    let unsupported = partial.catalog("pipe".into(), build.cwd()).await.unwrap().models.remove(0);
    assert_eq!(unsupported.availability, A::Incompatible);
    assert!(unsupported.reason.is_some());
    for (kind, choice) in [("screen", &studio_choice), ("screen", &build_choice), ("pipe", &unsupported)] {
        assert!(matches!(
            partial.start(kind.into(), build.cwd(), None, None, None, Some(select(choice, "high"))).await,
            Err(DispatchError::Refused(_))
        ));
    }
    assert!(partial.sessions().is_empty());
}

#[tokio::test]
async fn metadata_refresh_is_bounded_and_never_sufficient_for_provider_access() {
    let machine = Machine::new();
    let codex = machine.dir("code.json");
    let claude = machine.dir("claude.json");
    fs::write(&codex,json!({"data":[{"id":"org/alpha","displayName":"Alpha","supportedReasoningEfforts":[{"reasoningEffort":"high"}]},
        {"id":"hidden","displayName":"Hidden","hidden":true,"supportedReasoningEfforts":[]}]}).to_string()).unwrap();
    fs::write(&claude,json!({"models":[{"value":"default","displayName":"Default"},
        {"value":"sonnet","displayName":"Sonnet","supportedEffortLevels":["medium","high"]}],"account":"private-marker"}).to_string()).unwrap();
    let service=machine.dispatch(json!({
        "code":{"agent":"codex","argv":["/bin/true"],"model_catalog":codex},
        "chat":{"agent":"claude","argv":["/bin/true"],"model_catalog":claude,"profile":"personal","access":"sign_in"},
        "none":{"agent":"claude","argv":["/bin/true"],"model_catalog":claude,"models":[]},
    }));
    let code = service.catalog("code".into(), machine.cwd()).await.unwrap();
    assert_eq!(code.models.len(), 1);
    assert_eq!(code.models[0].availability, A::Unverified);
    assert_eq!(code.models[0].source, "codex-model-list");
    assert_eq!(code.models[0].efforts, ["high"]);
    let chat = service.catalog("chat".into(), machine.cwd()).await.unwrap();
    assert_eq!(chat.models.len(), 1);
    assert_eq!(chat.models[0].availability, A::SignInRequired);
    assert_eq!(chat.models[0].source, "claude-initialize");
    assert_eq!(chat.models[0].efforts, ["medium", "high"]);
    assert!(!serde_json::to_string(&chat).unwrap().contains("marker"));
    let authorized = service.with_provider_access(ready);
    assert_eq!(authorized.catalog("chat".into(), machine.cwd()).await.unwrap().models[0].availability, A::Ready);
    fs::File::open(&claude).unwrap().set_modified(SystemTime::now() - Duration::from_secs(1200)).unwrap();
    assert!(matches!(service.catalog("chat".into(), machine.cwd()).await, Err(DispatchError::Discovery(_))));
    assert!(service.catalog("none".into(), machine.cwd()).await.unwrap().models.is_empty());
    for value in
        ["bad payload", r#"{"data":[{"id":"--flag","displayName":"One","supportedReasoningEfforts":[]}]}"#]
    {
        fs::write(&codex, value).unwrap();
        assert!(matches!(service.catalog("code".into(), machine.cwd()).await, Err(DispatchError::Discovery(_))));
    }
    fs::File::create(&codex).unwrap().set_len(4 * 1024 * 1024 + 1).unwrap();
    assert!(matches!(service.catalog("code".into(), machine.cwd()).await, Err(DispatchError::Discovery(_))));
}

#[tokio::test]
async fn launch_cannot_inject_settings_or_resolve_an_unapproved_binding() {
    let machine = Machine::new();
    let service =
        machine.dispatch(json!({"writer":program("claude",json!([shared()]))})).with_provider_access(ready);
    let restricted = service.catalog("writer".into(), machine.cwd()).await.unwrap();
    assert_eq!(restricted.models[0].availability, A::SignInRequired);
    for name in ["OPENAI_API_KEY", "PATH", "ANTHROPIC_BASE_URL", "CLAUDE_CONFIG_DIR"] {
        let bound = service.with_provider_env(move |_| Ok(BTreeMap::from([(name.to_owned(), MARKER.into())])));
        let models = bound.catalog("writer".into(), machine.cwd()).await.unwrap().models;
        let err = bound
            .start("writer".into(), machine.cwd(), None, None, None, Some(select(&models[0], "high")))
            .await
            .unwrap_err();
        assert!(matches!(err, DispatchError::Refused(_)));
        assert!(!format!("{err:?}").contains("marker"));
    }
    let bound = service.with_provider_env(|_| panic!("invalid input reached resolver"));
    let catalog = bound.catalog("writer".into(), machine.cwd()).await.unwrap();
    let conn = connect(bound.clone());
    for forbidden in ["endpoint", "argument", "env", "credentials", "provider", "profile", "argv"] {
        let mut options = serde_json::to_value(select(&catalog.models[0], "high")).unwrap();
        options[forbidden] = json!("invalid-marker");
        let err = conn
            .call("dispatch.start", json!({"kind":"writer","cwd":machine.cwd(),"options":options}))
            .await
            .unwrap_err();
        assert!(!format!("{err:?}").contains("invalid-marker"));
    }
    // A policy change while consulting the credential manager aborts before
    // any session is created, even if the resolver produced a valid binding.
    let revision = Arc::new(AtomicUsize::new(1));
    let changed = revision.clone();
    let racing = service
        .with_provider_access(move |_| {
            Ok(ProviderStatus { availability: A::Ready, revision: revision.load(Ordering::SeqCst).to_string() })
        })
        .with_provider_env(move |request| {
            changed.store(2, Ordering::SeqCst);
            bindings(request)
        });
    let current = racing.catalog("writer".into(), machine.cwd()).await.unwrap();
    assert!(matches!(
        racing
            .start("writer".into(), machine.cwd(), None, None, None, Some(select(&current.models[0], "high")))
            .await,
        Err(DispatchError::Refused(_))
    ));
    assert!(service.sessions().is_empty());
    assert_eq!(fs::read_dir(machine.dir("agent-sessions")).unwrap().count(), 0);
}

#[tokio::test]
async fn revocation_stops_new_input_and_resume_requires_the_original_route() {
    let machine = Machine::new();
    let mut model = shared();
    model["argument"] = json!("owner-alias");
    model["access"] = json!("delegated");
    let mut policy = program("claude", json!([model]));
    policy["attachments"] = json!(false);
    let config = json!({"pipe":policy});
    let service = machine.dispatch(config.clone()).with_provider_access(ready).with_provider_env(bindings);
    let catalog = service.catalog("pipe".into(), machine.cwd()).await.unwrap();
    assert!(!catalog.attachments && !serde_json::to_string(&catalog).unwrap().contains("owner-alias"));
    let options = select(&catalog.models[0], "high");
    let session =
        service.start("pipe".into(), machine.cwd(), None, None, None, Some(options.clone())).await.unwrap();
    let id = session.id.clone();
    let checkpoint = machine.files.path().join("agent-sessions").join(&id);
    let original = fs::read_to_string(&checkpoint).unwrap();
    assert!(
        !original.contains("marker") && !original.contains("owner-alias") && !original.contains("registration-1")
    );
    assert!(matches!(service.attach(id.clone(), b"GIF89atest".to_vec()), Err(DispatchError::Refused(_))));
    let denied = service.with_provider_access(|_| Err(ProviderError::Refused));
    assert!(matches!(
        denied.send(id.clone(), AgentInput::Prompt("denied".into())).await,
        Err(DispatchError::Refused(_))
    ));
    assert!(matches!(denied.write(id.clone(), b"denied\n".to_vec()), Err(DispatchError::Refused(_))));
    assert!(matches!(denied.resize(id.clone(), 80, 25), Err(DispatchError::Refused(_))));
    assert!(timeout(Duration::from_millis(50), machine.gateway.accept()).await.is_err());
    service.stop(id.clone()).await.unwrap();
    let stopped = fs::read_to_string(&checkpoint).unwrap();
    let mut expected: Value = serde_json::from_str(&original).unwrap();
    assert_eq!(expected["running"], true);
    expected["running"] = json!(false);
    assert_eq!(serde_json::from_str::<Value>(&stopped).unwrap(), expected);
    drop(denied);
    drop(service);
    let next = machine.dispatch(config.clone()).with_provider_env(bindings);
    let resume = format!("resume:{id}");
    let changed = next.with_provider_access(|_| {
        Ok(ProviderStatus { availability: A::Ready, revision: "rotated-registration".into() })
    });
    assert!(matches!(
        changed.start(resume.clone(), String::new(), None, None, None, None).await,
        Err(DispatchError::Refused(_))
    ));
    assert_eq!(fs::read_to_string(&checkpoint).unwrap(), stopped);
    assert_eq!(next.sessions().len(), 1);
    assert_eq!(next.sessions()[0].kind, resume);
    let same = next.with_provider_access(ready);
    assert!(changed.sessions()[0].choice.is_none());
    let saved = same.sessions().remove(0).choice.unwrap();
    assert_eq!(saved.binding, catalog.models[0].binding);
    let reopened = same.start(resume, String::new(), None, None, None, None).await.unwrap();
    assert_eq!(reopened.choice.as_ref().unwrap().binding, saved.binding);
    assert_ne!(reopened.choice.as_ref().unwrap().selection, saved.selection);
    assert_eq!(reopened.id, id);
    assert_ne!(reopened.options.unwrap().selection, options.selection);
    same.send(id.clone(), AgentInput::Prompt("resumed".into())).await.unwrap();
    machine.receive("claude", "owner-alias", "resumed", false).await;
    same.stop(id).await.unwrap();
}

#[tokio::test]
async fn provider_denial_is_a_terminal_failure_without_fallback_or_replay() {
    let machine = Machine::new();
    let service = machine
        .dispatch(json!({"pipe":program("claude",json!([shared()]))}))
        .with_provider_access(ready)
        .with_provider_env(bindings);
    let choice = service.catalog("pipe".into(), machine.cwd()).await.unwrap().models.remove(0);
    let session = service
        .start("pipe".into(), machine.cwd(), None, None, None, Some(select(&choice, "high")))
        .await
        .unwrap();
    let mut stream = service.events(session.id.clone(), None).unwrap();
    service.send(session.id.clone(), AgentInput::Prompt("one request".into())).await.unwrap();
    machine.receive("claude", "team/writer", "one request", true).await;
    timeout(Duration::from_secs(5), async {
        while let Some(item) = stream.next().await {
            assert!(!serde_json::to_string(&item).unwrap().contains("marker"));
            if let AgentResponse::TurnTerminal { status, .. } = item.response {
                assert_eq!(status, "failed");
                return;
            }
        }
        panic!("missing terminal event");
    })
    .await
    .unwrap();
    assert!(timeout(Duration::from_millis(100), machine.gateway.accept()).await.is_err());
    assert_eq!(service.sessions().len(), 1);
    service.stop(session.id).await.unwrap();
}

fn unauthorized_mounts(base: &Dispatch) -> [Dispatch; 3] {
    [
        base.clone(),
        base.with_provider_access(ready),
        base.with_provider_access(|_| {
            Ok(ProviderStatus { availability: A::Ready, revision: "other-group-use-grant".into() })
        })
        .with_provider_env(bindings),
    ]
}

#[tokio::test]
async fn registry_sharing_does_not_delegate_profile_access_on_raw_or_structured_paths() {
    let machine = Machine::new();
    let config = json!({"pipe":program("claude",json!([shared()]))});
    let base = machine.dispatch(config.clone());
    let writer = base.with_provider_access(ready).with_provider_env(bindings);
    let model = writer.catalog("pipe".into(), machine.cwd()).await.unwrap().models.remove(0);
    let session =
        writer.start("pipe".into(), machine.cwd(), None, None, None, Some(select(&model, "high"))).await.unwrap();
    let id = session.id;
    for blocked in unauthorized_mounts(&base) {
        let conn = connect(blocked);
        let client = Dispatch::client(conn.clone());
        // Read access remains governed by the enclosing terminal-read policy.
        let visible = client.sessions().await.unwrap();
        assert_eq!(visible.len(), 1);
        assert!(visible[0].choice.is_none());
        assert_eq!(client.messages(id.clone(), session.started, None, 30).await.unwrap().cursor, 1);
        let raw = plexus::bytes::Bytes::from_static(b"should never send\n");
        let ty = conn
            .call_with_byte_input("dispatch.type", json!({"id":id}), futures::stream::iter([Ok(raw)]))
            .await
            .unwrap_err();
        for err in [
            ty,
            client.write(id.clone(), b"should never send\n".to_vec()).await.unwrap_err(),
            client.send(id.clone(), AgentInput::Prompt("should never send".into())).await.unwrap_err(),
            client.send(id.clone(), AgentInput::Interrupt).await.unwrap_err(),
            client.resize(id.clone(), 80, 25).await.unwrap_err(),
            client.attach(id.clone(), b"GIF89atest".to_vec()).await.unwrap_err(),
            client.stop(id.clone()).await.unwrap_err(),
        ] {
            assert_eq!(err.code(), Some("refused"));
        }
        assert!(writer.sessions()[0].alive);
    }
    assert!(timeout(Duration::from_millis(100), machine.gateway.accept()).await.is_err());
    let again = base.with_provider_access(ready).with_provider_env(bindings);
    again.send(id.clone(), AgentInput::Prompt("still active".into())).await.unwrap();
    machine.receive("claude", "team/writer", "still active", false).await;
    writer.stop(id.clone()).await.unwrap();
    let checkpoint = machine.files.path().join("agent-sessions").join(&id);
    let saved = fs::read(&checkpoint).unwrap();
    let next = machine.dispatch(config);
    for blocked in unauthorized_mounts(&next) {
        let client = Dispatch::client(connect(blocked));
        let error = client.start(format!("resume:{id}"), String::new(), None, None, None, None).await.unwrap_err();
        assert_eq!(error.code(), Some("refused"));
        assert_eq!(fs::read(&checkpoint).unwrap(), saved);
    }
}

#[tokio::test]
async fn an_explicit_program_profile_cannot_be_bypassed_by_omitting_the_choice() {
    let machine = Machine::new();
    let service = machine.dispatch(json!({"profiled":{"agent":"claude","argv":["/bin/true"],"screen":false,
        "profile":"team-grant","provider":"team","access":"portable_key","models":[{"id":"writer"}]}}));
    assert!(service.catalog("profiled".into(), machine.cwd()).await.unwrap().requires_model);
    for options in [None, Some(LaunchOptions { selection: None, model: None, mode: None, effort: None })] {
        assert!(matches!(
            service.start("profiled".into(), machine.cwd(), None, None, None, options).await,
            Err(DispatchError::Refused(_))
        ));
    }
    assert!(service.sessions().is_empty());
}

#[tokio::test]
async fn a_harness_bound_login_can_send_only_on_its_original_harness() {
    let machine = Machine::new();
    let account = json!([{"id":"personal/writer","provider":"anthropic","profile":"personal","access":"sign_in","efforts":["high"]}]);
    let service = machine
        .dispatch(json!({
            "native":program("claude",account.clone()),
            "other":program("codex",account)
        }))
        .with_provider_access(ready)
        .with_provider_env(|_| panic!("sign-in may never export a binding"));
    let native = service.catalog("native".into(), machine.cwd()).await.unwrap().models.remove(0);
    let other = service.catalog("other".into(), machine.cwd()).await.unwrap().models.remove(0);
    assert_eq!(native.availability, A::Ready);
    assert_eq!(other.availability, A::SignInRequired);
    let session = service
        .start("native".into(), machine.cwd(), None, None, None, Some(select(&native, "high")))
        .await
        .unwrap();
    assert!(matches!(
        service.start("other".into(), machine.cwd(), None, None, None, Some(select(&other, "high"))).await,
        Err(DispatchError::Refused(_))
    ));
    assert_eq!(service.sessions().len(), 1);
    service.send(session.id.clone(), AgentInput::Prompt("existing sign-in".into())).await.unwrap();
    machine.receive("claude", "personal/writer", "existing sign-in", false).await;
    service.stop(session.id).await.unwrap();
}

#[tokio::test]
async fn a_public_binding_survives_refresh_and_reconnect_but_cannot_authorize_launch() {
    let machine = Machine::new();
    let mut model = shared();
    model["argument"] = json!("private-model-alias");
    let mut policy = program("claude", json!([model]));
    policy["profile"] = json!("studio-1");
    let base = machine.dispatch(json!({"pipe":policy.clone()}));
    let writer = base.with_provider_access(ready).with_provider_env(bindings);
    let read = |mount: Dispatch| async {
        let client = Dispatch::client(connect(mount));
        let catalog = client.catalog("pipe".into(), machine.cwd()).await.unwrap();
        assert!(catalog.requires_model);
        assert!(!serde_json::to_string(&catalog).unwrap().contains("private-model-alias"));
        catalog.models.into_iter().next().unwrap()
    };
    let first = read(writer.clone()).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let next =
        read(base.with_provider_access(ready).with_provider_env(|_| panic!("reading identity resolved a key")))
            .await;
    assert_eq!(first.binding, next.binding);
    assert_ne!(first.selection, next.selection);
    let config_change = machine
        .dispatch(json!({"pipe":{ "attachments":false, "argv":policy["argv"],
        "screen":false,"agent":"claude","profile":"studio-1","models":policy["models"]}}))
        .with_provider_access(ready)
        .with_provider_env(bindings);
    assert_ne!(first.binding, read(config_change).await.binding);

    let mut forged = select(&first, "high");
    forged.selection = Some(first.binding.clone());
    assert!(matches!(
        writer.start("pipe".into(), machine.cwd(), None, None, None, Some(forged)).await,
        Err(DispatchError::Refused(_))
    ));
    let session =
        writer.start("pipe".into(), machine.cwd(), None, None, None, Some(select(&next, "high"))).await.unwrap();
    assert!(writer.with_write_access(|| false).sessions()[0].choice.is_none());
    let reconnect = Dispatch::client(connect(base.with_provider_access(ready).with_provider_env(bindings)));
    let listed = reconnect.sessions().await.unwrap().remove(0);
    assert!(!serde_json::to_string(&listed).unwrap().contains("private-model-alias"));
    let choice = listed.choice.unwrap();
    assert_eq!(choice.binding, first.binding);
    assert_eq!(choice.profile, next.profile);
    assert_eq!(choice.provider, next.provider);
    assert_eq!(choice.id, next.id);
    writer.stop(session.id).await.unwrap();
}
