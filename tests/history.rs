//! Synthetic saved conversations only. Every Dispatch gets a private HOME
//! and the only registered executable is inert.
#![cfg(unix)]

use std::{
    fs::{self, File, Permissions},
    os::unix::fs::{DirBuilderExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, UNIX_EPOCH},
};

use plexus::{Connection, PeerInterface, Server};
use plexus_dispatch::{
    Dispatch, DispatchError, Programs,
    dispatch::{AgentResponse, MessagePage},
    terminal::pty::Pty,
};
use serde_json::{Value, json};

const A: &str = "11111111-aaaa-4000-8000-111111111111";
const B: &str = "22222222-bbbb-4000-8000-222222222222";
const C: &str = "33333333-cccc-4000-8000-333333333333";
const D: &str = "44444444-dddd-4000-8000-444444444444";

struct Machine(tempfile::TempDir);

impl Machine {
    fn new() -> Self {
        let machine = Self(tempfile::tempdir().unwrap());
        directory(&machine.path("home"));
        machine
    }

    fn path(&self, relative: &str) -> PathBuf {
        self.0.path().join(relative)
    }

    fn dispatch(&self) -> Dispatch {
        self.configured(json!({})).with_harness_history(true)
    }

    fn configured(&self, mut env: Value) -> Dispatch {
        env["HOME"] = json!(self.path("home"));
        let config = self.path("dispatch.json");
        let settings = json!({
            "env":env, "remember_agents":true, "folders":[self.path("home")],
            "programs":{
                "code":{"agent":"codex","argv":["/bin/true"]},
                "chat":{"agent":"claude","screen":false,"argv":["/bin/true"]}
            }
        });
        fs::write(&config, settings.to_string()).unwrap();
        Dispatch::new(Box::new(Pty), Programs::load(&config).unwrap())
    }

    fn codex(&self, id: &str) -> PathBuf {
        self.path(&format!("home/.codex/sessions/2023/11/25/rollout-2023-11-25T13-19-42-{id}.jsonl"))
    }

    fn archived(&self, id: &str) -> PathBuf {
        self.path(&format!("home/.codex/archived_sessions/rollout-2023-11-25T13-19-42-{id}.jsonl"))
    }

    fn claude(&self, id: &str) -> PathBuf {
        self.path(&format!("home/.claude/projects/-private-parent-project/{id}.jsonl"))
    }
}

fn directory(path: &Path) {
    fs::DirBuilder::new().recursive(true).mode(0o700).create(path).unwrap();
}

fn log(path: &Path, modified: u64, lines: &[Value]) {
    directory(path.parent().unwrap());
    let contents: String = lines.iter().map(|v| format!("{v}\n")).collect();
    fs::write(path, contents).unwrap();
    fs::set_permissions(path, Permissions::from_mode(0o600)).unwrap();
    File::open(path).unwrap().set_modified(UNIX_EPOCH + Duration::from_secs(modified)).unwrap();
}

fn meta(id: &str) -> Value {
    json!({"type":"session_meta","payload":{"id":id,"cwd":"/private-parent/codex-project","source":"cli"}})
}

fn event(role: &str, text: &str) -> Value {
    let kind = if role == "user" { "user_message" } else { "agent_message" };
    json!({"type":"event_msg","payload":{"type":kind,"message":text}})
}

fn response(role: &str, text: &str) -> Value {
    let kind = if role == "user" { "input_text" } else { "output_text" };
    json!({"type":"response_item","payload":{"type":"message","role":role,"content":[{"type":kind,"text":text}]}})
}

fn claude(id: &str, role: &str, content: Value) -> Value {
    json!({"type":role,"sessionId":id,"cwd":"/private-parent/claude-project","message":{"role":role,"content":content}})
}

fn prose(page: &MessagePage) -> Vec<(&'static str, &str)> {
    page.messages
        .iter()
        .map(|m| match &m.response {
            AgentResponse::UserMessage { text, by: None } => ("user", text.as_str()),
            AgentResponse::Message { text } => ("assistant", text.as_str()),
            other => panic!("unexpected saved event: {other:?}"),
        })
        .collect()
}

#[tokio::test]
async fn older_codex_turns_survive_newer_mirrored_events_and_page_boundaries() {
    let m = Machine::new();
    log(
        &m.codex(A),
        1,
        &[
            meta(A),
            response("user", "old question"),
            response("assistant", "old answer"),
            response("user", "new question"),
            event("user", "new question"),
            event("assistant", "new answer"),
            response("assistant", "new answer"),
        ],
    );
    let d = m.dispatch();
    let rows = d.history(None, None, 10).await.unwrap().sessions;
    assert_eq!(rows[0].title, "old question");
    let id = &rows[0].reference;
    let latest = d.conversation(id.clone(), None, 2).await.unwrap();
    assert_eq!(prose(&latest), [("user", "new question"), ("assistant", "new answer")]);
    assert_eq!(latest.previous, Some(latest.messages[0].offset));
    let older = d.conversation(id.clone(), latest.previous, 2).await.unwrap();
    assert_eq!(prose(&older), [("user", "old question"), ("assistant", "old answer")]);
    assert!(older.previous.is_none());
    assert_eq!(latest.cursor, older.cursor);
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
async fn private_history_requires_an_enabled_owner_with_current_write_access() {
    let m = Machine::new();
    log(&m.codex(A), 10, &[meta(A), event("user", "saved")]);
    let base = m.configured(json!({}));
    let owner = base.with_harness_history(true);
    let client = Dispatch::client(connect(owner.clone()));
    let id = client.history(None, None, 1).await.unwrap().sessions[0].reference.clone();
    let page = client.conversation(id.clone(), None, 1).await.unwrap();
    assert_eq!(prose(&page), [("user", "saved")]);
    assert!(owner.sessions().is_empty());
    assert!(matches!(
        owner.start(format!("resume:{id}"), String::new(), None, None, None, None).await,
        Err(DispatchError::NotFound(_))
    ));

    for mount in [base, owner.with_write_access(|| false)] {
        let denied = Dispatch::client(connect(mount));
        assert_eq!(denied.history(None, None, 1).await.unwrap_err().code(), Some("refused"));
        assert_eq!(denied.conversation(id.clone(), None, 1).await.unwrap_err().code(), Some("refused"));
    }
    let calls = AtomicUsize::new(0);
    let revoked = owner.with_write_access(move || calls.fetch_add(1, Ordering::SeqCst) == 0);
    assert!(matches!(revoked.conversation(id.clone(), None, 1).await, Err(DispatchError::Refused(_))));
    // Even on another authorized computer with the same fixtures, references are local.
    let other = m.dispatch();
    let fresh = other.history(None, None, 1).await.unwrap();
    assert_ne!(fresh.sessions[0].reference, id);
    assert!(matches!(other.conversation(id, None, 1).await, Err(DispatchError::NotFound(_))));
}

#[tokio::test]
async fn mixed_sources_sort_by_mtime_keep_archives_and_page_without_disclosing_native_paths() {
    let m = Machine::new();
    log(&m.archived(A), 1, &[meta(A), response("user", "old   prompt"), response("assistant", "old reply")]);
    log(&m.archived(B), 2, &[meta(B), event("user", "superseded copy")]);
    log(
        &m.claude(A),
        3,
        &[
            claude(A, "user", json!("question")),
            json!({"type":"custom-title","sessionId":A,"customTitle":" My  custom \n title "}),
        ],
    );
    log(&m.codex(B), 4, &[meta(B), event("user", "newest")]);
    let d = m.dispatch();
    let first = d.history(None, None, 0).await.unwrap();
    assert_eq!(first.sessions.len(), 1);
    let top = &first.sessions[0];
    assert_eq!((&*top.agent, &*top.title, top.updated, top.archived), ("codex", "newest", 4_000, false));
    assert_eq!(top.project.as_deref(), Some("codex-project"));
    assert!(first.unavailable.is_empty() && !first.truncated);
    let cursor = first.next.unwrap();
    assert!(matches!(
        d.history(Some("claude".into()), Some(cursor.clone()), 2).await,
        Err(DispatchError::NotFound(_))
    ));
    assert!(matches!(d.history(Some("other".into()), None, 2).await, Err(DispatchError::Refused(_))));
    assert!(matches!(d.history(None, Some("../projects".into()), 2).await, Err(DispatchError::NotFound(_))));
    let rest = d.history(None, Some(cursor), 30).await.unwrap();
    assert_eq!(rest.sessions.len(), 2);
    assert!(rest.next.is_none());
    let chat = &rest.sessions[0];
    assert_eq!((&*chat.agent, &*chat.title), ("claude", "My custom title"));
    assert_eq!(chat.project.as_deref(), Some("claude-project"));
    let archive = &rest.sessions[1];
    assert!(archive.archived);
    assert_eq!(archive.title, "old prompt");
    let page = d.conversation(archive.reference.clone(), None, 30).await.unwrap();
    assert_eq!(prose(&page), [("user", "old   prompt"), ("assistant", "old reply")]);
    assert!(page.messages.iter().all(|r| r.session == archive.reference && r.agent == "codex"));
    let public = serde_json::to_string(&(top, &rest, &page)).unwrap();
    for private in [A, B, "private-parent", "rollout-", ".jsonl", "superseded copy"] {
        assert!(!public.contains(private));
    }
    let filtered = d.history(Some("codex".into()), None, 30).await.unwrap();
    assert_eq!(filtered.sessions.len(), 2);
    assert_eq!(filtered.sessions[0].reference, top.reference);
    assert_eq!(filtered.sessions[1].reference, archive.reference);
}

#[tokio::test]
async fn claude_history_excludes_metadata_side_effects_and_private_blocks() {
    let m = Machine::new();
    let mut lines = vec![
        claude(A, "user", json!("<system-reminder>private text</system-reminder>")),
        claude(B, "user", json!("different session")),
        claude(A, "user", json!([{"type":"tool_result","content":"private tool"}])),
    ];
    for flag in ["isMeta", "isCompactSummary", "isVisibleInTranscriptOnly"] {
        let mut hidden = claude(A, "user", json!("private context"));
        hidden[flag] = json!(true);
        lines.push(hidden);
    }
    lines.extend([
        claude(
            A,
            "user",
            json!([
                {"type":"text","text":"published question"},
                {"type":"text","text":"<system-reminder>private context</system-reminder>"},
            ]),
        ),
        claude(
            A,
            "assistant",
            json!([
                {"type":"thinking","thinking":"private reasoning"},
                {"type":"text","text":"<system-reminder>private context</system-reminder>"},
                {"type":"text","text":"first"},
                {"type":"tool_use","input":{"text":"private input"}},
                {"type":"text","text":"second"},
            ]),
        ),
        claude(A, "assistant", json!("Authorization: Bearer fake-test-marker")),
    ]);
    log(&m.claude(A), 4, &lines);
    let mut sidechain = claude(B, "user", json!("private subagent"));
    sidechain["isSidechain"] = json!(true);
    log(&m.claude(B), 2, &[sidechain]);
    log(&m.claude(C), 1, &[claude(A, "user", json!("wrong ID"))]);
    let d = m.dispatch();
    let rows = d.history(Some("claude".into()), None, 10).await.unwrap().sessions;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].title, "published question");
    let page = d.conversation(rows[0].reference.clone(), None, 10).await.unwrap();
    assert_eq!(
        prose(&page),
        [("user", "published question"), ("assistant", "first\nsecond"), ("assistant", "[redacted]")]
    );
    let public = serde_json::to_string(&(rows, page)).unwrap();
    assert!(!public.contains("private") && !public.contains("fake-test-marker"));
}

#[tokio::test]
async fn codex_history_excludes_tools_context_and_subagents() {
    let m = Machine::new();
    log(
        &m.codex(A),
        1,
        &[
            meta(A),
            response("user", "# AGENTS.md instructions for private-parent"),
            response("user", "<environment_context>private instructions"),
            response("developer", "private policy"),
            json!({"type":"response_item","payload":{"type":"function_call_output","output":"private tool"}}),
            json!({"type":"event_msg","payload":{"type":"agent_reasoning","message":"private thought"}}),
            event("user", "password=fake-test-marker"),
            event("assistant", "published answer"),
        ],
    );
    let mut child = meta(B);
    child["payload"]["source"] = json!({"subagent":{"thread_spawn":{"depth":1}}});
    log(&m.codex(B), 2, &[child, event("user", "subagent task")]);
    log(&m.codex(C), 3, &[meta(A), event("user", "wrong ID")]);
    log(&m.codex(D), 4, &[event("user", "missing header")]);
    let d = m.dispatch();
    let rows = d.history(None, None, 10).await.unwrap().sessions;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].title, "[redacted]");
    let page = d.conversation(rows[0].reference.clone(), None, 10).await.unwrap();
    assert_eq!(prose(&page), [("user", "[redacted]"), ("assistant", "published answer")]);
    let public = serde_json::to_string(&(rows, page)).unwrap();
    assert!(!public.contains("private") && !public.contains("fake-test-marker"));
}

#[tokio::test]
async fn managed_native_ids_are_suppressed_per_harness_across_live_and_archived_directories() {
    let m = Machine::new();
    log(&m.codex(A), 5, &[meta(A), event("user", "managed")]);
    log(&m.archived(A), 4, &[meta(A), event("user", "managed backup")]);
    log(&m.claude(A), 3, &[claude(A, "user", json!("unrelated"))]);
    log(&m.claude(B), 2, &[claude(B, "user", json!("managed"))]);
    directory(&m.path("agent-sessions"));
    for (id, kind, agent, native) in [(C, "code", "codex", A), (D, "chat", "claude", B)] {
        let record = json!({"id":id,"started":1,"kind":kind,"agent":agent,"cwd":m.path("home"),"native":native});
        fs::write(m.path("agent-sessions").join(id), record.to_string()).unwrap();
    }
    let d = m.dispatch();
    assert_eq!(d.sessions().len(), 2);
    let rows = d.history(None, None, 30).await.unwrap().sessions;
    assert_eq!(rows.len(), 1);
    assert_eq!((&*rows[0].agent, &*rows[0].title), ("claude", "unrelated"));
    // Move the saved handle into the running/ended registry with the same
    // native identifier. Its log must still have only one surface.
    let resumed = d.start(format!("resume:{D}"), String::new(), None, None, None, None).await.unwrap();
    assert_eq!(resumed.id, D);
    let again = d.history(None, None, 30).await.unwrap().sessions;
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].reference, rows[0].reference);
}

#[tokio::test]
async fn explicit_profiles_override_home_and_unsafe_profiles_do_not_hide_other_sources() {
    let m = Machine::new();
    log(&m.codex(A), 5, &[meta(A), event("user", "wrong profile")]);
    log(&m.claude(A), 4, &[claude(A, "user", json!("wrong profile"))]);
    let code = m.path("selected-code");
    let chat = m.path("selected-chat");
    let codex = code.join(format!("sessions/{B}.jsonl"));
    log(&codex, 3, &[meta(B), event("user", "selected code")]);
    log(&chat.join(format!("projects/demo/{C}.jsonl")), 2, &[claude(C, "user", json!("selected chat"))]);
    for folder in [&code, &chat] {
        fs::set_permissions(folder, Permissions::from_mode(0o755)).unwrap();
    }
    fs::set_permissions(&codex, Permissions::from_mode(0o644)).unwrap();
    let d = m.configured(json!({"CODEX_HOME":code,"CLAUDE_CONFIG_DIR":chat})).with_harness_history(true);
    let both = d.history(None, None, 10).await.unwrap();
    let titles: Vec<_> = both.sessions.iter().map(|s| s.title.as_str()).collect();
    assert_eq!(titles, ["selected code", "selected chat"]);
    fs::set_permissions(&code, Permissions::from_mode(0o777)).unwrap();
    let one = d.history(None, None, 10).await.unwrap();
    assert_eq!(one.unavailable, ["codex"]);
    assert_eq!(one.sessions.len(), 1);
    assert_eq!(one.sessions[0].title, "selected chat");
    assert!(d.history(Some("claude".into()), None, 10).await.unwrap().unavailable.is_empty());
}

#[tokio::test]
async fn discovery_skips_links_untrusted_files_and_non_session_locations() {
    let m = Machine::new();
    log(&m.codex(A), 5, &[meta(A), event("user", "visible")]);
    let outside = m.path("outside");
    log(&outside, 4, &[meta(B), event("user", "symlink")]);
    symlink(&outside, m.codex(B)).unwrap();
    log(&m.codex(C), 3, &[meta(C), event("user", "hard linked")]);
    fs::hard_link(m.codex(C), m.path("linked")).unwrap();
    log(&m.codex(D), 2, &[meta(D), event("user", "group writable")]);
    fs::set_permissions(m.codex(D), Permissions::from_mode(0o660)).unwrap();
    log(&m.path(&format!("home/.codex/sessions/debug/{B}.jsonl")), 1, &[meta(B)]);
    log(
        &m.path(&format!("home/.claude/projects/one/subagents/{A}.jsonl")),
        1,
        &[claude(A, "user", json!("nested"))],
    );
    log(&m.path(&format!("other/{B}.jsonl")), 1, &[claude(B, "user", json!("from link"))]);
    symlink(m.path("other"), m.path("home/.claude/projects/two")).unwrap();
    let list = m.dispatch().history(None, None, 10).await.unwrap();
    assert!(list.truncated);
    assert_eq!(list.sessions.len(), 1);
    assert_eq!(list.sessions[0].title, "visible");
}

async fn unavailable(d: &Dispatch, id: &str) {
    let error = d.conversation(id.into(), None, 10).await.unwrap_err();
    assert!(matches!(error, DispatchError::NotFound(_)));
    let message = format!("{error:?}");
    assert!(!message.contains(id) && !message.contains(".jsonl"));
}

#[tokio::test]
async fn reads_recheck_files_and_each_directory_even_after_successful_discovery() {
    let m = Machine::new();
    let path = m.codex(A);
    log(&path, 1, &[meta(A), event("user", "initial")]);
    let d = m.dispatch();
    let listing = d.history(None, None, 1).await.unwrap();
    let id = &listing.sessions[0].reference;
    unavailable(&d, A).await;
    unavailable(&d, path.to_str().unwrap()).await;
    unavailable(&d, "../../secret").await;
    fs::set_permissions(&path, Permissions::from_mode(0o666)).unwrap();
    unavailable(&d, id).await;
    fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    let parent = path.parent().unwrap();
    fs::rename(parent, m.path("moved")).unwrap();
    symlink(m.path("moved"), parent).unwrap();
    unavailable(&d, id).await;
    fs::remove_file(parent).unwrap();
    fs::rename(m.path("moved"), parent).unwrap();
    assert_eq!(d.conversation(id.clone(), None, 1).await.unwrap().messages.len(), 1);
    fs::rename(&path, m.path("old-file")).unwrap();
    unavailable(&d, id).await;
    symlink(m.path("old-file"), &path).unwrap();
    unavailable(&d, id).await;
    fs::remove_file(&path).unwrap();
    log(&path, 2, &[meta(A), event("user", "replacement")]);
    unavailable(&d, id).await;
    let refreshed = d.history(None, None, 1).await.unwrap();
    assert_ne!(&refreshed.sessions[0].reference, id);
    assert_eq!(refreshed.sessions[0].title, "replacement");
}

#[tokio::test]
async fn hidden_only_claude_logs_are_never_listed_as_conversations() {
    let m = Machine::new();
    for (id, flag) in [(A, "isMeta"), (B, "isSidechain"), (C, "isCompactSummary")] {
        let mut hidden = claude(id, "user", json!("internal"));
        hidden[flag] = json!(true);
        log(&m.claude(id), 1, &[hidden]);
    }
    log(
        &m.claude(D),
        1,
        &[
            claude(D, "user", json!([{"type":"tool_result","content":"internal"}])),
            claude(D, "assistant", json!([{"type":"tool_use","input":{"key":"internal"}}])),
        ],
    );
    assert!(m.dispatch().history(None, None, 10).await.unwrap().sessions.is_empty());
}

#[tokio::test]
async fn partial_appends_recover_and_malformed_cursors_fail_closed() {
    use std::io::Write;
    let m = Machine::new();
    let path = m.claude(A);
    log(&path, 1, &[claude(A, "user", json!("first")), claude(A, "assistant", json!("second"))]);
    let d = m.dispatch();
    let id = d.history(None, None, 1).await.unwrap().sessions[0].reference.clone();
    let original = d.conversation(id.clone(), None, 1).await.unwrap();
    assert!(original.previous.is_some());
    let mut file = File::options().append(true).open(&path).unwrap();
    let next = format!("{}\n", claude(A, "user", json!("next question")));
    let (head, tail) = next.split_at(next.len() / 2);
    file.write_all(head.as_bytes()).unwrap();
    let partial = d.conversation(id.clone(), None, 2).await.unwrap();
    assert!(partial.truncated);
    assert_eq!(prose(&partial), [("user", "first"), ("assistant", "second")]);
    file.write_all(tail.as_bytes()).unwrap();
    let complete = d.conversation(id.clone(), None, 10).await.unwrap();
    assert!(!complete.truncated);
    assert_eq!(prose(&complete), [("user", "first"), ("assistant", "second"), ("user", "next question")]);
    assert!(complete.cursor > original.cursor);
    let earlier = d.conversation(id.clone(), original.previous, 10).await.unwrap();
    assert_eq!(prose(&earlier), [("user", "first")]);
    for before in [0, 1, partial.cursor, complete.cursor + 1, u64::MAX] {
        assert!(matches!(d.conversation(id.clone(), Some(before), 1).await, Err(DispatchError::NotFound(_))));
    }
}

#[tokio::test]
async fn messages_are_bounded_by_count_and_utf8_byte_budget_and_page_back_without_gaps() {
    let m = Machine::new();
    let mut lines = vec![meta(A)];
    for n in 0..34 {
        lines.push(event("user", &format!("question {n}")));
    }
    log(&m.codex(A), 2, &lines);
    let large = "🪐".repeat(15_000);
    let mut long = vec![meta(B)];
    for n in 0..4 {
        long.push(event("assistant", &format!("{n}{large}")));
    }
    log(&m.codex(B), 1, &long);
    let d = m.dispatch();
    let rows = d.history(None, None, 30).await.unwrap().sessions;
    let id = &rows[0].reference;
    let latest = d.conversation(id.clone(), None, u32::MAX).await.unwrap();
    assert_eq!(latest.messages.len(), 30);
    assert_eq!(prose(&latest)[0], ("user", "question 4"));
    assert_eq!(prose(&latest)[29], ("user", "question 33"));
    assert_eq!(latest.previous, Some(latest.messages[0].offset));
    let first = d.conversation(id.clone(), latest.previous, 30).await.unwrap();
    assert_eq!(first.messages.len(), 4);
    assert_eq!(prose(&first)[3], ("user", "question 3"));
    assert!(first.previous.is_none());
    let id = &rows[1].reference;
    let large_page = d.conversation(id.clone(), None, 30).await.unwrap();
    assert!(large_page.truncated);
    assert_eq!(large_page.messages.len(), 3);
    assert!(prose(&large_page).iter().all(|(_, s)| s.len() <= 48 * 1024 + '…'.len_utf8() && s.ends_with('…')));
    let first = d.conversation(id.clone(), large_page.previous, 30).await.unwrap();
    assert_eq!(first.messages.len(), 1);
    assert!(prose(&first)[0].1.starts_with('0'));
    assert!(first.previous.is_none());
}

#[tokio::test]
async fn bounded_list_scan_can_advance_beyond_bad_records_to_older_valid_sessions() {
    let m = Machine::new();
    for n in 0..61 {
        let id = format!("00000000-0000-4000-8000-{n:012}");
        log(&m.codex(&id), 3, &[event("user", "missing header")]);
    }
    for n in 0..31 {
        let id = format!("aaaaaaaa-0000-4000-8000-{n:012}");
        log(&m.codex(&id), 2, &[meta(&id), event("user", &format!("visible {n}"))]);
    }
    let d = m.dispatch();
    let bad = d.history(None, None, u32::MAX).await.unwrap();
    assert!(bad.sessions.is_empty());
    assert!(bad.next.is_some());
    let first = d.history(None, bad.next, u32::MAX).await.unwrap();
    assert_eq!(first.sessions.len(), 30);
    assert!(first.next.is_some());
    let last = d.history(None, first.next, u32::MAX).await.unwrap();
    assert_eq!(last.sessions.len(), 1);
    assert!(last.next.is_none());
    let distinct: std::collections::HashSet<_> =
        first.sessions.iter().chain(&last.sessions).map(|s| &s.title).collect();
    assert_eq!(distinct.len(), 31);
}
