//! Dispatch runs coding agents on this computer and streams their terminal
//! output and structured events over Plexus.

pub mod terminal;

#[cfg(unix)] mod claude;
#[cfg(unix)] mod codex;
#[cfg(unix)] mod jsonl;
mod events;
mod conversations;
mod messages;
mod history;
mod images;
mod options;
mod programs;
mod providers;
mod saved;
pub use dispatch::{Dispatch, DispatchError, ModelAvailability, ProviderAccess};
pub use providers::{ProviderRequest, ProviderStatus, ProviderError};
pub use programs::Programs;

use std::path::Path;
use std::sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}};

use events::EventLog;
use programs::Agent;

use terminal::{Backend, Event, Size, Spec, Status, Terminal};

struct Registry {
    backend: Box<dyn Backend>,
    programs: Programs,
    restoring: tokio::sync::Mutex<()>,
    sessions: Mutex<Vec<Held>>,
    next_id: AtomicU64,
    instance: std::hash::RandomState,
    history: Mutex<history::Index>,
    adopting: Mutex<()>,
    ledger: std::sync::OnceLock<Option<Arc<conversations::Ledger>>>,
}

const DEFAULT_SIZE: Size = Size { cols: 120, rows: 40 };

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

/// Agents in virtual terminals on this machine: start one, list them, watch
/// a terminal, type into it, resize it, end it.
#[plexus::activation]
pub mod dispatch {
    use super::*;
    use futures::{Stream, StreamExt};
    use plexus::{Bytes, Input, Json};

    /// Omitted values keep the program's defaults. The host validates each
    /// choice at launch, even when resuming a session with saved settings.
    #[serde(deny_unknown_fields)]
    pub struct LaunchOptions {
        /// Choose the exact route returned by the current computer and project.
        pub selection: Option<String>,
        pub model: Option<String>,
        pub effort: Option<String>,
        pub mode: Option<String>,
    }

    pub enum ModelAvailability {
        Ready,
        Fixed,
        #[wire("sign_in_required")]
        SignInRequired,
        Incompatible,
        Unverified,
    }

    /// The explicitly supported way to authorize this adapter. No access
    /// method itself grants permission to share or use a connection.
    pub enum ProviderAccess {
        #[wire("portable_key")]
        PortableKey,
        Delegated,
        #[wire("sign_in")]
        SignIn,
        Local,
        Unsupported,
    }

    pub struct ModelChoice {
        pub provider: String,
        pub profile: Option<String>,
        pub access: ProviderAccess,
        pub availability: ModelAvailability,
        pub reason: Option<String>,
        pub source: String,
        /// Stable public route identity. Compare it when refreshing a selection.
        pub binding: String,
        /// Opaque and short-lived. Rechecked against the live host on start.
        pub selection: String,
        pub id: String,
        pub label: String,
        pub efforts: Vec<String>,
    }

    pub struct CommandChoice {
        /// Invocation including the leading slash or dollar sign.
        pub name: String,
        pub description: String,
        pub kind: String,
    }

    /// A prompt is one message, including its line breaks. An interrupt
    /// requests cancellation of the turn and leaves the agent running.
    pub enum AgentInput {
        Prompt(String),
        Interrupt,
    }

    /// Public choices for one installed program and one approved folder.
    /// The top-level effort list applies to the program's default model.
    pub struct ChatCatalog {
        /// A launch of this program must explicitly select a route.
        pub requires_model: bool,
        /// This harness permits Dispatch to stage an image with attach.
        pub attachments: bool,
        pub models: Vec<ModelChoice>,
        pub efforts: Vec<String>,
        pub modes: Vec<String>,
        pub commands: Vec<CommandChoice>,
    }

    /// A session: one agent in one terminal.
    pub struct Session {
        pub id: String,
        /// Visible only on a connection authorized for private conversation history.
        pub conversation: Option<String>,
        /// Prefix for a client nonce. Binds retries to this session on this registration.
        pub destination: Option<String>,
        pub name: Option<String>,
        pub kind: String,
        pub agent: Option<String>,
        pub options: Option<LaunchOptions>,
        /// The public route accepted at launch, when visible to this writer.
        pub choice: Option<ModelChoice>,
        pub screen: bool,
        /// The directory it was started in.
        pub cwd: String,
        /// When it started, in milliseconds since the Unix epoch.
        pub started: u64,
        pub cols: u16,
        pub rows: u16,
        /// Still running. An ended session's last screen stays readable.
        pub alive: bool,
        /// How it ended: its exit code, or the signal that ended it.
        pub exit_code: Option<i32>,
        pub signal: Option<String>,
        /// Its process id, which is also its process group and session.
        pub pid: Option<u32>,
    }

    /// An opaque local history reference. Continue always rechecks eligibility.
    pub struct SavedConversation {
        pub reference: String,
        pub agent: String,
        pub title: String,
        pub project: Option<String>,
        pub updated: u64,
        pub archived: bool,
        pub resumable: bool,
        pub reason: Option<String>,
    }

    pub struct HistoryPage {
        pub sessions: Vec<SavedConversation>,
        pub next: Option<String>,
        pub unavailable: Vec<String>,
        pub truncated: bool,
    }

    /// One local session contributing to a conversation. No peer titles,
    /// snippets, sessions or counts are disclosed by a replica.
    pub struct ThreadSummary {
        pub conversation: String,
        pub session: String,
        pub started: u64,
        pub title: String,
        pub updated: u64,
        pub agent: String,
        pub project: Option<String>,
        pub sequence: u64,
        pub current: bool,
        pub shared: bool,
        pub proof: String,
    }

    /// A public turn on its executing computer. Use (sequence, turn) for
    /// total order. The live event range is (from, until] on this session.
    pub struct Turn {
        pub conversation: String,
        pub turn: String,
        pub sequence: u64,
        pub session: String,
        pub started: u64,
        pub time: u64,
        pub agent: String,
        pub project: Option<String>,
        pub model: Option<String>,
        pub effort: Option<String>,
        pub status: String,
        pub prompt: String,
        pub reply: Option<String>,
        pub from: u64,
        pub until: Option<u64>,
        /// Short-lived signed assignment and delivery state. Carries no prose.
        pub proof: String,
    }

    pub struct TurnPage {
        pub turns: Vec<Turn>,
        pub previous: Option<u64>,
    }

    /// One public response. Turn, actor and item identify the source across
    /// incremental updates, snapshots and replay. An absent actor is the root.
    pub struct AgentItem {
        pub session: String,
        pub offset: u64,
        /// Milliseconds since the Unix epoch.
        pub time: u64,
        pub agent: String,
        pub turn: Option<String>,
        pub actor: Option<String>,
        pub item: Option<String>,
        pub response: AgentResponse,
    }

    pub struct TokenUsage {
        pub input: u64,
        pub output: u64,
        pub cache_read: u64,
        pub cache_write: u64,
        /// Cost of the run so far. Do not add successive values.
        pub cumulative_cost_usd: Option<f64>,
    }

    pub struct SubagentUsage {
        pub total_tokens: u64,
        pub tool_uses: u64,
        pub duration_ms: u64,
    }

    pub struct PlanStep {
        pub step: String,
        pub status: String,
    }

    /// The public agent stream. A message replaces the text deltas for its
    /// item. Input events describe requests handled in the agent terminal.
    pub enum AgentResponse {
        #[wire("session.started")]
        SessionStarted {
            session: String, model: Option<String>, harness_version: Option<String>,
            permission_mode: Option<String>,
        },
        #[wire("turn.started")]
        TurnStarted { origin: String },
        #[wire("user.message")]
        UserMessage { text: String, by: Option<String> },
        #[wire("text.delta")]
        TextDelta { text: String },
        /// A published summary or plan, or an activity indicator with empty text.
        #[wire("thinking.delta")]
        ThinkingDelta { text: String, kind: String, snapshot: bool },
        Message { text: String },
        #[wire("tool.call")]
        ToolCall { id: String, name: String, input: Option<Json>, delta: Option<String> },
        #[wire("tool.result")]
        ToolResult {
            id: String, is_error: bool, output: Option<Json>, delta: Option<String>,
            status: Option<String>,
        },
        Tokens { usage: TokenUsage },
        #[wire("input.requested")]
        InputRequested { id: String, kind: String, description: Option<String> },
        #[wire("input.resolved")]
        InputResolved { id: String, outcome: String, by: Option<String> },
        #[wire("input.rerouted")]
        InputRerouted { id: String, route: String },
        #[wire("input.outcome_unknown")]
        InputOutcomeUnknown { id: String },
        #[wire("subagent.started")]
        SubagentStarted {
            id: String, parent: Option<String>, tool_use: Option<String>,
            agent_type: Option<String>, description: String, background: bool,
            depth: u32, resumed: bool,
        },
        #[wire("subagent.progress")]
        SubagentProgress {
            id: String, description: String, last_tool: Option<String>, usage: Option<SubagentUsage>,
        },
        #[wire("subagent.ended")]
        SubagentEnded {
            id: String, status: String, summary: Option<String>, usage: Option<SubagentUsage>,
        },
        #[wire("task.started")]
        TaskStarted {
            id: String, owner: Option<String>, tool_use: Option<String>,
            task_type: String, description: String,
        },
        #[wire("task.ended")]
        TaskEnded { id: String, status: String, summary: Option<String> },
        #[wire("turn.parked")]
        TurnParked { calls: Vec<String> },
        #[wire("turn.terminal")]
        TurnTerminal {
            status: String, detail: Option<String>, thread_disposition: Option<String>,
            stopped_by: Option<String>,
        },
        #[wire("run.ended")]
        RunEnded { run: String, reason: String, exit_code: Option<i32>, signal: Option<String> },
        /// Latest complete patch for this turn, replacing the last one.
        #[wire("codex.diff")]
        CodexDiff { diff: String },
        #[wire("codex.plan")]
        CodexPlan { explanation: Option<String>, steps: Vec<PlanStep> },
        #[wire("codex.goal")]
        CodexGoal { objective: Option<String>, status: String },
        #[wire("claude.status")]
        ClaudeStatus { status: String, permission_mode: Option<String> },
        /// Resets are Unix timestamps in seconds.
        #[wire("claude.rate_limit")]
        ClaudeRateLimit { status: String, resets_at: Option<u64>, limit_type: Option<String> },
        #[wire("claude.compact")]
        ClaudeCompact { trigger: String, pre_tokens: Option<u64> },
        /// A named extension without a dedicated variant. Only public data
        /// belongs here, including for an event from a newer provider release.
        Native { name: String, data: Json },
        /// A loss notice, including the unavailable range when known.
        Gap { reason: String, from: Option<u64>, to: Option<u64>, dropped: Option<u64> },
    }

    /// Chronological public items. Use previous as the next exclusive before
    /// bound. Follow from cursor using events(id, after) for live updates.
    pub struct MessagePage {
        pub messages: Vec<AgentItem>,
        pub previous: Option<u64>,
        pub cursor: u64,
        pub truncated: bool,
    }

    /// The screen as it is now: enough for a renderer that starts empty to
    /// draw it.
    pub struct Snapshot {
        /// Last output or resize drawn in this screen.
        pub offset: u64,
        pub cols: u16,
        pub rows: u16,
        /// Zero-based.
        pub cursor_row: u16,
        pub cursor_col: u16,
        pub cursor_hidden: bool,
        /// The program has switched to the alternate screen.
        pub alternate: bool,
        pub title: String,
        /// Escape sequences that draw this screen, with its colours,
        /// attributes, input modes, title and cursor, into a fresh terminal
        /// of this size: an xterm-style renderer writes them as they are.
        pub ansi: Bytes,
        /// The visible rows as plain text, a line each.
        pub text: String,
    }

    /// Screen and log records in the order the terminal produced them.
    pub enum Frame {
        /// First item for a watch opened without an offset.
        Screen(Snapshot),
        /// Bytes as the program wrote them, to be written to the renderer
        /// as they are.
        Output(Bytes),
        /// The terminal is now this size.
        Resized { cols: u16, rows: u16 },
        /// The program ended. Nothing follows.
        Ended { exit_code: Option<i32>, signal: Option<String> },
        /// No session has this id. Nothing follows.
        Missing(String),
        /// The output log could not be read at this offset. Nothing follows.
        Failed(String),
    }

    pub enum DispatchError {
        /// The computer could not verify its configured model metadata or profile.
        Discovery(String),
        /// The computer did not obtain a provider decision in time.
        DiscoveryTimeout(String),
        /// This device has read access only, or the requested start is outside the machine list.
        Refused(String),
        /// No session has this id.
        NotFound(String),
        /// The session has ended: it takes no more input and no resize.
        Ended(String),
        /// The directory is not an absolute path to a directory that exists.
        NoDirectory(String),
        /// Columns from 10 to 1000, rows from 2 to 500.
        BadSize(String),
        /// The program could not be started, or the terminal refused.
        Failed(String),
    }

    #[derive(Clone)]
    pub struct Dispatch {
        pub(super) registry: Arc<Registry>,
        pub(super) history_enabled: bool,
        pub(super) may_read_history: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
        pub(super) may_write: Arc<dyn Fn() -> bool + Send + Sync>,
        pub(super) providers: providers::Providers,
        pub(super) conversations: conversations::Access,
    }

    impl Default for Dispatch {
        fn default() -> Dispatch {
            Dispatch::new(Box::new(terminal::pty::Pty), Programs::default())
        }
    }

    impl Dispatch {
        /// Terminals from `backend`, each kind running its program from
        /// `programs`.
        pub fn new(backend: Box<dyn Backend>, programs: Programs) -> Dispatch {
            saved::load_continuations(&programs);
            Dispatch {
                registry: Arc::new(Registry { backend, programs, restoring: Default::default(), sessions: Mutex::default(), next_id: AtomicU64::new(1), instance: Default::default(), history: Mutex::default(), adopting: Mutex::default(), ledger: Default::default() }),
                history_enabled: false,
                may_read_history: None,
                may_write: Arc::new(|| true),
                providers: Default::default(),
                conversations: Default::default(),
            }
        }

        // A grant authorizes this connection for this exact session route.
        // Keep host callbacks outside the shared terminal registry lock.
        pub(super) fn require_session_write(&self, id: &str) -> Result<(), DispatchError> {
            self.require_write()?;
            self.check_session_access(id)?;
            let grant = self.registry.sessions.lock().unwrap().iter().find(|h| h.id == id)
                .map(|h| h.grant.clone()).ok_or_else(||DispatchError::NotFound(id.into()))?;
            self.providers.check(grant.as_ref())
        }

        fn term(&self, id: &str) -> Result<Arc<dyn Terminal>, DispatchError> {
            self.registry.sessions.lock().unwrap().iter().find(|h| h.id == id).map(|h| h.term.clone()).ok_or_else(|| DispatchError::NotFound(id.to_owned()))
        }

        fn screen_term(&self, id: &str) -> Result<Arc<dyn Terminal>, DispatchError> {
            self.check_session_access(id)?;
            let sessions = self.registry.sessions.lock().unwrap();
            let held = sessions.iter().find(|h| h.id == id).ok_or_else(|| DispatchError::NotFound(id.into()))?;
            if !held.screen { return Err(DispatchError::Failed("session has no screen".into())); }
            Ok(held.term.clone())
        }

        fn session(&self, id: &str) -> Result<Session, DispatchError> {
            self.check_session_access(id)?;
            let mut session = self.registry.sessions.lock().unwrap().iter().find(|h| h.id == id).map(describe).ok_or_else(|| DispatchError::NotFound(id.to_owned()))?;
            self.link_session(&mut session);
            Ok(session)
        }

        /// Fetch launch choices and public commands. Only writers can discover
        /// project skills. No process is started and no prompt is transmitted.
        pub async fn catalog(&self, kind: String, cwd: String) -> Result<ChatCatalog, DispatchError> {
            self.require_write()?;
            let dispatch = self.clone();
            let discovery = tokio::task::spawn_blocking(move || dispatch.public_catalog(&kind, Path::new(&cwd)));
            let catalog = tokio::time::timeout(std::time::Duration::from_secs(3),discovery).await
                .map_err(|_|ProviderError::Timeout)?.map_err(|_|ProviderError::Unavailable)??;
            self.require_write()?;
            Ok(catalog)
        }

        /// Start an agent in a new terminal in `cwd`; answers its session.
        /// The terminal is `cols` by `rows`, 120 by 40 unless said.
        pub async fn start(&self, kind: String, cwd: String, name: Option<String>, cols: Option<u16>, rows: Option<u16>, options: Option<LaunchOptions>) -> Result<Session, DispatchError> {
            // Both the Claude validator and the Codex socket rendezvous can take
            // seconds. Keep existing event streams and PTYs live during startup.
            let dispatch = self.clone();
            tokio::task::spawn_blocking(move || {
                let mut session = dispatch.start_session(kind, cwd, name, cols, rows, options)?;
                dispatch.link_session(&mut session);
                Ok(session)
            })
                .await.map_err(|_| DispatchError::Failed("agent launch failed".into()))?
        }

        fn start_session(&self, kind: String, cwd: String, name: Option<String>, cols: Option<u16>, rows: Option<u16>, options: Option<LaunchOptions>) -> Result<Session, DispatchError> {
            self.require_write()?;
            let size = size(cols.unwrap_or(DEFAULT_SIZE.cols), rows.unwrap_or(DEFAULT_SIZE.rows))?;
            // Only resume a handle loaded from this host's private catalog.
            if let Some(id) = kind.strip_prefix("resume:") {
                let _guard = self.registry.adopting.lock().unwrap();
                if options.is_some() {
                    return Err(DispatchError::Refused("resume uses saved launch options".into()));
                }
                let saved = &self.registry.programs.saved;
                let record = saved.lock().unwrap().remove(id).ok_or_else(|| DispatchError::NotFound(id.into()))?;
                if !self.can_access_owner(record.owner.as_deref()) {
                    saved.lock().unwrap().insert(id.into(),record);
                    return Err(DispatchError::NotFound(id.into()));
                }
                let result = self.open_session(record.kind.clone(), record.cwd.clone(), None, size, record.options.clone(), Some(&record));
                if result.is_err() { saved.lock().unwrap().insert(id.into(),record); }
                return result;
            }
            self.open_session(kind, cwd, name, size, options, None)
        }

        pub(super) fn open_session(&self, kind: String, cwd: String, name: Option<String>, size: Size, options: Option<LaunchOptions>, resume: Option<&saved::Saved>) -> Result<Session, DispatchError> {
            self.require_write()?;
            let program = self.registry.programs.programs.get(&kind)
                .ok_or_else(|| DispatchError::Refused("program is not listed".into()))?;
            let (argv, agent, screen) = program.launch();
            if let Some(expected) = resume.and_then(|r| r.native_profile.as_ref())
                && !history::same_profile(expected, agent.and_then(|a| history::profile_id(&self.registry.programs, a)).as_deref())
            {
                return Err(DispatchError::Refused("The native session profile changed".into()));
            }
            let (folder, cwd) = self.registry.programs.folder(Path::new(&cwd))?;
            let mut options = options;
            let mut env = self.registry.programs.env.clone();
            let approved = self.approve(&kind, &cwd, &mut options, resume, &mut env)?;
            self.require_write()?;
            // Keep the directory open through spawn so a renamed directory or replaced
            // symlink cannot move the child elsewhere after the authorization check.
            let spec = Spec { argv: argv.to_vec(), cwd: programs::fd_path(&folder), env, size };
            let started = resume.map_or_else(now_ms, |s| s.started);
            let owner = resume.and_then(|s| s.owner.clone());
            let manual = owner.as_ref().and_then(|_| self.registry.programs.conversations.as_ref())
                .map(|dir| dir.join("continuations"));
            let persistent = self.registry.programs.directory.as_ref().or(manual.as_ref())
                .filter(|_| matches!(agent, Some(Agent::Claude | Agent::Codex)));
            let id = if let Some(s) = resume { s.id.clone() }
                else if agent.is_some() { session_id().map_err(|_| DispatchError::Failed("Could not allocate session identity".into()))? }
                else { self.registry.next_id.fetch_add(1, Ordering::Relaxed).to_string() };
            let log = EventLog::new(&id, agent.map_or("", Agent::name));
            let native_profile = agent.and_then(|a| history::profile_id(&self.registry.programs, a));
            if let Some(dir) = persistent {
                let record = saved::Saved {
                    id:id.clone(), started, kind:kind.clone(), cwd:cwd.clone(),
                    agent:agent.unwrap().name().into(), native:resume.map(|s|s.native.clone()).unwrap_or_default(), options:options.clone(),
                    route:approved.route.clone(), choice:approved.choice.clone(), running:false, screen:None, owner:owner.clone(),
                    native_profile:native_profile.clone(),
                };
                let restart = self.registry.programs.directory.is_some() && self.registry.programs.restart_agents != Some(false);
                let _ = log.checkpoint.set(saved::Checkpoint::new(dir.clone(), record, restart));
            }
            if agent.is_some() {
                log.start_session(
                    options.as_ref().and_then(|o| o.model.clone()),
                    options.as_ref().and_then(|o| o.mode.clone()),
                );
            }
            self.require_write()?;
            let (term, screen, observer) = launch(self, spec, agent, screen, log.clone(), approved.args, approved.grant.as_ref())?;
            if let Some(checkpoint) = log.checkpoint.get()
                && checkpoint.launched(screen).is_err()
            {
                log.gap("Could not save running session state", None);
            }
            let images = Arc::new(images::Images::default());
            let ended = images.clone();
            let term: Arc<dyn Terminal> = Arc::from(term);
            let weak = Arc::downgrade(&term);
            let events = log.clone();
            term.on_exit(Box::new(move || {
                // Dropping the host registry tears down its PTYs. Only an
                // independent process exit should clear the restart intent.
                if weak.strong_count() != 0 { events.stopped(); }
                drop(observer);
                ended.close();
                if agent.is_some() {
                    let status = weak.upgrade().map_or(Status::Ended { code: None, signal: None }, |t| t.status());
                    events.end_run(status);
                }
            }));
            let plan = matches!(agent, Some(Agent::Codex))
                && options.as_ref().and_then(|o| o.mode.as_deref()) == Some("plan");
            let input = Arc::new(tokio::sync::Mutex::new(InputState { plan }));
            let held = Held { id, name, kind, agent, options, screen, cwd, started, term, log, images, input, grant:approved.grant, choice:approved.choice, owner, native_profile, route:approved.route };
            let session = describe(&held);
            self.registry.sessions.lock().unwrap().push(held);
            Ok(session)
        }

        /// Every session, running or ended, oldest first.
        pub fn sessions(&self) -> Vec<Session> {
            let scope = self.history_scope();
            let mut rows: Vec<_> = self.registry.sessions.lock().unwrap().iter()
                .filter(|held| held.owner.is_none() || held.owner == scope)
                .map(|held| (held.kind.clone(), describe(held))).collect();
            rows.extend(self.registry.programs.saved.lock().unwrap().values()
                .filter(|saved| saved.owner.is_none() || saved.owner == scope)
                .map(|saved| (saved.kind.clone(), saved.session())));
            // Identity checks can call the host. Release both registry locks first.
            let mut sessions: Vec<_> = rows.into_iter().map(|(kind, mut session)| {
                if let Some(choice) = &session.choice
                    && !self.can_read_choice(&kind, &session.cwd, choice) {
                    session.choice = None;
                }
                self.link_session(&mut session);
                session
            }).collect();
            sessions.sort_by_key(|s| s.started);
            sessions
        }

        /// Discover conversations saved outside Dispatch. Only an authorized
        /// owner can read them. Omit after to refresh the computer index.
        pub async fn history(&self, agent: Option<String>, after: Option<String>, limit: u32) -> Result<HistoryPage, DispatchError> {
            self.read_history(move |registry| history::list(registry, agent, after, limit)).await
        }

        /// Read earlier user and assistant messages. Does not resume or send.
        pub async fn conversation(&self, reference: String, before: Option<u64>, limit: u32) -> Result<MessagePage, DispatchError> {
            self.read_history(move |registry| history::read(registry, reference, before, limit)).await
        }

        /// Explicitly continue an eligible native conversation. Never submit a prompt.
        pub async fn adopt(&self, reference: String) -> Result<Session, DispatchError> {
            let dispatch = self.clone();
            self.write_history(move |_| history::adopt(&dispatch, &reference)).await
        }

        /// List the local sessions and durable conversation fragments this owner can read.
        pub async fn threads(&self) -> Result<Vec<ThreadSummary>, DispatchError> {
            let dispatch = self.clone();
            self.read_history(move |_| dispatch.thread_summaries()).await
        }

        /// Page public turns from the executing computer, in chronological order.
        pub async fn thread(&self, conversation: String, before: Option<u64>, limit: u32) -> Result<TurnPage, DispatchError> {
            let dispatch = self.clone();
            self.read_history(move |_| dispatch.turn_page(&conversation, before, limit)).await
        }

        /// Allocate one immutable destination. A nonce is destination, dot, UUID.
        /// A signed previous turn proves conversation membership across computers.
        pub async fn assign(&self, id: String, started: u64, conversation: Option<String>, nonce: String, previous: Option<String>) -> Result<Turn, DispatchError> {
            let dispatch = self.clone();
            self.write_history(move |_| dispatch.assign_turn(&id, started, conversation.as_deref(), &nonce, previous.as_deref())).await
        }

        /// Claim an assigned turn durably before delivery. Subsequent calls only
        /// reconcile the original submission, including after a lost acknowledgement.
        pub async fn submit(&self, turn: String, text: String) -> Result<Turn, DispatchError> {
            self.require_write()?;
            let receipt = self.submit_turn(&turn, text).await?;
            self.require_write()?;
            Ok(receipt)
        }

        /// Look up a turn ID or its original nonce without attempting delivery.
        pub async fn delivery(&self, turn: String) -> Result<Turn, DispatchError> {
            let dispatch = self.clone();
            self.read_history(move |_| dispatch.lookup_turn(&turn)).await
        }

        /// Merge a registered peer's signed assignment. Grants no execution authority.
        pub async fn replicate(&self, proof: String) -> Result<(), DispatchError> {
            let dispatch = self.clone();
            self.write_history(move |_| dispatch.merge_turn(&proof)).await
        }

        /// Replay the session's structured items after the supplied offset, then follow live.
        pub fn events(&self, id: String, after: Option<u64>) -> Result<impl Stream<Item = AgentItem>, DispatchError> {
            self.check_session_access(&id)?;
            let log = self.registry.sessions.lock().unwrap().iter().find(|h| h.id == id)
                .map(|h| h.log.clone()).ok_or(DispatchError::NotFound(id))?;
            log.read(after.unwrap_or(0))
        }

        fn chat_log(&self, id: String, started: u64) -> Result<Arc<EventLog>, DispatchError> {
            self.check_session_access(&id)?;
            self.registry.sessions.lock().unwrap().iter()
                .find(|h| h.id == id && h.started == started)
                .map(|h| h.log.clone()).ok_or(DispatchError::NotFound(id))
        }

        /// Return 1–30 public items strictly before an event offset.
        pub fn messages(&self, id: String, started: u64, before: Option<u64>, limit: u32) -> Result<MessagePage, DispatchError> {
            Ok(self.chat_log(id, started)?.page(before, limit))
        }

        /// A session's screen as it is now; an ended session's last screen.
        pub fn screen(&self, id: String) -> Result<Snapshot, DispatchError> {
            Ok(screen(self.screen_term(&id)?.snapshot()))
        }

        /// With no offset, draw the current screen and follow. With an offset,
        /// replay every subsequent output and resize, then follow the same log.
        pub fn watch(&self, id: String, after: Option<u64>) -> impl Stream<Item = Frame> {
            let (first, events) = match self.screen_term(&id) {
                Ok(term) => {
                    let (snapshot, events) = term.watch(after);
                    (snapshot.map(|s| Frame::Screen(screen(s))), events)
                }
                Err(DispatchError::Failed(reason)) => (Some(Frame::Failed(reason)), futures::stream::empty().boxed()),
                Err(_) => (Some(Frame::Missing(id)), futures::stream::empty().boxed()),
            };
            futures::stream::iter(first).chain(events.map(|event| match event {
                Event::Output(bytes) => Frame::Output(bytes),
                Event::Resized(s) => Frame::Resized { cols: s.cols, rows: s.rows },
                Event::Ended(status) => ended(status),
                Event::Failed(error) => Frame::Failed(error),
            }))
        }

        /// Send one structured action. Acceptance is not evidence of a reply.
        /// Watch events for user.message and the subsequent turn outcome.
        pub async fn send(&self, id: String, action: AgentInput) -> Result<(), DispatchError> {
            self.send_input(id, action, None).await
        }

        pub(super) async fn send_input(&self, id: String, action: AgentInput, turn: Option<&Turn>) -> Result<(), DispatchError> {
            self.require_write()?;
            let (term, screen, input, log) = {
                let sessions = self.registry.sessions.lock().unwrap();
                let held = sessions.iter().find(|h| h.id == id).ok_or_else(|| DispatchError::NotFound(id.clone()))?;
                if held.agent.is_none() {
                    return Err(DispatchError::Refused("expected a structured agent".into()));
                }
                (held.term.clone(), held.screen, held.input.clone(), held.log.clone())
            };
            if let AgentInput::Prompt(text) = &action
                && (text.len() > 1024 * 1024 || text.trim().is_empty()
                    || text.chars().any(|c| c.is_control() && !matches!(c, '\n' | '\t'))) {
                return Err(DispatchError::Refused("invalid prompt or over 1 MiB".into()));
            }
            // Serialize paste + Enter across paired devices too. Do not hold
            // the session registry while waiting or touching the terminal.
            let mut state = input.lock().await;
            self.require_session_write(&id)?;
            if term.status() != Status::Running { return Err(DispatchError::Ended(id)); }
            if let (Some(turn), AgentInput::Prompt(text)) = (turn, &action) {
                if state.plan && text.starts_with('/') && !text.starts_with("/plan ") {
                    return Err(DispatchError::Refused("start plan mode with a task".into()));
                }
                if !self.claim_turn(turn, &log, text)? {
                    return Err(DispatchError::Refused("This turn has already been submitted".into()));
                }
                self.require_session_write(&id)?;
            }
            if !screen {
                return term.agent_input(action).map_err(|e| write_error(&id, e));
            }
            let AgentInput::Prompt(mut text) = action else {
                return term.write(vec![27]).map_err(|e| write_error(&id, e));
            };
            if state.plan && !text.starts_with("/plan ") {
                if text.starts_with('/') {
                    return Err(DispatchError::Refused("start plan mode with a task".into()));
                }
                text.insert_str(0, "/plan ");
            }
            term.write(format!("\x1b[200~{text}\x1b[201~").into_bytes()).map_err(|e| write_error(&id, e))?;
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            self.require_session_write(&id)?;
            term.write(vec![b'\r']).map_err(|e| write_error(&id, e))?;
            state.plan = false;
            Ok(())
        }

        /// Write a single chunk of keys and acknowledge the accepted byte count.
        pub fn write(&self, id: String, keys: Bytes) -> Result<u64, DispatchError> {
            self.require_write()?;
            let count = keys.len() as u64;
            let (term, input) = {
                let sessions = self.registry.sessions.lock().unwrap();
                let held = sessions.iter().find(|h| h.id == id).ok_or_else(|| DispatchError::NotFound(id.clone()))?;
                (held.term.clone(),held.input.clone())
            };
            let _guard = input.try_lock().map_err(|_| DispatchError::Failed("agent input in progress".into()))?;
            self.require_session_write(&id)?;
            term.write(keys).map_err(|e| write_error(&id, e))?;
            Ok(count)
        }

        /// Keep one PNG, JPEG, GIF or WebP image for a session's program to
        /// read and answer its path. The machine picks the name. The file
        /// goes when the session ends.
        pub fn attach(&self, id: String, image: Bytes) -> Result<String, DispatchError> {
            self.require_session_write(&id)?;
            let kind = images::kind(&image).ok_or_else(|| DispatchError::Refused("not a PNG, JPEG, GIF or WebP image".into()))?;
            let held = {
                let sessions = self.registry.sessions.lock().unwrap();
                let held = sessions.iter().find(|h| h.id == id).ok_or_else(|| DispatchError::NotFound(id.clone()))?;
                if held.term.status() != Status::Running { return Err(DispatchError::Ended(id)); }
                if self.registry.programs.structured(&held.kind).is_ok_and(|p| !p.attachments.unwrap_or(!matches!(p.agent, Agent::Jsonl))) {
                    return Err(DispatchError::Refused("this harness does not accept attachments".into()));
                }
                held.images.clone()
            };
            held.keep(&image, kind)
        }

        /// Type into a session: the bytes streamed in, as they come.
        /// Control keys included (Enter is `\r`, Ctrl-C `\x03`, Down
        /// `\x1b[B`). Answers how many bytes went in, once the input ends.
        pub async fn type_(&self, id: String, keys: Input<Bytes>) -> Result<u64, DispatchError> {
            self.require_session_write(&id)?;
            self.term(&id)?;
            let mut keys = keys;
            let mut sent = 0u64;
            while let Some(chunk) = keys.next().await {
                let chunk = chunk.map_err(|f| DispatchError::Failed(f.message))?;
                sent += self.write(id.clone(), chunk)?;
            }
            Ok(sent)
        }

        /// Reply to one live adapter request. Acceptance only queues the answer.
        /// Terminal-owned requests can only be handled in the original terminal.
        pub async fn answer(&self, id: String, started: u64, request: String, decision: String) -> Result<(), DispatchError> {
            self.require_write()?;
            if request.is_empty() || request.len() > 128 || decision.trim().is_empty() || decision.len() > 8192
                || decision.chars().any(|c| c.is_control() && !matches!(c, '\n' | '\t')) {
                return Err(DispatchError::Refused("invalid response".into()));
            }
            let (term, input) = {
                let sessions = self.registry.sessions.lock().unwrap();
                let held = sessions.iter().find(|h| h.id == id && h.started == started)
                    .ok_or_else(|| DispatchError::NotFound(id.clone()))?;
                (held.term.clone(), held.input.clone())
            };
            let _guard = input.lock().await;
            self.require_session_write(&id)?;
            if !Arc::ptr_eq(&term, &self.term(&id)?) || term.status() != Status::Running {
                return Err(DispatchError::Ended(id));
            }
            term.answer(&request, &decision).map_err(|e| match e.kind() {
                std::io::ErrorKind::Unsupported => DispatchError::Refused("respond in the agent terminal".into()),
                std::io::ErrorKind::InvalidInput => DispatchError::Refused("invalid or expired request".into()),
                _ => write_error(&id, e),
            })
        }

        /// Resize a session's terminal to `cols` by `rows`.
        /// The program is told, and every watcher gets the new size.
        pub fn resize(&self, id: String, cols: u16, rows: u16) -> Result<Session, DispatchError> {
            self.require_session_write(&id)?;
            let size = size(cols, rows)?;
            self.screen_term(&id)?.resize(size).map_err(|_| DispatchError::Ended(id.clone()))?;
            self.session(&id)
        }

        /// End a session, its whole process group, and free its terminal.
        /// Everything in its process group and session is hung up on and
        /// told to end, and killed after three seconds if it has not.
        /// Answers once it has ended; its last screen stays readable.
        pub async fn stop(&self, id: String) -> Result<Session, DispatchError> {
            self.require_session_write(&id)?;
            let (term,log) = self.registry.sessions.lock().unwrap().iter()
                .find(|h| h.id == id).map(|h| (h.term.clone(), h.log.clone()))
                .ok_or_else(|| DispatchError::NotFound(id.clone()))?;
            log.stopped();
            let _ = term.stop().await;
            self.session(&id)
        }
    }
}

use crate::dispatch::{Frame, Session, Snapshot};

struct InputState {
    plan: bool,
}

struct Held {
    owner: Option<String>,
    native_profile: Option<String>,
    route: Option<String>,
    choice: Option<dispatch::ModelChoice>,
    grant: Option<providers::Grant>,
    id: String,
    name: Option<String>,
    kind: String,
    cwd: String,
    started: u64,
    term: Arc<dyn Terminal>,
    agent: Option<Agent>,
    options: Option<dispatch::LaunchOptions>,
    screen: bool,
    log: Arc<EventLog>,
    images: Arc<images::Images>,
    input: Arc<tokio::sync::Mutex<InputState>>,
}

#[derive(Default, serde::Serialize)]
pub struct LaunchChoices {
    pub folders: Vec<String>,
    pub agents: std::collections::BTreeMap<String, String>,
}

impl Dispatch {
    /// Restore only the running set of this host, after acquiring its daemon
    /// lock. Never start a turn, replay input, or expose a bulk-start RPC.
    /// Explicit resume and startup compete for the same single-use handle.
    pub async fn restore_agents(&self) -> usize {
        self.restore_running(true).await
    }

    /// At local startup there is no signed browser grant yet. Leave any
    /// profile-backed records for the first authorized terminal connection.
    pub async fn restore_local_agents(&self) -> usize {
        self.restore_running(false).await
    }

    async fn restore_running(&self, profiles: bool) -> usize {
        use futures::StreamExt;
        let _guard = self.registry.restoring.lock().await;
        if self.require_write().is_err() {
            return 0;
        }
        let programs = &self.registry.programs;
        if programs.restart_agents == Some(false) {
            // A later change of policy must not bring back an old running set.
            if let Some(dir) = &programs.directory {
                for saved in programs.saved.lock().unwrap().values_mut().filter(|s| s.running) {
                    if saved.disarm(dir).is_err() {
                        eprintln!("Could not clear an agent's restart state.");
                    }
                }
            }
            return 0;
        }
        // Provider checks may read the host's own store. Leave the session
        // catalog unlocked while deciding which profiles this writer has.
        let pending: Vec<_> = programs.saved.lock().unwrap().values()
            .filter(|s| s.running).cloned().collect();
        let ids: Vec<_> = pending.into_iter().filter(|s| self.can_access_owner(s.owner.as_deref())).filter(|s| {
            s.choice.as_ref().is_none_or(|c| c.profile.is_none())
                || (profiles && self.has_resume_profile(s))
        }).map(|s| s.id).collect();
        let requested = ids.len();
        let restored = futures::stream::iter(ids)
            .map(|id| async move {
                match self.start(format!("resume:{id}"), String::new(), None, None, None, None).await {
                    Ok(session) => session.alive,
                    Err(_) => {
                        // Leave a failed launch available for manual review. A
                        // future reconnect must not keep trying the same route.
                        if let Some(dir) = &self.registry.programs.directory
                            && let Some(record) = self.registry.programs.saved.lock().unwrap().get_mut(&id)
                            && record.disarm(dir).is_err()
                        {
                            eprintln!("Could not save the failed agent's restart state.");
                        }
                        false
                    }
                }
            })
            .buffer_unordered(4)
            .filter(|ok| std::future::ready(*ok))
            .count().await;
        if restored != requested {
            eprintln!("Restored {restored} of {requested} agents. Check remaining sessions before resuming.");
        }
        restored
    }

    /// A private launch picker only needs configured roots and structured
    /// agent identifiers. Never send arguments, environment or saved sessions.
    /// The start call still checks the requested program and opened directory.
    pub fn launch_choices(&self) -> LaunchChoices {
        let programs = &self.registry.programs;
        LaunchChoices {
            folders: programs.folders.iter().filter_map(|p| p.to_str().map(str::to_owned)).collect(),
            agents: programs.programs.iter().filter_map(|(name, p)| {
                Some((name.clone(), p.launch().1?.name().to_owned()))
            }).collect(),
        }
    }

    fn require_write(&self) -> Result<(), DispatchError> {
        if (self.may_write)() { Ok(()) } else { Err(DispatchError::Refused("device may only watch".into())) }
    }

    /// Enable only for local owners or behind a signed, owner-only method gate.
    pub fn with_harness_history(&self, enabled: bool) -> Self {
        Self { history_enabled: enabled, may_read_history: None, ..self.clone() }
    }

    /// A separately signed owner-read decision may remain live when typing
    /// is disabled. It can never enable history on an unprivileged mount.
    pub fn with_history_read_access(&self, check: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        Self { may_read_history: Some(Arc::new(check)), ..self.clone() }
    }

    async fn write_history<T: Send + 'static>(&self, write: impl FnOnce(&Registry) -> Result<T, DispatchError> + Send + 'static) -> Result<T, DispatchError> {
        self.require_write()?;
        let answer = self.read_history(write).await?;
        self.require_write()?;
        Ok(answer)
    }

    async fn read_history<T: Send + 'static>(&self, read: impl FnOnce(&Registry) -> Result<T, DispatchError> + Send + 'static) -> Result<T, DispatchError> {
        self.owner_scope()?;
        let registry = self.registry.clone();
        let answer = tokio::task::spawn_blocking(move || read(&registry)).await
            .map_err(|_| DispatchError::Failed("History unavailable".into()))??;
        self.owner_scope()?;
        Ok(answer)
    }

    /// Mount the same sessions with writes checked against a live device policy.
    pub fn with_write_access(&self, check: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        Self { may_write: Arc::new(check), ..self.clone() }
    }
}

#[cfg(unix)] use claude::session_id;

#[cfg(windows)]
fn session_id() -> std::io::Result<String> {
    Err(std::io::Error::new(std::io::ErrorKind::Unsupported,"Agent resume is unavailable on Windows"))
}

type Launched = (Box<dyn Terminal>, bool, Option<Box<dyn Send>>);

#[cfg(windows)]
fn launch(dispatch: &Dispatch, spec: Spec, agent: Option<Agent>, _: bool, log: Arc<EventLog>, _: Vec<String>, _: Option<&providers::Grant>)
    -> Result<Launched, DispatchError>
{
    if agent.is_some() { return Err(DispatchError::Failed("Structured agent sessions require Unix".into())); }
    log.close();
    Ok((dispatch.registry.backend.start(spec).map_err(|e|DispatchError::Failed(e.to_string()))?, true, None))
}

#[cfg(unix)]
fn launch(dispatch: &Dispatch, mut spec: Spec, agent: Option<Agent>, screen: bool, log: Arc<EventLog>, extra: Vec<String>, grant: Option<&providers::Grant>)
    -> Result<Launched,DispatchError>
{
    let check = || {
        if !(dispatch.may_write)() { return Err(DispatchError::Refused("device may only watch".into())); }
        dispatch.providers.check(grant)
    };
    let failed = |e: std::io::Error| DispatchError::Failed(if grant.is_some() {
        "could not launch the selected provider route".into()
    } else { e.to_string() });
    check()?;
    // These flags belong to the interactive client. Keep them out of Claude's
    // plugin validator and Codex's app-server, ahead of any resume subcommand.
    let insert_at = spec.argv.len();
    let guard: Box<dyn Send> = match agent {
        Some(Agent::Claude) if screen => match claude::prepare(&mut spec, log.clone()) {
            Ok(collector) => Box::new(collector),
            Err(e) if grant.is_some() => return Err(failed(e)),
            Err(_) => return launch(dispatch, spec, agent, false, log, extra, grant),
        },
        Some(Agent::Claude) => {
            spec.argv.extend(extra);
            return Ok((claude::headless(spec, log).map_err(failed)?, false, None));
        }
        Some(Agent::Jsonl) => {
            spec.argv.extend(extra);
            return Ok((jsonl::headless(spec, log).map_err(failed)?, false, None));
        }
        Some(Agent::Codex) => {
            let server = codex::prepare(&mut spec, log.clone()).map_err(failed)?;
            // Only the private app-server talks to the provider. Its TUI
            // connects over the session socket and needs no profile key.
            if grant.is_some() {
                spec.env.remove("OPENAI_API_KEY");
                spec.env.remove("CODEX_API_KEY");
            }
            Box::new(server)
        }
        None => {
            log.close();
            return Ok((dispatch.registry.backend.start(spec).map_err(failed)?, true, None));
        }
    };
    spec.argv.splice(insert_at..insert_at, extra);
    // Validation or the Codex rendezvous can outlast a live user grant.
    check()?;
    Ok((dispatch.registry.backend.start(spec).map_err(failed)?, true, Some(guard)))
}

fn write_error(id: &str, error: std::io::Error) -> DispatchError {
    if error.kind() == std::io::ErrorKind::BrokenPipe {
        DispatchError::Ended(id.into())
    } else {
        DispatchError::Failed(error.to_string())
    }
}

fn size(cols: u16, rows: u16) -> Result<Size, DispatchError> {
    if !(10..=1000).contains(&cols) || !(2..=500).contains(&rows) {
        return Err(DispatchError::BadSize(format!("{cols}x{rows}")));
    }
    Ok(Size { cols, rows })
}

fn ended(status: Status) -> Frame {
    match status {
        Status::Ended { code, signal } => Frame::Ended { exit_code: code, signal },
        Status::Running => Frame::Ended { exit_code: None, signal: None },
    }
}

fn screen(s: terminal::Snapshot) -> Snapshot {
    Snapshot {
        offset: s.offset,
        cols: s.size.cols,
        rows: s.size.rows,
        cursor_row: s.cursor.0,
        cursor_col: s.cursor.1,
        cursor_hidden: s.cursor_hidden,
        alternate: s.alternate,
        title: s.title,
        ansi: s.ansi,
        text: s.text,
    }
}

fn describe(h: &Held) -> Session {
    let size = h.term.size();
    let (alive, exit_code, signal) = match h.term.status() {
        Status::Running => (true, None, None),
        Status::Ended { code, signal } => (false, code, signal),
    };
    Session {
        id: h.id.clone(),
        conversation: None,
        destination: None,
        name: h.name.clone(),
        kind: h.kind.clone(),
        agent: h.agent.map(|a| a.name().to_owned()),
        options: h.options.clone(),
        choice: h.choice.clone(),
        screen: h.screen,
        cwd: h.cwd.clone(),
        started: h.started,
        cols: size.cols,
        rows: size.rows,
        alive,
        exit_code,
        signal,
        pid: h.term.pid(),
    }
}
