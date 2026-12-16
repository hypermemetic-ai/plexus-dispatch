//! Machine-defined launch choices. Only the short public labels go on the wire.
//! Validate against the same choices again at start, even for a stale picker.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;

use crate::dispatch::{ChatCatalog, CommandChoice, LaunchOptions, ModelChoice};
use crate::programs::{Agent, AgentProgram, Program, Programs};
use crate::{DispatchError, ModelAvailability, ProviderAccess};

const MAX_MODELS: usize = 64;
const MAX_SHORTCUTS: usize = 128;
const MAX_DESCRIPTION: usize = 320;

fn token(s: &str) -> bool {
    s.len() <= 64
        && s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

fn model_id(id: &str) -> bool {
    id.len() <= 128 && id.split(['/', ':']).all(token)
}

fn display(s: &str, max: usize) -> bool {
    s.len() <= max && !s.chars().any(char::is_control)
}

fn valid_efforts(values: &[String]) -> bool {
    let mut seen = BTreeSet::new();
    values.len() <= 16 && values.iter().all(|v| token(v) && seen.insert(v))
}

impl AgentProgram {
    pub(crate) fn validate_options(&self) -> io::Result<()> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid agent launch choices");
        let models = self.models.as_deref().unwrap_or_default();
        let mut ids = BTreeSet::new();
        if self.provider.as_deref().is_some_and(|s| !token(s))
            || self.profile.as_deref().is_some_and(|s| !token(s))
            || self.model_catalog.as_ref().is_some_and(|p| !p.is_absolute())
            || (matches!(self.agent, Agent::Jsonl) && self.model_catalog.is_some())
            || models.len() > MAX_MODELS
            || !valid_efforts(self.efforts.as_deref().unwrap_or_default())
            || models.iter().any(|m| {
                !model_id(&m.id)
                    || m.argument.as_deref().is_some_and(|id| !model_id(id))
                    || m.provider.as_deref().is_some_and(|s| !token(s))
                    || m.profile.as_deref().is_some_and(|s| !token(s))
                    || !ids.insert((
                        &m.id,
                        m.provider.as_deref().or(self.provider.as_deref()).unwrap_or(self.agent.provider()),
                        m.profile.as_deref().or(self.profile.as_deref()),
                    ))
                    || m.label.as_ref().is_some_and(|s| s.trim().is_empty() || !display(s, 128))
                    || !valid_efforts(&m.efforts)
            })
        {
            return Err(invalid());
        }
        let mut names = BTreeSet::new();
        for (choices, prefix) in [(&self.commands, '/'), (&self.skills, self.skill_prefix())] {
            let Some(choices) = choices else { continue };
            if choices.len() > MAX_SHORTCUTS
                || choices.iter().any(|c| {
                    !c.name
                        .strip_prefix(prefix)
                        .is_some_and(|name| name.len() <= 128 && name.split(':').all(token))
                        || !names.insert(&c.name)
                        || !display(&c.description, MAX_DESCRIPTION)
                })
            {
                return Err(invalid());
            }
        }
        Ok(())
    }

    fn skill_prefix(&self) -> char {
        match self.agent {
            Agent::Codex => '$',
            Agent::Claude | Agent::Jsonl => '/',
        }
    }

    // Never append conflicting switches to the machine's fixed argv. Do not
    // echo their values (or environment values) in the catalog or errors.
    fn flag(&self, name: &str) -> bool {
        self.argv.iter().skip(1).any(|a| a == name || a.strip_prefix(name).is_some_and(|s| s.starts_with('=')))
    }

    fn values<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> {
        self.argv.iter().enumerate().skip(1).filter_map(move |(i, a)| {
            if a == name {
                self.argv.get(i + 1).map(String::as_str)
            } else {
                a.strip_prefix(name)?.strip_prefix('=')
            }
        })
    }

    fn codex_setting(&self, key: &str) -> Option<&str> {
        let mut args = self.argv.iter().skip(1);
        while let Some(arg) = args.next() {
            let value = match arg.as_str() {
                "-c" | "--config" => args.next().map(String::as_str),
                _ => arg.strip_prefix("--config=").or_else(|| arg.strip_prefix("-c")),
            };
            if let Some((name, value)) = value.and_then(|s| s.trim_start_matches('=').split_once('='))
                && name.trim().trim_matches(['"', '\'']) == key
            {
                return Some(value.trim());
            }
        }
        None
    }

    fn plan_available(&self) -> bool {
        if self.plan == Some(false) || self.flag("--") {
            return false;
        }
        match self.agent {
            Agent::Jsonl => false,
            Agent::Claude => !self.flag("--permission-mode") && !self.flag("--dangerously-skip-permissions"),
            Agent::Codex => {
                self.screen != Some(false)
                    && !self.flag("--disable-slash-commands")
                    && self.commands.as_ref().is_none_or(|cs| cs.iter().any(|c| c.name == "/plan"))
            }
        }
    }

    pub(crate) fn choices(&self, programs: &Programs) -> Result<ChatCatalog, DispatchError> {
        let end = self.flag("--");
        let (fixed_model, fixed_effort) = match self.agent {
            Agent::Jsonl => (false, self.flag("--effort")),
            Agent::Claude => (
                programs.env.contains_key("ANTHROPIC_MODEL"),
                self.flag("--effort") || programs.env.contains_key("CLAUDE_CODE_EFFORT_LEVEL"),
            ),
            Agent::Codex => (
                self.argv.iter().skip(1).any(|s| s.starts_with("-m")) || self.codex_setting("model").is_some(),
                self.codex_setting("model_reasoning_effort").is_some(),
            ),
        };
        let fixed_model = end || fixed_model || self.flag("--model");
        let mut models: Vec<ModelChoice> = if self.models.as_ref().is_some_and(Vec::is_empty) {
            Vec::new()
        } else if fixed_model {
            let mut fixed = ModelChoice::hint(
                self.agent,
                "fixed",
                "default".into(),
                "Machine default".into(),
                self.efforts.clone().unwrap_or_default(),
            );
            fixed.availability = ModelAvailability::Fixed;
            vec![fixed]
        } else if let Some(configured) = &self.models {
            configured
                .iter()
                .map(|m| {
                    ModelChoice::hint(
                        self.agent,
                        "configured",
                        m.id.clone(),
                        m.label.as_ref().unwrap_or(&m.id).clone(),
                        m.efforts.clone(),
                    )
                })
                .collect()
        } else {
            provider_models(self, programs)?
        };
        for (index, choice) in models.iter_mut().enumerate() {
            let configured = self.models.as_ref().and_then(|ms| ms.get(index)).filter(|_| !fixed_model);
            let provider = configured.and_then(|m| m.provider.as_ref()).or(self.provider.as_ref());
            if let Some(provider) = provider {
                choice.provider.clone_from(provider);
            }
            choice.profile = configured.and_then(|m| m.profile.as_ref()).or(self.profile.as_ref()).cloned();
            choice.access = configured.and_then(|m| m.access).or(self.access).unwrap_or_else(|| {
                if choice.provider == "local" {
                    ProviderAccess::Local
                } else if choice.provider == self.agent.provider() {
                    ProviderAccess::SignIn
                } else {
                    ProviderAccess::Unsupported
                }
            });
        }
        let efforts = if end || fixed_effort {
            for model in &mut models {
                model.efforts.clear();
            }
            Vec::new()
        } else if let Some(values) = &self.efforts {
            values.clone()
        } else {
            // Without a selected model only offer levels shared across models.
            models
                .first()
                .map(|m| {
                    m.efforts
                        .iter()
                        .filter(|value| models.iter().all(|other| other.efforts.contains(value)))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default()
        };
        Ok(ChatCatalog {
            requires_model: self.requires_model(),
            attachments: self.attachments.unwrap_or(!matches!(self.agent, Agent::Jsonl)),
            models,
            efforts,
            modes: if self.plan_available() { vec!["plan".into()] } else { Vec::new() },
            commands: Vec::new(),
        })
    }
}

// Fallback choices from Claude Code 2.1.347 stream-json initialize and Codex
// 0.178.0 app-server model/list, each in a clean home. These describe the
// clients, not account entitlements. Explicit machine lists take precedence.
fn provider_models(program: &AgentProgram, programs: &Programs) -> Result<Vec<ModelChoice>, DispatchError> {
    let agent = program.agent;
    #[cfg(unix)]
    if let Some(path) = &program.model_catalog {
        return discovery::snapshot(agent, path);
    }
    let levels = ["low", "medium", "high", "xhigh", "max", "ultra", "persistent"];
    let choice = |id: &str, label: &str, n| {
        ModelChoice::hint(
            agent,
            "fallback",
            id.to_owned(),
            label.to_owned(),
            levels[..n].iter().map(|s| (*s).to_owned()).collect(),
        )
    };
    Ok(match agent {
        Agent::Jsonl => Vec::new(),
        Agent::Claude => vec![
            choice("opus", "Opus", 5),
            choice("fable", "Fable", 5),
            choice("sonnet", "Sonnet", 5),
            choice("haiku", "Haiku", 5),
        ],
        Agent::Codex => {
            #[cfg(unix)]
            if let Some(models) = discovery::cached_models(programs)? {
                return Ok(models);
            }
            vec![
                choice("gpt-6.3-astra", "GPT-6.3-Astra", 7),
                choice("gpt-6.2-sol", "GPT-6.2-Sol", 6),
                choice("gpt-6.2-astra", "GPT-6.2-Astra", 6),
                choice("gpt-5.5", "GPT-5.5", 4),
            ]
        }
    })
}

type Commands = BTreeMap<String, CommandChoice>;

fn add(commands: &mut Commands, name: &str, description: &str, kind: &str) {
    commands.insert(
        name.into(),
        CommandChoice { name: name.into(), description: description.into(), kind: kind.into() },
    );
}

fn builtin_commands(p: &AgentProgram, commands: &mut Commands) {
    if !matches!(p.agent, Agent::Jsonl) {
        add(commands, "/compact", "Summarize the conversation to free up context.", "command");
    }
    match p.agent {
        Agent::Jsonl => (),
        Agent::Claude => {
            add(commands, "/goal", "Show the goal, set one with /goal <text>, or use /goal clear.", "command");
            add(commands, "/context", "Show context usage.", "command");
            if p.screen != Some(false) {
                add(commands, "/help", "Show available commands and shortcuts.", "command");
            }
        }
        Agent::Codex => {
            if !p.values("--disable").any(|feature| feature == "goals")
                && p.codex_setting("features.goals") != Some("false")
            {
                add(
                    commands,
                    "/goal",
                    "Open the goal picker. Codex may ask for a model for persistent mode.",
                    "command",
                );
            }
            add(commands, "/plan", "Plan the work before making changes.", "command");
            add(commands, "/status", "Show model, limits and session status.", "command");
            add(commands, "/review", "Review changes for problems.", "command");
        }
    }
}

impl Programs {
    pub(crate) fn structured(&self, kind: &str) -> Result<&AgentProgram, DispatchError> {
        match self.programs.get(kind) {
            Some(Program::Agent(p)) => Ok(p),
            _ => Err(DispatchError::Refused("expected a listed structured agent".into())),
        }
    }

    pub(crate) fn catalog(&self, kind: &str, cwd: &Path) -> Result<(ChatCatalog, String), DispatchError> {
        let p = self.structured(kind)?;
        let (folder, canonical) = self.folder(cwd)?;
        let mut catalog = p.choices(self)?;
        if p.flag("--disable-slash-commands") {
            return Ok((catalog, canonical));
        }
        let mut commands = Commands::new();
        if p.commands.is_none() {
            builtin_commands(p, &mut commands);
        }
        #[cfg(unix)]
        discovery::shortcuts(self, p, &folder, &mut commands);
        for (choices, kind) in [(&p.commands, "command"), (&p.skills, "skill")] {
            for item in choices.iter().flatten() {
                add(&mut commands, &item.name, &item.description, kind);
            }
        }
        if !p.plan_available() {
            commands.remove("/plan");
        }
        catalog.commands = commands.into_values().collect();
        Ok((catalog, canonical))
    }
}

impl AgentProgram {
    /// Return separate argv elements, never a shell command. The Codex TUI
    /// changes mode through /plan after startup, not through a CLI switch.
    pub(crate) fn launch_args(
        &self,
        options: &LaunchOptions,
        catalog: &ChatCatalog,
        index: Option<usize>,
    ) -> Result<Vec<String>, DispatchError> {
        let mut args = Vec::new();
        let efforts = if let Some(index) = index {
            let choice = &catalog.models[index];
            if choice.availability != ModelAvailability::Fixed {
                let argument = self
                    .models
                    .as_ref()
                    .and_then(|ms| ms.get(index))
                    .and_then(|m| m.argument.as_ref())
                    .unwrap_or(&choice.id);
                args.extend(["--model".to_owned(), argument.clone()]);
            }
            &choice.efforts
        } else {
            &catalog.efforts
        };
        if let Some(effort) = &options.effort {
            if !efforts.contains(effort) {
                return Err(DispatchError::Refused("effort is not listed for this model".into()));
            }
            match self.agent {
                Agent::Claude | Agent::Jsonl => args.extend(["--effort".to_owned(), effort.clone()]),
                Agent::Codex => {
                    args.extend(["-c".to_owned(), format!("model_reasoning_effort=\"{effort}\"")]);
                    // The Codex plan mode has an independent default.
                    if self.codex_setting("plan_mode_reasoning_effort").is_none() {
                        args.extend(["-c".to_owned(), format!("plan_mode_reasoning_effort=\"{effort}\"")]);
                    }
                }
            }
        }
        if let Some(mode) = &options.mode {
            if !catalog.modes.contains(mode) {
                return Err(DispatchError::Refused("mode is not listed".into()));
            }
            if matches!(self.agent, Agent::Claude) {
                args.extend(["--permission-mode".into(), mode.clone()]);
            }
        }
        Ok(args)
    }
}

// The selected project stays pinned to the descriptor authorized by folder().
// Descend one component at a time, without following links or walking parents.
// Missing, invalid and unreadable optional metadata contributes no suggestions.
#[cfg(unix)]
mod discovery {
    use super::*;
    use crate::programs::fd_path;
    use serde::Deserialize;
    use std::fs::{self, File};
    use std::io::Read;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

    fn directory(path: &Path) -> Option<File> {
        File::options().read(true).custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY).open(path).ok()
    }

    fn child(folder: &File, name: &str) -> Option<File> {
        directory(&fd_path(folder).join(name))
    }

    fn root(programs: &Programs, key: &str) -> Option<File> {
        let path = Path::new(programs.env.get(key)?);
        path.is_absolute().then(|| directory(path))?
    }

    fn config_folder(programs: &Programs, agent: Agent) -> Option<File> {
        let (key, dir) = match agent {
            Agent::Codex => ("CODEX_HOME", ".codex"),
            Agent::Claude => ("CLAUDE_CONFIG_DIR", ".claude"),
            Agent::Jsonl => return None,
        };
        if programs.env.contains_key(key) { root(programs, key) } else { child(&root(programs, "HOME")?, dir) }
    }

    fn regular(folder: &File, name: &str) -> Option<File> {
        let path = fd_path(folder).join(name);
        if !fs::symlink_metadata(&path).ok()?.is_file() {
            return None;
        }
        let file = File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY)
            .open(path)
            .ok()?;
        let meta = file.metadata().ok()?;
        (meta.is_file() && meta.nlink() == 1).then_some(file)
    }

    fn invalid() -> DispatchError {
        DispatchError::Discovery("model metadata is unavailable or invalid".into())
    }

    fn read_models(file: File, max_age: u64) -> Result<Vec<u8>, DispatchError> {
        const MAX_CACHE: u64 = 4 * 1024 * 1024;
        let meta = file.metadata().map_err(|_| invalid())?;
        let age = meta.modified().map_err(|_| invalid())?.elapsed().map_err(|_| invalid())?;
        if age.as_secs() > max_age {
            return Err(DispatchError::Discovery("model metadata expired; refresh it on this computer".into()));
        }
        if meta.len() > MAX_CACHE {
            return Err(invalid());
        }
        let mut bytes = Vec::new();
        file.take(MAX_CACHE + 1).read_to_end(&mut bytes).map_err(|_| invalid())?;
        if bytes.len() as u64 > MAX_CACHE {
            return Err(invalid());
        }
        Ok(bytes)
    }

    // A host-approved refresh writes only the model/list result (Codex) or
    // the public models field of initialize (Claude). Never run a CLI here.
    pub(super) fn snapshot(agent: Agent, path: &Path) -> Result<Vec<ModelChoice>, DispatchError> {
        #[derive(Deserialize)]
        struct Codex {
            data: Vec<CodexModel>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct CodexModel {
            id: String,
            display_name: String,
            #[serde(default)]
            hidden: bool,
            supported_reasoning_efforts: Vec<Level>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Level {
            reasoning_effort: String,
        }
        #[derive(Deserialize)]
        struct Claude {
            models: Vec<ClaudeModel>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct ClaudeModel {
            value: String,
            display_name: String,
            #[serde(default)]
            supported_effort_levels: Vec<String>,
        }
        let folder = directory(path.parent().ok_or_else(invalid)?).ok_or_else(invalid)?;
        let name = path.file_name().and_then(|f| f.to_str()).ok_or_else(invalid)?;
        let bytes = read_models(regular(&folder, name).ok_or_else(invalid)?, 900)?;
        let models: Vec<_> = match agent {
            Agent::Jsonl => return Err(invalid()),
            Agent::Codex => {
                let list: Codex = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
                list.data
                    .into_iter()
                    .filter(|m| !m.hidden)
                    .map(|m| {
                        ModelChoice::hint(
                            agent,
                            "codex-model-list",
                            m.id,
                            m.display_name,
                            m.supported_reasoning_efforts
                                .into_iter()
                                .map(|level| level.reasoning_effort)
                                .collect(),
                        )
                    })
                    .collect()
            }
            Agent::Claude => {
                let list: Claude = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
                list.models
                    .into_iter()
                    .filter(|m| m.value != "default")
                    .map(|m| {
                        ModelChoice::hint(
                            agent,
                            "claude-initialize",
                            m.value,
                            m.display_name,
                            m.supported_effort_levels,
                        )
                    })
                    .collect()
            }
        };
        let mut ids = BTreeSet::new();
        if models.len() > MAX_MODELS
            || models.iter().any(|m| {
                !model_id(&m.id)
                    || !ids.insert(&m.id)
                    || !display(&m.label, 128)
                    || m.label.trim().is_empty()
                    || !valid_efforts(&m.efforts)
            })
        {
            return Err(invalid());
        }
        Ok(models)
    }

    pub(super) fn cached_models(programs: &Programs) -> Result<Option<Vec<ModelChoice>>, DispatchError> {
        #[derive(Deserialize)]
        struct Cache {
            models: Vec<CachedModel>,
        }
        #[derive(Deserialize)]
        struct CachedModel {
            slug: String,
            display_name: String,
            visibility: String,
            supported_reasoning_levels: Vec<Level>,
        }
        #[derive(Deserialize)]
        struct Level {
            effort: String,
        }

        let Some(file) = config_folder(programs, Agent::Codex).and_then(|dir| regular(&dir, "models_cache.json"))
        else {
            return Ok(None);
        };
        let bytes = read_models(file, 86400)?;
        let cache: Cache = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        let mut ids = BTreeSet::new();
        Ok(Some(
            cache
                .models
                .into_iter()
                .filter_map(|m| {
                    let efforts: Vec<_> = m.supported_reasoning_levels.into_iter().map(|l| l.effort).collect();
                    if m.visibility != "list"
                        || !model_id(&m.slug)
                        || !display(&m.display_name, 128)
                        || !valid_efforts(&efforts)
                        || !ids.insert(m.slug.clone())
                    {
                        return None;
                    }
                    Some(ModelChoice::hint(Agent::Codex, "codex-cache", m.slug, m.display_name, efforts))
                })
                .take(MAX_MODELS)
                .collect(),
        ))
    }

    // Only scalar, top-level public fields from a closed Markdown header.
    // A command without a header may still be invoked by its file name.
    fn metadata(file: File, fallback: &str) -> Option<(String, String)> {
        let mut bytes = Vec::new();
        file.take(8192).read_to_end(&mut bytes).ok()?;
        let text = String::from_utf8_lossy(&bytes);
        let mut lines = text.lines();
        if lines.next()? != "---" {
            return Some((fallback.to_owned(), String::new()));
        }
        let mut name = fallback;
        let mut description = "";
        for line in lines {
            if line == "---" {
                if !token(name) {
                    return None;
                }
                return Some((name.to_owned(), description.to_owned()));
            }
            let Some((key, value)) = line.split_once(':') else { continue };
            let value = value.trim().trim_matches(['\'', '"']);
            match key {
                "name" => name = value,
                "description" if display(value, MAX_DESCRIPTION) && !value.starts_with(['>', '|']) => {
                    description = value
                }
                "user-invocable" if value.eq_ignore_ascii_case("false") => return None,
                _ => (),
            }
        }
        None
    }

    fn skills(base: &File, p: &AgentProgram, commands: &mut Commands) {
        let Some(folder) = child(base, "skills") else { return };
        let Ok(entries) = fs::read_dir(fd_path(&folder)) else { return };
        for entry in entries.take(MAX_SHORTCUTS).flatten() {
            let Ok(item) = entry.file_name().into_string() else { continue };
            if !token(&item) {
                continue;
            }
            let Some(dir) = child(&folder, &item) else { continue };
            let Some(file) = regular(&dir, "SKILL.md") else { continue };
            if let Some((name, description)) = metadata(file, &item) {
                add(commands, &format!("{}{name}", p.skill_prefix()), &description, "skill");
            }
        }
    }

    // Claude derives these command names from the file path, including a
    // colon for each subdirectory. Share one directory-entry budget per root.
    fn command_files(base: &File, commands: &mut Commands) {
        let Some(root) = child(base, "commands") else { return };
        let mut pending = vec![(root, String::new())];
        let mut remaining = MAX_SHORTCUTS;
        while let Some((folder, prefix)) = pending.pop() {
            let Ok(entries) = fs::read_dir(fd_path(&folder)) else { continue };
            for entry in entries.take(remaining) {
                remaining -= 1;
                let Ok(entry) = entry else { continue };
                let Ok(item) = entry.file_name().into_string() else { continue };
                if !token(&item) || prefix.len() + item.len() > 128 {
                    continue;
                }
                if let Some(name) = item.strip_suffix(".md") {
                    let Some(file) = regular(&folder, &item) else { continue };
                    if let Some((_, description)) = metadata(file, name) {
                        add(commands, &format!("/{prefix}{name}"), &description, "command");
                    }
                } else if let Some(dir) = child(&folder, &item) {
                    pending.push((dir, format!("{prefix}{item}:")));
                }
            }
            if remaining == 0 {
                break;
            }
        }
    }

    pub(super) fn shortcuts(programs: &Programs, p: &AgentProgram, folder: &File, commands: &mut Commands) {
        let discover_skills = p.skills.is_none();
        let slash = p.commands.is_none() && matches!(p.agent, Agent::Claude);
        if !discover_skills && !slash {
            return;
        }
        let mut scan = |dir: Option<File>| {
            if let Some(dir) = dir {
                if discover_skills {
                    skills(&dir, p, commands);
                }
                if slash {
                    command_files(&dir, commands);
                }
            }
        };
        match p.agent {
            Agent::Jsonl => (),
            Agent::Claude => {
                let sources = p.values("--setting-sources").last();
                let allowed = |source| sources.is_none_or(|s| s.split(',').any(|v| v.trim() == source));
                if allowed("user") {
                    scan(config_folder(programs, p.agent));
                }
                if allowed("project") {
                    scan(child(folder, ".claude"));
                }
            }
            Agent::Codex => {
                scan(config_folder(programs, p.agent));
                scan(root(programs, "HOME").and_then(|home| child(&home, ".agents")));
                scan(child(folder, ".codex"));
                scan(child(folder, ".agents"));
            }
        }
    }
}
