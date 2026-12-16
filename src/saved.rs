//! Opt-in, host-owned resume handles. No terminal input or tool outputs are stored here.
use crate::{Programs, dispatch::Session};
use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
    sync::Mutex,
};

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Saved {
    pub id: String,
    pub started: u64,
    pub kind: String,
    pub cwd: String,
    pub agent: String,
    pub options: Option<crate::dispatch::LaunchOptions>,
    pub route: Option<String>,
    pub choice: Option<crate::dispatch::ModelChoice>,
    pub native: String,
    /// Sessions adopted from private history are never ordinary shared terminals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_profile: Option<String>,
    /// A missing bit is an older, manual-only resume handle.
    #[serde(default)]
    pub running: bool,
    #[serde(default)]
    pub screen: Option<bool>,
}

pub(crate) fn valid(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(i, c)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                c == b'-'
            } else {
                c.is_ascii_hexdigit()
            }
        })
}

impl Saved {
    pub fn session(&self) -> Session {
        Session {
            id: self.id.clone(),
            conversation: None,
            destination: None,
            started: self.started,
            name: None,
            kind: format!("resume:{}", self.id),
            cwd: self.cwd.clone(),
            agent: Some(self.agent.clone()),
            options: self.options.clone(),
            choice: self.choice.clone(),
            screen: self.screen.unwrap_or(self.agent == "codex"),
            cols: 120,
            rows: 40,
            alive: false,
            exit_code: None,
            signal: None,
            pid: None,
        }
    }

    pub fn disarm(&mut self, dir: &Path) -> io::Result<()> {
        self.running = false;
        self.save(dir)
    }

    fn save(&self, dir: &Path) -> io::Result<()> {
        if !valid(&self.native) || !valid(&self.id) {
            return Err(io::Error::other("invalid native session ID"));
        }
        let mut temp = tempfile::NamedTempFile::new_in(dir)?;
        serde_json::to_writer(&mut temp, self)?;
        temp.as_file().sync_all()?;
        temp.persist(dir.join(&self.id))?;
        #[cfg(unix)]
        fs::File::open(dir)?.sync_all()?;
        Ok(())
    }
}

/// The native ID and a successful spawn arrive in either order. Serialize
/// both with stop so a late observer cannot re-arm a stopped session.
pub(crate) struct Checkpoint {
    dir: PathBuf,
    resume: Option<String>,
    restart: bool,
    state: Mutex<(Saved, Phase)>,
}

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Starting,
    Running,
    Stopped,
}

impl Checkpoint {
    pub fn new(dir: PathBuf, record: Saved, restart: bool) -> Self {
        let resume = (!record.native.is_empty()).then(|| record.native.clone());
        Self {
            dir,
            resume,
            restart,
            state: Mutex::new((record, Phase::Starting)),
        }
    }

    pub fn resume_id(&self) -> Option<&str> {
        self.resume.as_deref()
    }

    pub fn remember(&self, native: &str) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        if !valid(native) || self.resume_id().is_some_and(|expected| expected != native) {
            return Err(io::Error::other("session identity changed"));
        }
        state.0.native = native.to_owned();
        self.persist(&mut state)
    }

    pub fn launched(&self, screen: bool) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        state.0.screen = Some(screen);
        state.1 = Phase::Running;
        self.persist(&mut state)
    }

    pub fn stopped(&self) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        // The exit hook also retries a write that failed during explicit stop.
        state.1 = Phase::Stopped;
        self.persist(&mut state)
    }

    fn persist(&self, (record, phase): &mut (Saved, Phase)) -> io::Result<()> {
        if *phase == Phase::Starting || record.native.is_empty() {
            return Ok(());
        }
        record.running = self.restart && *phase == Phase::Running;
        record.save(&self.dir)
    }
}

pub(crate) fn ensure_directory(dir: &Path) -> io::Result<()> {
    let mut dirs = fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut dirs, 0o700);
    dirs.recursive(true).create(dir)?;
    let metadata = fs::symlink_metadata(dir)?;
    if !metadata.is_dir() {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // SAFETY: geteuid has no preconditions.
        if metadata.uid() != unsafe { libc::geteuid() } || metadata.mode() & 0o022 != 0 {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
    }
    Ok(())
}

/// Explicit continuations are manual-only on a machine without automatic
/// native session retention. No ordinary launch creates a record here.
pub(crate) fn load_continuations(programs: &Programs) {
    let Some(root) = programs.conversations.as_ref() else {
        return;
    };
    let dir = root.join("continuations");
    if !dir.is_dir() || ensure_directory(root).is_err() {
        return;
    }
    if let Ok(records) = load(programs, dir) {
        let mut saved = programs.saved.lock().unwrap();
        for (id, mut record) in records {
            if record.owner.is_none() || record.native_profile.is_none() {
                continue;
            }
            record.running = false;
            saved.entry(id).or_insert(record);
        }
    }
}

pub(crate) fn load(programs: &Programs, dir: PathBuf) -> io::Result<BTreeMap<String, Saved>> {
    ensure_directory(&dir)?;
    let mut records = BTreeMap::new();
    for entry in fs::read_dir(dir)? {
        let Ok(entry) = entry else { continue };
        let key = entry.file_name().to_string_lossy().into_owned();
        if !valid(&key) || !entry.file_type().is_ok_and(|t| t.is_file()) {
            continue;
        }
        let Ok(file) = fs::File::open(entry.path()) else {
            continue;
        };
        if !file.metadata().is_ok_and(|m| m.len() <= 1024 * 1024) {
            continue;
        }
        let Ok(r) = serde_json::from_reader::<_, Saved>(file) else {
            continue;
        };
        if r.id != key || !valid(&r.native) {
            continue;
        }
        let Some(program) = programs.programs.get(&r.kind) else {
            continue;
        };
        let (_, agent, screen) = program.launch();
        if agent.map(|a| a.name()) != Some(r.agent.as_str())
            || r.native_profile.as_ref().is_some_and(|profile| {
                !crate::history::same_profile(
                    profile,
                    agent
                        .and_then(|a| crate::history::profile_id(programs, a))
                        .as_deref(),
                )
            })
            || (screen && r.agent == "claude" && r.screen.is_none())
            || programs.folder(r.cwd.as_ref()).is_err()
        {
            continue;
        }
        records.insert(key, r);
    }
    Ok(records)
}
