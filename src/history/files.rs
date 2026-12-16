use super::Index;
use crate::{
    Programs, Registry,
    programs::{Agent, fd_path},
    saved::valid,
};
use std::{
    ffi::OsString,
    fs::{self, File, Metadata},
    hash::BuildHasher,
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    time::UNIX_EPOCH,
};

const MAX_ENTRIES: usize = 50_000;

#[derive(Clone)]
pub(super) struct Entry {
    pub reference: String,
    pub id: String,
    pub agent: Agent,
    pub archived: bool,
    pub updated: u64,
    pub size: u64,
    pub ambiguous: bool,
    path: Vec<OsString>,
    dev: u64,
    ino: u64,
}

fn safe(meta: &Metadata) -> bool {
    // SAFETY: geteuid has no preconditions and does not modify process state.
    meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o022 == 0
}

fn folder(path: &Path) -> io::Result<File> {
    let dir = File::options()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)?;
    if !safe(&dir.metadata()?) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(dir)
}

fn profile_root(programs: &Programs, agent: Agent) -> io::Result<PathBuf> {
    let (key, suffix) = match agent {
        Agent::Codex => ("CODEX_HOME", ".codex"),
        Agent::Claude => ("CLAUDE_CONFIG_DIR", ".claude"),
        Agent::Jsonl => return Err(io::ErrorKind::NotFound.into()),
    };
    // An explicit launch HOME isolates this profile from the service environment.
    let home = programs.env.get("HOME");
    let root = programs
        .env
        .get(key)
        .map(PathBuf::from)
        .or_else(|| home.map(|h| Path::new(h).join(suffix)))
        .or_else(|| std::env::var_os(key).map(PathBuf::from))
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(suffix)))
        .ok_or(io::ErrorKind::NotFound)?;
    if !root.is_absolute() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(root)
}

fn profile(programs: &Programs, agent: Agent) -> io::Result<File> {
    folder(&profile_root(programs, agent)?)
}

/// A changed profile root must never resume a previous account's native ID.
pub(crate) fn profile_id(programs: &Programs, agent: Agent) -> Option<String> {
    use sha2::{Digest, Sha256};
    let root = profile_root(programs, agent).ok()?;
    let mut h = Sha256::new();
    h.update(agent.name());
    h.update(root.as_os_str().as_encoded_bytes());
    let path = format!("{:x}", h.finalize());
    let dir = match folder(&root) {
        Ok(dir) => dir,
        // A first launch may create its configured profile after spawn.
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Some(path),
        Err(_) => return None,
    };
    let meta = dir.metadata().ok()?;
    let identity = Sha256::digest(format!("{}:{}", meta.dev(), meta.ino()));
    Some(format!("{path}:{identity:x}"))
}

impl Entry {
    // Reopen from the configured root, pin each directory and verify the leaf
    // identity again. No path components are supplied by the browser.
    pub(super) fn open(&self, programs: &Programs) -> io::Result<File> {
        let mut dir = profile(programs, self.agent)?;
        let (file, parents) = self.path.split_last().ok_or(io::ErrorKind::InvalidInput)?;
        for name in parents {
            dir = folder(&fd_path(&dir).join(name))?
        }
        let path = fd_path(&dir).join(file);
        if !fs::symlink_metadata(&path)?.is_file() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let file = File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY)
            .open(path)?;
        let m = file.metadata()?;
        if !safe(&m) || !m.is_file() || m.nlink() != 1 || m.dev() != self.dev || m.ino() != self.ino
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(file)
    }
}

fn session_id(agent: Agent, name: &str) -> Option<&str> {
    let stem = name.strip_suffix(".jsonl")?;
    let id = match agent {
        Agent::Codex if stem.starts_with("rollout-") => stem.get(stem.len().checked_sub(36)?..)?,
        Agent::Codex | Agent::Claude => stem,
        Agent::Jsonl => return None,
    };
    valid(id).then_some(id)
}

struct Scan<'a> {
    registry: &'a Registry,
    index: Index,
    remaining: usize,
}
impl Scan<'_> {
    fn visit(
        &mut self,
        agent: Agent,
        dir: &File,
        path: &mut Vec<OsString>,
        archived: bool,
    ) -> io::Result<()> {
        for item in fs::read_dir(fd_path(dir))? {
            if self.remaining == 0 {
                self.index.truncated = true;
                break;
            }
            self.remaining -= 1;
            let Ok(item) = item else {
                self.index.truncated = true;
                continue;
            };
            let name = item.file_name();
            let Some(text) = name.to_str() else { continue };
            let Ok(kind) = item.file_type() else {
                self.index.truncated = true;
                continue;
            };
            if kind.is_dir() {
                let descend = match agent {
                    Agent::Jsonl => false,
                    Agent::Claude => path.len() == 1,
                    Agent::Codex => {
                        path.len() <= 3
                            && text.len() == if path.len() == 1 { 4 } else { 2 }
                            && text.bytes().all(|c| c.is_ascii_digit())
                    }
                };
                if descend {
                    path.push(name);
                    if folder(&item.path())
                        .and_then(|d| self.visit(agent, &d, path, archived))
                        .is_err()
                    {
                        self.index.truncated = true
                    }
                    path.pop();
                }
                continue;
            }
            if !kind.is_file() || (matches!(agent, Agent::Claude) && path.len() != 2) {
                continue;
            }
            let Some(id) = session_id(agent, text) else {
                continue;
            };
            let Ok(m) = item.metadata() else {
                self.index.truncated = true;
                continue;
            };
            if !safe(&m) || m.nlink() != 1 {
                self.index.truncated = true;
                continue;
            }
            let updated = m
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map_or(0, |t| t.as_millis() as u64);
            let key = (agent.name(), id, m.dev(), m.ino());
            let reference = format!("history-{:016x}", self.registry.instance.hash_one(key));
            let mut file = path.clone();
            file.push(name.clone());
            self.index.entries.push(Entry {
                agent,
                id: id.into(),
                path: file,
                reference,
                updated,
                size: m.len(),
                ambiguous: false,
                archived,
                dev: m.dev(),
                ino: m.ino(),
            });
        }
        Ok(())
    }

    fn scan(&mut self, agent: Agent) -> io::Result<()> {
        let root = profile(&self.registry.programs, agent)?;
        let folders: &[_] = match agent {
            Agent::Codex => &["sessions", "archived_sessions"],
            Agent::Claude => &["projects"],
            Agent::Jsonl => return Ok(()),
        };
        for &name in folders {
            match folder(&fd_path(&root).join(name)) {
                Ok(dir) => self.visit(
                    agent,
                    &dir,
                    &mut vec![name.into()],
                    name == "archived_sessions",
                )?,
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

pub(super) fn discover(registry: &Registry) -> Index {
    let mut scan = Scan {
        registry,
        index: Index::default(),
        remaining: MAX_ENTRIES,
    };
    for agent in [Agent::Codex, Agent::Claude] {
        scan.remaining = MAX_ENTRIES;
        if let Err(error) = scan.scan(agent)
            && error.kind() != io::ErrorKind::NotFound
        {
            scan.index.unavailable.push(agent.name().to_owned());
        }
    }
    let rows = &mut scan.index.entries;
    rows.sort_unstable_by(|a, b| {
        b.updated
            .cmp(&a.updated)
            .then_with(|| a.reference.cmp(&b.reference))
    });
    let mut counts = std::collections::HashMap::new();
    for e in rows.iter() {
        *counts.entry((e.agent.name(), e.id.clone())).or_insert(0) += 1;
    }
    rows.retain_mut(|e| {
        let Some(n) = counts.remove(&(e.agent.name(), e.id.clone())) else {
            return false;
        };
        e.ambiguous = n > 1;
        true
    });
    scan.index
}
