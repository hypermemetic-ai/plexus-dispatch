use std::collections::BTreeMap;
use std::fs::File;
use std::io;
#[cfg(unix)] use std::os::fd::AsRawFd;
#[cfg(unix)] use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::DispatchError;

/// Machine-owned launch policy. Missing configuration admits no starts.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Programs {
    remember_agents: bool,
    /// Remembered agents restart unless this computer explicitly opts out.
    pub(crate) restart_agents: Option<bool>,
    #[serde(skip)]
    pub(crate) directory: Option<PathBuf>,
    #[serde(skip)]
    pub(crate) conversations: Option<PathBuf>,
    #[serde(skip)]
    pub(crate) saved: std::sync::Mutex<BTreeMap<String,crate::saved::Saved>>,
    pub(crate) programs: BTreeMap<String, Program>,
    pub(crate) folders: Vec<PathBuf>,
    pub(crate) env: BTreeMap<String, String>,
}

impl std::fmt::Debug for Programs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Programs").field("count", &self.programs.len()).finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Agent {
    Claude,
    Codex,
    Jsonl,
}

impl Agent {
    pub(crate) fn name(self) -> &'static str {
        match self { Self::Claude => "claude", Self::Codex => "codex", Self::Jsonl => "jsonl" }
    }
}

#[derive(Debug, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum Program {
    Plain(Vec<String>),
    Agent(Box<AgentProgram>),
}

/// The optional lists replace provider defaults. An empty list disables
/// that choice, including discovery of commands or skills on disk.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentProgram {
    pub argv: Vec<String>,
    pub agent: Agent,
    pub screen: Option<bool>,
    pub attachments: Option<bool>,
    pub provider: Option<String>,
    pub profile: Option<String>,
    pub access: Option<crate::ProviderAccess>,
    pub model_catalog: Option<PathBuf>,
    pub models: Option<Vec<Model>>,
    pub efforts: Option<Vec<String>>,
    pub plan: Option<bool>,
    pub commands: Option<Vec<Shortcut>>,
    pub skills: Option<Vec<Shortcut>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Model {
    pub id: String,
    pub provider: Option<String>,
    pub profile: Option<String>,
    pub access: Option<crate::ProviderAccess>,
    /// An optional machine-only model alias passed to this harness.
    pub argument: Option<String>,
    pub label: Option<String>,
    #[serde(default)]
    pub efforts: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Shortcut {
    pub name: String,
    #[serde(default)]
    pub description: String,
}

impl Program {
    pub(crate) fn launch(&self) -> (&[String], Option<Agent>, bool) {
        match self {
            Self::Plain(argv) => (argv, None, true),
            Self::Agent(p) => (&p.argv, Some(p.agent), p.screen.unwrap_or(true)),
        }
    }
}

#[cfg(windows)]
pub(crate) fn fd_path(file: &Path) -> PathBuf { file.to_owned() }

#[cfg(unix)]
pub(crate) fn fd_path(file: &File) -> PathBuf {
    #[cfg(target_os="macos")]
    return PathBuf::from(format!("/dev/fd/{}",file.as_raw_fd()));
    #[cfg(not(target_os="macos"))]
    PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

impl Programs {
    pub fn load(path: &Path) -> io::Result<Self> {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(e),
        };
        let mut list: Self = serde_json::from_reader(file)?;
        for (name, program) in &list.programs {
            let (argv, agent, screen) = program.launch();
            if !screen && !matches!(agent, Some(Agent::Claude | Agent::Jsonl)) || screen && matches!(agent, Some(Agent::Jsonl)) {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "jsonl requires screen:false, only Claude and jsonl support it"));
            }
            if let Program::Agent(p) = program {
                p.validate_options()?;
            }
            if name.is_empty() || !name.bytes().all(|c| c.is_ascii_alphanumeric() || b"_-.".contains(&c))
                || !argv.first().is_some_and(|exe| Path::new(exe).is_absolute() && Path::new(exe).is_file())
            {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "expected a program name and absolute executable in launch list"));
            }
        }
        for dir in &mut list.folders {
            if !dir.is_absolute() || !dir.is_dir() {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "expected an absolute directory in launch list"));
            }
            *dir = dir.canonicalize()?;
        }
        if list.remember_agents {
            let dir = path.with_file_name("agent-sessions");
            list.saved = std::sync::Mutex::new(crate::saved::load(&list, dir.clone())?);
            list.directory = Some(dir);
        }
        // SQLite's NOFOLLOW checks every component. Resolve the trusted
        // configuration directory (e.g. /home -> /var/home) before adding
        // either protected name. Ledger::open still refuses links at
        // dispatch-conversations and history.db.
        let config_dir = path.with_file_name(".").canonicalize()?;
        list.conversations = Some(config_dir.join("dispatch-conversations"));
        Ok(list)
    }

    #[cfg(windows)]
    pub(crate) fn folder(&self, dir: &Path) -> Result<(PathBuf,String),DispatchError> {
        // Windows has no descriptor-relative working directory for CreateProcess.
        // Restrict this build to desktop access until terminal launches can pin one.
        Err(DispatchError::Refused(format!("Native Windows terminal unavailable for {}",dir.display())))
    }

    #[cfg(unix)]
    pub(crate) fn folder(&self, dir: &Path) -> Result<(File, String), DispatchError> {
        let invalid = || DispatchError::NoDirectory(dir.display().to_string());
        if !dir.is_absolute() {
            return Err(invalid());
        }
        let opened = File::options().read(true).custom_flags(libc::O_DIRECTORY).open(dir).map_err(|_| invalid())?;
        #[cfg(target_os="macos")]
        let actual = {
            use std::os::unix::ffi::OsStrExt;
            let mut path = [0u8; libc::PATH_MAX as usize];
            if unsafe { libc::fcntl(opened.as_raw_fd(), libc::F_GETPATH, path.as_mut_ptr()) } < 0 {return Err(invalid())}
            PathBuf::from(std::ffi::OsStr::from_bytes(path.split(|b| *b==0).next().unwrap()))
        };
        #[cfg(not(target_os="macos"))]
        let actual = std::fs::read_link(fd_path(&opened)).map_err(|_| invalid())?;
        if !self.folders.contains(&actual) {
            return Err(DispatchError::Refused("folder is not listed".into()));
        }
        Ok((opened, actual.to_string_lossy().into_owned()))
    }
}
