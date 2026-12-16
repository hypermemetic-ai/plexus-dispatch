//! Opt-in, host-owned resume handles. No terminal input or tool outputs are stored here.
use crate::{Programs, dispatch::Session};
use std::{collections::BTreeMap, fs, io, path::PathBuf};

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
            started: self.started,
            name: None,
            kind: format!("resume:{}", self.id),
            cwd: self.cwd.clone(),
            agent: Some(self.agent.clone()),
            options: self.options.clone(),
            choice: self.choice.clone(),
            screen: self.agent == "codex",
            cols: 120,
            rows: 40,
            alive: false,
            exit_code: None,
            signal: None,
            pid: None,
        }
    }

    pub fn save(&self, dir: &PathBuf, native: &str) -> io::Result<()> {
        if !valid(native) {
            return Err(io::Error::other("invalid native session ID"));
        }
        let mut record = self.clone();
        record.native = native.into();
        let mut temp = tempfile::NamedTempFile::new_in(dir)?;
        serde_json::to_writer(&mut temp, &record)?;
        temp.as_file().sync_all()?;
        temp.persist(dir.join(&self.id))?;
        Ok(())
    }
}

pub(crate) fn load(programs: &Programs, dir: PathBuf) -> io::Result<BTreeMap<String, Saved>> {
    let mut dirs=fs::DirBuilder::new();
    #[cfg(unix)] std::os::unix::fs::DirBuilderExt::mode(&mut dirs,0o700);
    dirs
        .recursive(true)
        .create(&dir)?;
    let mut records = BTreeMap::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let key = entry.file_name().to_string_lossy().into_owned();
        if !valid(&key) || !entry.file_type()?.is_file() {
            continue;
        }
        let r: Saved = serde_json::from_reader(fs::File::open(entry.path())?)?;
        if r.id != key || !valid(&r.native) {
            continue;
        }
        let Some(program) = programs.programs.get(&r.kind) else {
            continue;
        };
        let (_, agent, screen) = program.launch();
        if agent.map(|a| a.name()) != Some(r.agent.as_str())
            || (screen && r.agent == "claude")
            || programs.folder(r.cwd.as_ref()).is_err()
        {
            continue;
        }
        records.insert(key, r);
    }
    Ok(records)
}
