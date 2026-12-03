use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::locus::LocusError;

/// Machine-owned launch policy. Missing configuration admits no starts.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Programs {
    pub(crate) programs: BTreeMap<String, Vec<String>>,
    folders: Vec<PathBuf>,
    pub(crate) env: BTreeMap<String, String>,
}

pub(crate) fn fd_path(file: &File) -> PathBuf {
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
        for (name, argv) in &list.programs {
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
        Ok(list)
    }

    pub(crate) fn folder(&self, dir: &Path) -> Result<(File, String), LocusError> {
        let invalid = || LocusError::NoDirectory(dir.display().to_string());
        if !dir.is_absolute() {
            return Err(invalid());
        }
        let opened = File::options().read(true).custom_flags(libc::O_DIRECTORY).open(dir).map_err(|_| invalid())?;
        let actual = std::fs::read_link(fd_path(&opened)).map_err(|_| invalid())?;
        if !self.folders.contains(&actual) {
            return Err(LocusError::Refused("folder is not listed".into()));
        }
        Ok((opened, actual.to_string_lossy().into_owned()))
    }
}
