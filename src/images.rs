//! Images a watcher hands a session, kept as files its program can read.
use std::fs::OpenOptions;
use std::io::Write;
#[cfg(unix)] use std::os::unix::fs::OpenOptionsExt;
use std::sync::Mutex;

use crate::DispatchError;

pub(crate) const LIMIT: usize = 10 * 1024 * 1024;
pub(crate) const SESSION_LIMIT: usize = 100 * 1024 * 1024;

#[derive(Default)]
enum State {
    #[default]
    Empty,
    Open { dir: tempfile::TempDir, count: usize, bytes: usize },
    Closed,
}

#[derive(Default)]
pub(crate) struct Images(Mutex<State>);

/// The extension the bytes themselves call for, whatever the sender says.
pub(crate) fn kind(b: &[u8]) -> Option<&'static str> {
    match b {
        [0x89, b'P', b'N', b'G', b'\r', b'\n', 0x1a, b'\n', ..] => Some("png"),
        [0xff, 0xd8, 0xff, ..] => Some("jpg"),
        [b'G', b'I', b'F', b'8', b'7' | b'9', b'a', ..] => Some("gif"),
        [b'R', b'I', b'F', b'F', _, _, _, _, b'W', b'E', b'B', b'P', ..] => Some("webp"),
        _ => None,
    }
}

impl Images {
    pub(crate) fn keep(&self, image: &[u8], kind: &str) -> Result<String, DispatchError> {
        if image.len() > LIMIT {
            return Err(DispatchError::Refused("image is over 10 MB".into()));
        }
        let failed = |e: std::io::Error| DispatchError::Failed(e.to_string());
        let mut state = self.0.lock().unwrap();
        if matches!(*state, State::Empty) {
            // A tempfile directory is private to this user (0700).
            let dir = tempfile::Builder::new().prefix("dispatch-images-").tempdir().map_err(failed)?;
            *state = State::Open { dir, count: 0, bytes: 0 };
        }
        let State::Open { dir, count, bytes } = &mut *state else {
            return Err(DispatchError::Ended("session".into()));
        };
        if *bytes + image.len() > SESSION_LIMIT {
            return Err(DispatchError::Refused("session holds 100 MB of images".into()));
        }
        let path = dir.path().join(format!("image-{}.{kind}", *count + 1));
        let mut opts=OpenOptions::new();
        #[cfg(unix)] opts.mode(0o600);
        let written = opts.write(true).create_new(true).open(&path)
            .and_then(|mut file| file.write_all(image));
        *count += 1;
        if let Err(e) = written {
            let _ = std::fs::remove_file(&path);
            return Err(failed(e));
        }
        *bytes += image.len();
        path.into_os_string().into_string().map_err(|_| DispatchError::Failed("image path is not text".into()))
    }

    pub(crate) fn close(&self) {
        *self.0.lock().unwrap() = State::Closed;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn only_images_are_kept_privately_and_go_with_the_session() {
        assert_eq!(kind(b"#!/bin/sh"), None);
        assert_eq!(kind(b""), None);
        assert_eq!(kind(b"\x89PNG\r\n\x1a\nx"), Some("png"));
        let images = Images::default();
        let path = images.keep(b"\x89PNG\r\n\x1a\nx", "png").ok().unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        let second = images.keep(b"GIF89a", "gif").ok().unwrap();
        assert_ne!(path, second);
        assert!(images.keep(&vec![0; LIMIT + 1], "png").is_err());
        images.close();
        assert!(!std::path::Path::new(&path).exists());
        assert!(images.keep(b"GIF89a", "gif").is_err());
    }
}
