//! Only an explicit owner action can convert a native record to a managed
//! session. The browser supplies the index reference and nothing else.
use super::{Entry, managed, missing, records};
use crate::{
    Agent, DEFAULT_SIZE, Dispatch, DispatchError, Programs, Session, now_ms, saved::Saved,
};
use std::{fs::File, path::Path, time::UNIX_EPOCH};

const BUSY: &str =
    "The original session may still be working. Finish it there and refresh history.";
const UNSUPPORTED: &str = "The computer has no unambiguous launch for this harness and profile.";
const CHANGED: &str = "The saved conversation changed. Refresh history before continuing.";

fn refusal(reason: &str) -> DispatchError {
    DispatchError::Refused(reason.to_owned())
}

fn matches_file(row: &Entry, file: &File) -> bool {
    file.metadata().is_ok_and(|meta| {
        meta.len() == row.size
            && meta
                .modified()
                .ok()
                .and_then(|v| v.duration_since(UNIX_EPOCH).ok())
                .is_some_and(|time| time.as_millis() as u64 == row.updated)
    })
}

pub(super) fn route(
    programs: &Programs,
    row: &Entry,
    summary: &records::Summary,
    file: &mut File,
) -> Result<(String, String), &'static str> {
    if row.archived {
        return Err("Archived conversations are read-only.");
    }
    if row.ambiguous {
        return Err("Multiple copies of this session exist in the harness profile.");
    }
    if !matches_file(row, file) {
        return Err(CHANGED);
    }
    if row.size > 128 * 1024 * 1024 {
        return Err("This session is too large to continue here.");
    }
    let cwd = summary
        .cwd
        .as_deref()
        .ok_or("The original project is unknown.")?;
    let (_, canonical) = programs
        .folder(cwd)
        .map_err(|_| "The original project is not available on this computer.")?;
    let home = match row.agent {
        Agent::Claude => "CLAUDE_CONFIG_DIR",
        Agent::Codex => "CODEX_HOME",
        Agent::Jsonl => return Err(UNSUPPORTED),
    };
    // The reader can use a service HOME for browsing. The harness receives
    // only the configured environment, so it needs an explicit profile.
    if ![home, "HOME"].iter().any(|k| {
        programs
            .env
            .get(*k)
            .is_some_and(|s| Path::new(s).is_absolute())
    }) {
        return Err(UNSUPPORTED);
    }
    let mut programs = programs.programs.iter().filter_map(|(name, _)| {
        let p = programs.structured(name).ok()?;
        if p.agent.name() != row.agent.name()
            || p.requires_model()
            || p.argv.iter().skip(1).any(|s| {
                matches!(
                    s.split('=').next().unwrap_or_default(),
                    "--" | "resume"
                        | "fork"
                        | "--fork-session"
                        | "--session-id"
                        | "--resume"
                        | "--continue"
                        | "--remote"
                        | "--profile"
                        | "--config-dir"
                        | "--cwd"
                        | "--cd"
                        | "--no-session-persistence"
                        | "-C"
                        | "-r"
                        | "-p"
                )
            })
        {
            return None;
        }
        Some(name.clone())
    });
    let kind = programs.next().ok_or(UNSUPPORTED)?;
    if programs.next().is_some() {
        return Err(UNSUPPORTED);
    }
    if !records::settled(row, file) {
        return Err(BUSY);
    }
    Ok((kind, canonical))
}

pub(crate) fn adopt(dispatch: &Dispatch, reference: &str) -> Result<Session, DispatchError> {
    let registry = &dispatch.registry;
    let _guard = registry.adopting.lock().unwrap();
    let owner = dispatch
        .history_scope()
        .ok_or_else(|| refusal("Private history requires computer ownership"))?;
    let entry = registry
        .history
        .lock()
        .unwrap()
        .entries
        .iter()
        .find(|e| e.reference == reference)
        .cloned()
        .ok_or_else(missing)?;
    let programs = &registry.programs;
    let mut file = entry.open(programs).map_err(|_| missing())?;
    let profile = super::profile_id(programs, entry.agent).ok_or_else(missing)?;
    let running = registry.sessions.lock().unwrap().iter().find_map(|s| {
        let native = s
            .log
            .native
            .get()
            .map(String::as_str)
            .or_else(|| s.log.resume_id())?;
        (s.agent?.name() == entry.agent.name()
            && native == entry.id
            && s.native_profile
                .as_ref()
                .is_none_or(|p| super::same_profile(p, Some(&profile))))
        .then(|| s.id.clone())
    });
    if let Some(id) = running {
        dispatch.require_session_write(&id)?;
        return dispatch
            .sessions()
            .into_iter()
            .find(|s| s.id == id && s.alive)
            .ok_or_else(|| refusal("This session has ended."));
    }
    if managed(registry).contains(&(entry.agent.name().to_owned(), entry.id.clone())) {
        return Err(refusal("Open the existing managed session."));
    }
    file.try_lock().map_err(|_| refusal(BUSY))?;
    let summary = records::inspect(&entry, &mut file)
        .map_err(|_| missing())?
        .ok_or_else(missing)?;
    let (kind, cwd) = route(programs, &entry, &summary, &mut file).map_err(refusal)?;
    let transcript = records::transcript(&entry, &mut file).map_err(|_| refusal(CHANGED))?;
    let ledger = dispatch.ledger()?;
    if programs.directory.is_none() {
        let dir = programs
            .conversations
            .as_ref()
            .ok_or_else(missing)?
            .join("continuations");
        crate::saved::ensure_directory(&dir)
            .map_err(|_| refusal("Continuation storage is unavailable."))?;
    }
    let record = Saved {
        id: crate::session_id().map_err(|_| refusal("Session identity unavailable."))?,
        started: now_ms(),
        kind,
        cwd,
        native: entry.id.clone(),
        agent: entry.agent.name().into(),
        owner: Some(owner),
        native_profile: Some(profile),
        options: None,
        route: None,
        choice: None,
        running: false,
        screen: None,
    };
    // Reopen the original inode after reading the transcript. The directory
    // can have been renamed or the file replaced while the read was in flight.
    let reopened = entry.open(programs).map_err(|_| missing())?;
    if !matches_file(&entry, &reopened) {
        return Err(refusal(CHANGED));
    }
    dispatch.continue_with_history(
        &ledger,
        &record,
        &summary.title,
        entry.updated,
        transcript,
        || {
            if dispatch.history_scope() != record.owner {
                return Err(refusal("Computer access changed."));
            }
            dispatch
                .open_session(
                    record.kind.clone(),
                    record.cwd.clone(),
                    None,
                    DEFAULT_SIZE,
                    None,
                    Some(&record),
                )
                .map_err(|_| refusal("The harness could not resume the original session."))
        },
    )
}
