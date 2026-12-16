//! Private, per-computer index. The registry keeps file identities only.
//! Browsers supply opaque references, never directories, native ids or filenames.
use crate::{
    DispatchError, Registry,
    dispatch::{HistoryPage, MessagePage},
};

fn missing() -> DispatchError {
    DispatchError::NotFound("Saved conversation no longer available".into())
}

#[cfg(unix)]
mod continuation;
#[cfg(unix)]
mod files;
#[cfg(unix)]
pub(crate) use continuation::adopt;
#[cfg(unix)]
pub(crate) use files::profile_id;
#[cfg(not(unix))]
pub(crate) fn profile_id(_: &crate::Programs, _: crate::Agent) -> Option<String> {
    None
}

/// A first-run profile may have only a pinned location until the initial
/// launch creates its directory. Once a directory is pinned, require it too.
pub(crate) fn same_profile(pin: &str, current: Option<&str>) -> bool {
    current.is_some_and(|id| {
        id == pin
            || (pin.len() == 64
                && id
                    .strip_prefix(pin)
                    .is_some_and(|tail| tail.starts_with(':')))
    })
}
#[cfg(not(unix))]
pub(crate) fn adopt(_: &crate::Dispatch, _: &str) -> Result<crate::Session, DispatchError> {
    Err(DispatchError::Refused(
        "Native continuation is unavailable on this computer".into(),
    ))
}
#[cfg(unix)]
mod records;
#[cfg(unix)]
use files::Entry;

#[derive(Default)]
pub(super) struct Index {
    #[cfg(unix)]
    entries: Vec<Entry>,
    unavailable: Vec<String>,
    truncated: bool,
}

#[cfg(unix)]
fn managed(registry: &Registry) -> std::collections::HashSet<(String, String)> {
    let profiles: std::collections::HashMap<_, _> = [crate::Agent::Codex, crate::Agent::Claude]
        .into_iter()
        .map(|a| (a.name(), profile_id(&registry.programs, a)))
        .collect();
    let matches = |agent: &str, pin: &Option<String>| {
        pin.as_ref()
            .is_none_or(|p| same_profile(p, profiles.get(agent).and_then(Option::as_deref)))
    };
    let mut ids: std::collections::HashSet<_> = registry
        .sessions
        .lock()
        .unwrap()
        .iter()
        .filter_map(|h| {
            if !matches(h.agent?.name(), &h.native_profile) {
                return None;
            }
            let native = h
                .log
                .native
                .get()
                .map(String::as_str)
                .or_else(|| h.log.resume_id())?;
            Some((h.agent?.name().to_owned(), native.to_owned()))
        })
        .collect();
    ids.extend(
        registry
            .programs
            .saved
            .lock()
            .unwrap()
            .values()
            .filter(|s| matches(&s.agent, &s.native_profile))
            .map(|s| (s.agent.clone(), s.native.clone())),
    );
    ids
}

#[cfg(unix)]
pub(super) fn list(
    registry: &Registry,
    agent: Option<String>,
    after: Option<String>,
    limit: u32,
) -> Result<HistoryPage, DispatchError> {
    if !matches!(agent.as_deref(), None | Some("codex" | "claude")) {
        return Err(DispatchError::Refused("Unknown history source".into()));
    }
    let _adoption = registry.adopting.lock().unwrap();
    let tracked = managed(registry);
    let mut index = registry.history.lock().unwrap();
    if after.is_none() {
        *index = files::discover(registry);
    }
    let matches = |name: &str| agent.as_deref().is_none_or(|a| a == name);
    let mut page = HistoryPage {
        sessions: vec![],
        next: None,
        unavailable: index
            .unavailable
            .iter()
            .filter(|a| matches(a))
            .cloned()
            .collect(),
        truncated: index.truncated,
    };
    let start = if let Some(cursor) = after {
        1 + index
            .entries
            .iter()
            .position(|r| r.reference == cursor && matches(r.agent.name()))
            .ok_or_else(missing)?
    } else {
        0
    };
    let mut rows = index.entries[start..]
        .iter()
        .filter(|r| {
            matches(r.agent.name()) && !tracked.contains(&(r.agent.name().to_owned(), r.id.clone()))
        })
        .peekable();
    // Bound work even if a directory contains unreadable or malformed sessions.
    let mut examined = 0;
    while let Some(row) = rows.next() {
        examined += 1;
        match row
            .open(&registry.programs)
            .and_then(|mut f| records::describe(row, &mut f, &registry.programs))
        {
            Ok(Some(session)) => page.sessions.push(session),
            Ok(None) => (),
            Err(_) => page.truncated = true,
        }
        if examined >= 60 || page.sessions.len() >= limit.clamp(1, 30) as usize {
            if rows.peek().is_some() {
                page.next = Some(row.reference.clone());
            }
            break;
        }
    }
    Ok(page)
}

#[cfg(unix)]
pub(super) fn read(
    registry: &Registry,
    reference: String,
    before: Option<u64>,
    limit: u32,
) -> Result<MessagePage, DispatchError> {
    let entry = registry
        .history
        .lock()
        .unwrap()
        .entries
        .iter()
        .find(|r| r.reference == reference)
        .cloned()
        .ok_or_else(missing)?;
    if managed(registry).contains(&(entry.agent.name().to_string(), entry.id.clone())) {
        return Err(missing());
    }
    let mut file = entry.open(&registry.programs).map_err(|_| missing())?;
    records::page(&entry, &mut file, before, limit.clamp(1, 30) as usize).map_err(|_| missing())
}

#[cfg(not(unix))]
pub(super) fn list(
    _: &Registry,
    agent: Option<String>,
    _: Option<String>,
    _: u32,
) -> Result<HistoryPage, DispatchError> {
    Ok(HistoryPage {
        sessions: vec![],
        next: None,
        truncated: false,
        unavailable: agent
            .map(|s| vec![s])
            .unwrap_or_else(|| vec!["codex".into(), "claude".into()]),
    })
}

#[cfg(not(unix))]
pub(super) fn read(
    _: &Registry,
    _: String,
    _: Option<u64>,
    _: u32,
) -> Result<MessagePage, DispatchError> {
    Err(missing())
}
