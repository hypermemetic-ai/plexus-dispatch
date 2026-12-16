//! Read only published user and assistant prose. Consult no account, auth,
//! provider or terminal files. Exclude tools, context, reasoning and metadata.
use super::files::Entry;
use crate::{
    conversations::prose as public_text,
    dispatch::{AgentItem, AgentResponse, MessagePage, SavedConversation},
    programs::Agent,
};
use serde_json::Value;
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
};

const PREVIEW: u64 = 256 * 1024;
const WINDOW: u64 = 4 * 1024 * 1024;
const MAX_MESSAGE: usize = 48 * 1024;
const PAGE_BYTES: usize = 160 * 1024;

fn window(file: &mut File, start: u64, end: u64) -> io::Result<Vec<u8>> {
    file.seek(SeekFrom::Start(start))?;
    let mut bytes = Vec::new();
    file.take(end - start).read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn content(value: &Value, block: &str) -> Option<String> {
    if let Some(s) = value.as_str() {
        return Some(s.to_string());
    }
    let parts: Vec<_> = value
        .as_array()?
        .iter()
        .filter(|p| p["type"] == block)
        .filter_map(|p| p["text"].as_str())
        .filter(|s| !ignored(s))
        .collect();
    (!parts.is_empty()).then(|| parts.join("\n"))
}

fn ignored(text: &str) -> bool {
    let s = text.trim_start();
    s.is_empty()
        || [
            "<environment_context>",
            "# AGENTS.md instructions",
            "<local-command-",
            "<command-name>",
            "<system-reminder>",
            "<permissions instructions>",
            "<turn_aborted>",
            "<task-notification>",
            "<ide_opened_file>",
            "<ide_selection>",
            "<teammate-message",
            "<user_instructions>",
        ]
        .iter()
        .any(|prefix| s.starts_with(prefix))
}

struct Prose {
    user: bool,
    text: String,
    mirror: bool,
}
fn prose(row: &Entry, v: &Value) -> Option<Prose> {
    let p = &v["payload"];
    let (user, text, mirror) = match row.agent {
        Agent::Jsonl => return None,
        Agent::Claude => {
            if v["isMeta"] == true
                || v["isSidechain"] == true
                || v["isCompactSummary"] == true
                || v["isVisibleInTranscriptOnly"] == true
                || v["sessionId"].as_str() != Some(&row.id)
            {
                return None;
            }
            let msg = &v["message"];
            let role = v["type"].as_str()?;
            if !matches!(role, "user" | "assistant") || msg["role"] != role {
                return None;
            }
            (role == "user", content(&msg["content"], "text")?, false)
        }
        Agent::Codex => match (v["type"].as_str()?, p["type"].as_str()?) {
            ("event_msg", "user_message") => (true, p["message"].as_str()?.to_string(), false),
            ("event_msg", "agent_message") => (false, p["message"].as_str()?.to_string(), false),
            ("response_item", "message") => {
                let user = match p["role"].as_str()? {
                    "user" => true,
                    "assistant" => false,
                    _ => return None,
                };
                (
                    user,
                    content(
                        &p["content"],
                        if user { "input_text" } else { "output_text" },
                    )?,
                    true,
                )
            }
            _ => return None,
        },
    };
    if ignored(&text) {
        return None;
    }
    Some(Prose {
        user,
        text: public_text(&text).replace(&row.id, "[session]"),
        mirror,
    })
}

fn short(s: &str) -> String {
    public_text(s)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(110)
        .collect()
}

pub(super) struct Summary {
    pub title: String,
    pub project: Option<String>,
    pub cwd: Option<PathBuf>,
}

pub(super) fn inspect(row: &Entry, file: &mut File) -> io::Result<Option<Summary>> {
    let size = file.metadata()?.len();
    let head = window(file, 0, size.min(PREVIEW))?;
    let mut title = None;
    let mut first = None;
    let mut project = None;
    let mut cwd = None;
    let mut accepted = false;
    for line in head.split(|&b| b == b'\n') {
        let Ok(v) = serde_json::from_slice::<Value>(line) else {
            continue;
        };
        let meta = match row.agent {
            Agent::Codex if v["type"] == "session_meta" => {
                let p = &v["payload"];
                if p["id"] != row.id || p["source"].get("subagent").is_some() {
                    return Ok(None);
                }
                accepted = true;
                p
            }
            Agent::Claude => {
                if v["sessionId"].as_str() != Some(&row.id) {
                    continue;
                }
                if v["isSidechain"] == true {
                    return Ok(None);
                }
                if v["type"] == "custom-title" {
                    title = v["customTitle"]
                        .as_str()
                        .map(|s| short(&s.replace(&row.id, "[session]")))
                }
                &v
            }
            _ => &Value::Null,
        };
        if project.is_none() {
            cwd = meta["cwd"].as_str().map(PathBuf::from);
            project = meta["cwd"]
                .as_str()
                .and_then(|s| Path::new(s).file_name())
                .and_then(|s| s.to_str())
                .map(short);
        }
        if first.is_none()
            && let Some(message) = prose(row, &v)
        {
            if matches!(row.agent, Agent::Claude) {
                accepted = true;
            }
            if message.user {
                first = Some(short(&message.text));
            }
        }
    }
    if !accepted {
        return Ok(None);
    }
    let title = title
        .filter(|s| !s.is_empty())
        .or(first)
        .unwrap_or_else(|| "Untitled conversation".into());
    Ok(Some(Summary {
        title,
        project,
        cwd,
    }))
}

pub(super) fn describe(
    row: &Entry,
    file: &mut File,
    programs: &crate::Programs,
) -> io::Result<Option<SavedConversation>> {
    let Some(summary) = inspect(row, file)? else {
        return Ok(None);
    };
    let reason = super::continuation::route(programs, row, &summary, file)
        .err()
        .map(String::from);
    Ok(Some(SavedConversation {
        reference: row.reference.clone(),
        agent: row.agent.name().into(),
        title: summary.title,
        project: summary.project,
        updated: row.updated,
        archived: row.archived,
        resumable: reason.is_none(),
        reason,
    }))
}

/// Refuse an unfinished turn or a partially written log. Reading remains
/// available even when the harness cannot safely accept a continuation.
pub(super) fn settled(row: &Entry, file: &mut File) -> bool {
    let Ok(bytes) = window(file, row.size.saturating_sub(PREVIEW), row.size) else {
        return false;
    };
    if !bytes.ends_with(b"\n") {
        return false;
    }
    for line in bytes
        .split(|b| *b == b'\n')
        .rev()
        .filter(|line| !line.is_empty())
    {
        let Ok(v) = serde_json::from_slice::<Value>(line) else {
            return false;
        };
        if matches!(row.agent, Agent::Codex) && v["type"] == "event_msg" {
            match v["payload"]["type"].as_str() {
                Some("task_complete" | "turn_aborted") => return true,
                Some("task_started" | "exec_approval_request" | "apply_patch_approval_request") => {
                    return false;
                }
                _ => {}
            }
        }
        if matches!(row.agent, Agent::Claude)
            && v["sessionId"].as_str() == Some(&row.id)
            && v["message"]["stop_reason"] == "tool_use"
        {
            return false;
        }
        if let Some(p) = prose(row, &v) {
            return !p.user;
        }
    }
    false
}

pub(super) fn page(
    row: &Entry,
    file: &mut File,
    before: Option<u64>,
    limit: usize,
) -> io::Result<MessagePage> {
    inspect(row, file)?.ok_or(io::ErrorKind::InvalidData)?;
    let cursor = file.metadata()?.len();
    let end = before.unwrap_or(cursor);
    if end > cursor || end == 0 {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    if before.is_some() && window(file, end - 1, end)? != b"\n" {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let start = end.saturating_sub(WINDOW);
    let bytes = window(file, start, end)?;
    let mut from = if start == 0 {
        0
    } else {
        bytes
            .iter()
            .position(|b| *b == b'\n')
            .map_or(bytes.len(), |i| i + 1)
    };
    let mut previous = (start > 0).then_some(start + from as u64);
    let mut truncated = false;
    let mut items: Vec<(u64, Prose)> = Vec::new();
    let mut paired = false;
    for line in bytes[from..].split_inclusive(|b| *b == b'\n') {
        let offset = start + from as u64;
        from += line.len();
        if line.len() > 1024 * 1024 {
            truncated = true;
            continue;
        }
        let Ok(v) = serde_json::from_slice::<Value>(line) else {
            truncated = true;
            continue;
        };
        if let Some(message) = prose(row, &v) {
            // Coalesce only an adjacent event/response pair for the same
            // message. Keep the earlier offset so paging cannot replay it.
            // A rollout may contain both mirrored and standalone messages.
            if !paired
                && let Some((_, last)) = items.last()
                && last.mirror != message.mirror
                && last.user == message.user
                && last.text == message.text
            {
                paired = true;
                continue;
            }
            paired = false;
            items.push((offset, message));
        }
    }
    if previous == Some(end) {
        previous = None;
        truncated = true
    }
    let mut messages = Vec::new();
    let mut remaining = PAGE_BYTES;
    for (offset, mut msg) in items.into_iter().rev() {
        if msg.text.len() > MAX_MESSAGE {
            msg.text.truncate(msg.text.floor_char_boundary(MAX_MESSAGE));
            msg.text.push('…');
            truncated = true;
        }
        if messages.len() == limit || msg.text.len() > remaining {
            previous = messages.last().map(|m: &AgentItem| m.offset);
            break;
        }
        remaining -= msg.text.len();
        messages.push(AgentItem {
            session: row.reference.clone(),
            offset,
            time: row.updated,
            agent: row.agent.name().into(),
            turn: None,
            actor: None,
            item: None,
            response: if msg.user {
                AgentResponse::UserMessage {
                    text: msg.text,
                    by: None,
                }
            } else {
                AgentResponse::Message { text: msg.text }
            },
        });
    }
    messages.reverse();
    Ok(MessagePage {
        messages,
        previous,
        cursor,
        truncated,
    })
}

/// Read public prose once in chronological order, using the same filters and
/// mirrored-message rule as the paged reader. Avoid repeatedly rescanning a
/// long rollout, and never import tools, private hooks or native payloads.
pub(super) fn transcript(
    row: &Entry,
    file: &mut File,
) -> io::Result<Vec<(String, Option<String>)>> {
    use std::io::{BufRead, BufReader};
    file.rewind()?;
    let mut input = BufReader::new(file.take(row.size));
    let mut turns: Vec<(String, Option<String>)> = Vec::new();
    let mut previous: Option<Prose> = None;
    let mut line = Vec::new();
    while !input.fill_buf()?.is_empty() {
        line.clear();
        input
            .by_ref()
            .take(1024 * 1024 + 1)
            .read_until(b'\n', &mut line)?;
        if !line.ends_with(b"\n") {
            input.skip_until(b'\n')?;
            continue;
        }
        let Ok(v) = serde_json::from_slice::<Value>(&line) else {
            continue;
        };
        if matches!(row.agent, Agent::Codex)
            && v["type"] == "session_meta"
            && (v["payload"]["id"] != row.id || v["payload"]["source"].get("subagent").is_some())
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let Some(mut message) = prose(row, &v) else {
            continue;
        };
        if previous.as_ref().is_some_and(|p| {
            p.mirror != message.mirror && p.user == message.user && p.text == message.text
        }) {
            previous = None;
            continue;
        }
        if message.text.len() > MAX_MESSAGE {
            message
                .text
                .truncate(message.text.floor_char_boundary(MAX_MESSAGE));
            message.text.push('…');
        }
        if message.user {
            turns.push((message.text.clone(), None));
        } else {
            if turns.is_empty() {
                turns.push((String::new(), None));
            }
            let output = turns.last_mut().unwrap().1.get_or_insert_with(String::new);
            if !output.is_empty() {
                output.push_str("\n\n");
            }
            output.push_str(&message.text);
        }
        previous = Some(message);
        if turns.len() > 100_000 {
            return Err(io::ErrorKind::InvalidData.into());
        }
    }
    if turns.is_empty() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(turns)
}
