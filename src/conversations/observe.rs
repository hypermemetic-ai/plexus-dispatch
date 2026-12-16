//! Attach a terminal outcome only to a matched root prompt. Other clients,
//! backfilled sessions and subagents can all emit events on the same log.
use super::*;
use crate::dispatch::{AgentItem, AgentResponse};
use std::collections::VecDeque;

const MAX_REPLY: usize = 512 * 1024;

pub(crate) struct Pending {
    ledger: Arc<Ledger>,
    scope: String,
    turn: String,
    prompt: String,
    source: Option<String>,
    // Item snapshots replace their own deltas, preserving item order.
    blocks: Vec<(Option<String>, String)>,
    bytes: usize,
}

impl Pending {
    pub(super) fn new(ledger: Arc<Ledger>, scope: String, turn: String, text: &str) -> Self {
        Self {
            ledger,
            scope,
            turn,
            prompt: echo(text),
            source: None,
            blocks: Vec::new(),
            bytes: 0,
        }
    }

    fn save(&self, status: &str, last: Option<u64>, log: &EventLog) {
        let text = self
            .blocks
            .iter()
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>()
            .join("\n\n");
        let reply = (!text.is_empty()).then(|| log.public_prose(&text));
        // If the store fails after the claim, reconnect still finds a consumed
        // turn. A storage error can never make the prompt executable again.
        if self
            .ledger
            .db
            .lock()
            .unwrap()
            .execute(
                "UPDATE turns SET status=?1,reply=COALESCE(?2,reply),last=?3
             WHERE scope=?4 AND turn=?5 AND status IN ('uncertain','accepted','confirmed')",
                params![status, reply, last, self.scope, self.turn],
            )
            .is_err()
        {
            eprintln!("Dispatch could not update a conversation outcome");
        }
    }

    fn text(&mut self, item: &AgentItem, text: &str, snapshot: bool) {
        let index = self.blocks.iter().position(|(id, _)| *id == item.item);
        if index.is_none() && self.blocks.len() == 1024 {
            return;
        }
        let i = index.unwrap_or_else(|| {
            self.blocks.push((item.item.clone(), String::new()));
            self.blocks.len() - 1
        });
        let output = &mut self.blocks[i].1;
        if snapshot {
            self.bytes -= output.len();
            output.clear();
        }
        let remaining = MAX_REPLY.saturating_sub(self.bytes);
        let amount = text.floor_char_boundary(remaining.min(text.len()));
        output.push_str(&text[..amount]);
        self.bytes += amount;
    }
}

fn echo(text: &str) -> String {
    let trimmed = text.trim();
    digest(&trimmed.strip_prefix("/plan ").unwrap_or(trimmed).trim())
}

pub(crate) fn observe(pending: &mut VecDeque<Pending>, log: &EventLog, item: &AgentItem) {
    use AgentResponse::*;
    if pending.is_empty() || item.actor.is_some() {
        return;
    }
    if matches!(item.response, RunEnded { .. }) {
        for turn in pending.drain(..) {
            let status = if turn.source.is_some() {
                "interrupted"
            } else {
                "uncertain"
            };
            turn.save(status, Some(item.offset), log);
        }
        return;
    }
    let Some(source) = &item.turn else { return };
    if let UserMessage { text, .. } = &item.response {
        let prompt = echo(text);
        if let Some(turn) = pending
            .iter_mut()
            .find(|p| p.source.is_none() && p.prompt == prompt)
        {
            turn.source = Some(source.clone());
            turn.save("confirmed", None, log);
        }
        return;
    }
    if let TurnTerminal { status, .. } = &item.response {
        let outcome = match status.as_str() {
            "complete" | "completed" | "success" => "complete",
            "cancelled" | "canceled" | "aborted" | "interrupted" => "interrupted",
            _ => "failed",
        };
        pending.retain(|turn| {
            if turn.source.as_ref() != Some(source) {
                return true;
            }
            turn.save(outcome, Some(item.offset), log);
            false
        });
        return;
    }
    let Some(turn) = pending
        .iter_mut()
        .rev()
        .find(|p| p.source.as_ref() == Some(source))
    else {
        return;
    };
    match &item.response {
        TextDelta { text } => turn.text(item, text, false),
        Message { text } => {
            turn.text(item, text, true);
            turn.save("confirmed", None, log);
        }
        _ => {}
    }
}
