//! A cursor is the last applied offset. Subscribers wait on a version signal,
//! never on a queue of copies. An evicted prefix is represented at its final
//! offset so reconnecting after a gap resumes at exactly the next item.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use futures::{StreamExt, stream::BoxStream};
use tokio::sync::watch;

use crate::{
    DispatchError,
    dispatch::{AgentItem, AgentResponse},
    terminal::Status,
};

/// Provider source identity, independent of the offset assigned by Dispatch.
#[derive(Default, Clone)]
pub(crate) struct Source {
    pub turn: Option<String>,
    pub actor: Option<String>,
    pub item: Option<String>,
}

impl Source {
    pub fn turn(id: &str) -> Self {
        Self { turn: Some(id.into()), ..Self::default() }
    }

    pub fn item(&self, id: &str) -> Self {
        Self { item: Some(id.into()), ..self.clone() }
    }

    #[cfg(unix)]
    fn malformed(&self, log: &EventLog, reason: &str) {
        self.emit(log, AgentResponse::Gap { reason: reason.into(), from: None, to: None, dropped: Some(1) });
    }

    pub fn emit(&self, log: &EventLog, response: AgentResponse) {
        log.append(&mut log.state.lock().unwrap(), self, response)
    }
}

#[cfg(unix)]
pub(crate) mod claude;
#[cfg(unix)]
pub(crate) mod codex;
#[cfg(unix)]
mod public;
#[cfg(unix)]
pub(crate) use public::text as public_text;
#[cfg(unix)]
pub(crate) use public::credential;
#[cfg(windows)]
pub(crate) fn credential(_: &str) -> bool { true }

const BYTE_LIMIT: usize = 512 * 1024;

pub(crate) struct EventLog {
    pub(crate) native: std::sync::OnceLock<String>,
    pub(crate) checkpoint: std::sync::OnceLock<crate::saved::Checkpoint>,
    session: String,
    agent: String,
    state: Mutex<State>,
    changed: watch::Sender<()>,
    #[cfg(unix)]
    secrets: std::sync::OnceLock<Vec<String>>,
}

#[derive(Default)]
struct State {
    pending: VecDeque<crate::conversations::Pending>,
    records: VecDeque<(usize, Arc<AgentItem>)>,
    history: crate::messages::History,
    bytes: usize,
    last: u64,
    active_turn: Option<String>,
    closed: bool,
}

impl EventLog {
    pub(crate) fn cursor(&self) -> u64 {
        self.state.lock().unwrap().last
    }

    pub(crate) fn claim(
        &self, f: impl FnOnce(u64) -> Result<Option<crate::conversations::Pending>, DispatchError>,
    ) -> Result<bool, DispatchError> {
        let mut state = self.state.lock().unwrap();
        if state.closed { return Err(DispatchError::Ended(self.session.clone())); }
        let Some(pending) = f(state.last)? else { return Ok(false) };
        // A terminal-only command may never echo a user message.
        if state.pending.len() == 128 { state.pending.pop_front(); }
        state.pending.push_back(pending);
        Ok(true)
    }

    pub(crate) fn public_prose(&self, text: &str) -> String {
        #[cfg(unix)]
        if self.sensitive(&serde_json::to_string(text).unwrap()) {
            return "[redacted]".into();
        }
        let prose = crate::conversations::prose(text);
        match self.native.get().map(String::as_str).or_else(|| self.resume_id()) {
            Some(id) if !id.is_empty() => prose.replace(id, "[session]"),
            _ => prose,
        }
    }

    pub(crate) fn new(session: &str, agent: &str) -> Arc<Self> {
        Arc::new(Self {
            native: Default::default(),
            checkpoint: Default::default(),
            session: session.into(),
            agent: agent.into(),
            state: Mutex::default(),
            changed: watch::channel(()).0,
            #[cfg(unix)]
            secrets: Default::default(),
        })
    }

    // Guard against a provider echoing a configured credential (including
    // the per-launch collector bearer) in an otherwise public field.
    #[cfg(unix)]
    pub(crate) fn protect(&self, spec: &crate::terminal::Spec) {
        self.secrets.get_or_init(|| {
            spec.env
                .iter()
                .filter(|(key, value)| public::credential(key) && !value.is_empty())
                .map(|(_, value)| {
                    let escaped = serde_json::to_string(value).unwrap();
                    // A one-character setting should not match every offset.
                    if value.len() < 4 { escaped } else { escaped[1..escaped.len() - 1].to_owned() }
                })
                .collect()
        });
    }

    #[cfg(unix)]
    fn sensitive(&self, wire: &str) -> bool {
        self.secrets.get().is_some_and(|secrets| secrets.iter().any(|s| wire.contains(s)))
    }

    pub(crate) fn resume_id(&self) -> Option<&str> {
        self.checkpoint.get().and_then(crate::saved::Checkpoint::resume_id)
    }

    pub(crate) fn remember(&self, id: &str) {
        let _ = self.native.set(id.to_owned());
        if let Some(checkpoint) = self.checkpoint.get()
            && checkpoint.remember(id).is_err()
        {
            self.gap("Could not save session for resume", None);
        }
    }

    pub(crate) fn stopped(&self) {
        if let Some(checkpoint) = self.checkpoint.get()
            && checkpoint.stopped().is_err()
        {
            self.gap("Could not save stopped session state", None);
        }
    }

    pub(crate) fn start_session(&self, model: Option<String>, permission_mode: Option<String>) {
        Source::default().emit(
            self,
            AgentResponse::SessionStarted {
                session: self.session.clone(),
                model,
                harness_version: None,
                permission_mode,
            },
        );
    }

    /// Close atomically with the terminal status. A collector racing the
    /// exit callback must never append after run.ended.
    pub(crate) fn end_run(&self, status: Status) {
        let mut state = self.state.lock().unwrap();
        if let Some(turn) = state.active_turn.take() {
            self.append(
                &mut state,
                &Source::turn(&turn),
                AgentResponse::TurnTerminal {
                    status: "interrupted".into(),
                    detail: Some("Agent process exited".into()),
                    thread_disposition: Some("broken".into()),
                    stopped_by: None,
                },
            );
        }
        let (exit_code, signal) = match status {
            Status::Ended { code, signal } => (code, signal),
            Status::Running => (None, None),
        };
        self.append(
            &mut state,
            &Source::default(),
            AgentResponse::RunEnded {
                run: self.session.clone(),
                reason: "process_exited".into(),
                exit_code,
                signal,
            },
        );
        state.closed = true;
    }

    pub(crate) fn gap(&self, reason: &str, dropped: Option<u64>) {
        Source::default().emit(self, AgentResponse::Gap { reason: reason.into(), from: None, to: None, dropped });
    }

    fn item(&self, offset: u64, source: &Source, response: AgentResponse) -> AgentItem {
        AgentItem {
            session: self.session.clone(),
            offset,
            time: crate::now_ms(),
            agent: self.agent.clone(),
            turn: source.turn.clone(),
            actor: source.actor.clone(),
            item: source.item.clone(),
            response,
        }
    }

    fn append(&self, state: &mut State, source: &Source, response: AgentResponse) {
        if state.closed {
            return;
        }
        if source.actor.is_none() {
            match response {
                AgentResponse::TurnStarted { .. } => state.active_turn.clone_from(&source.turn),
                AgentResponse::TurnTerminal { .. } | AgentResponse::TurnParked { .. }
                    if state.active_turn == source.turn =>
                {
                    state.active_turn = None
                }
                _ => {}
            }
        }
        state.last += 1;
        let offset = state.last;
        let mut item = self.item(offset, source, response);
        // Charge the complete wire representation, including escaped text,
        // optional identity fields, and arbitrary JSON inside tool/native items.
        let wire = serde_json::to_string(&item).unwrap();
        let mut size = wire.len();
        #[cfg(unix)]
        let sensitive = self.sensitive(&wire);
        #[cfg(not(unix))]
        let sensitive = false;
        if size > BYTE_LIMIT || sensitive {
            item = self.item(
                offset,
                &Source::default(),
                AgentResponse::Gap {
                    reason: if sensitive { "credential removed" } else { "item exceeds log byte limit" }.into(),
                    from: Some(offset),
                    to: Some(offset),
                    dropped: Some(1),
                },
            );
            size = serde_json::to_vec(&item).unwrap().len();
        }
        while state.bytes + size > BYTE_LIMIT {
            let (old, _) = state.records.pop_front().unwrap();
            state.bytes -= old;
        }
        crate::conversations::observe(&mut state.pending, self, &item);
        let item = Arc::new(item);
        state.history.push(size, item.clone());
        state.records.push_back((size, item));
        state.bytes += size;
        self.changed.send_replace(());
    }

    pub(crate) fn close(&self) {
        self.state.lock().unwrap().closed = true;
        self.changed.send_replace(());
    }

    pub(crate) fn page(&self, before: Option<u64>, limit: u32) -> crate::dispatch::MessagePage {
        let state = self.state.lock().unwrap();
        state.history.page(before, limit, state.last)
    }

    pub(crate) fn read(self: Arc<Self>, after: u64) -> Result<BoxStream<'static, AgentItem>, DispatchError> {
        let changed = self.changed.subscribe();
        if after > self.state.lock().unwrap().last {
            return Err(DispatchError::Failed("offset is past the end of the agent log".into()));
        }
        Ok(futures::stream::unfold((self, after, changed), |(log, after, mut changed)| async move {
            loop {
                let item = {
                    let state = log.state.lock().unwrap();
                    if after == state.last {
                        if state.closed {
                            return None;
                        }
                        None
                    } else {
                        let first = state.last - state.records.len() as u64 + 1;
                        if after + 1 < first {
                            let gap = AgentResponse::Gap {
                                reason: "agent log prefix evicted".into(),
                                from: Some(after + 1),
                                to: Some(first - 1),
                                dropped: Some(first - 1 - after),
                            };
                            Some(Arc::new(log.item(first - 1, &Source::default(), gap)))
                        } else {
                            Some(state.records[(after + 1 - first) as usize].1.clone())
                        }
                    }
                };
                if let Some(item) = item {
                    return Some(((*item).clone(), (log, item.offset, changed)));
                }
                changed.changed().await.ok()?;
            }
        })
        .boxed())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plexus::Json;
    use serde_json::json;
    use std::time::Duration;

    fn text(log: &EventLog, value: impl Into<String>) {
        Source::default().emit(log, AgentResponse::TextDelta { text: value.into() });
    }

    #[tokio::test]
    async fn lone_item_wakes_live_readers_and_reconnect_is_exclusive() {
        let log = EventLog::new("42", "claude");
        let raw = json!({"chunk":{"kind":"future","value":[true,4]}});
        let mut live = log.clone().read(0).unwrap();
        // Poll the reader first, with no event to wake it yet.
        let mut first = Box::pin(live.next());
        assert!(futures::poll!(&mut first).is_pending());
        Source::turn("t")
            .item("i")
            .emit(&log, AgentResponse::Native { name: "future".into(), data: Json(raw.to_string()) });
        let item = tokio::time::timeout(Duration::from_secs(1), first).await.unwrap().unwrap();
        assert_eq!(item.offset, 1);
        assert_eq!(item.turn.as_deref(), Some("t"));
        assert_eq!(item.item.as_deref(), Some("i"));
        let AgentResponse::Native { name, data } = item.response else { panic!() };
        assert_eq!(name, "future");
        assert_eq!(serde_json::to_value(data).unwrap(), raw);
        assert_eq!((item.session.as_str(), item.agent.as_str()), ("42", "claude"));
        assert!(item.time > 0);
        drop(live);
        text(&log, "two");
        text(&log, "three");
        log.close();
        let replay: Vec<_> = log.clone().read(item.offset).unwrap().collect().await;
        assert_eq!(
            replay
                .iter()
                .map(|e| match &e.response {
                    AgentResponse::TextDelta { text } => (e.offset, text.as_str()),
                    _ => panic!(),
                })
                .collect::<Vec<_>>(),
            [(2, "two"), (3, "three")]
        );
        assert!(log.clone().read(3).unwrap().next().await.is_none());
        assert!(log.read(4).is_err());
    }

    #[tokio::test]
    async fn stalled_reader_does_not_block_producer_and_reports_precise_gap() {
        let log = EventLog::new("1", "codex");
        let mut stalled = log.clone().read(0).unwrap();
        let producer = log.clone();
        tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || {
                for seq in 1..=80 {
                    text(&producer, format!("{seq}{}", "x".repeat(16384)));
                }
                producer.close();
            }),
        )
        .await
        .expect("producer waited for a subscriber")
        .unwrap();
        {
            let state = log.state.lock().unwrap();
            let wire_bytes: usize =
                state.records.iter().map(|(_, i)| serde_json::to_vec(&**i).unwrap().len()).sum();
            assert!(wire_bytes <= state.bytes && state.bytes <= BYTE_LIMIT);
        }
        let gap = stalled.next().await.unwrap();
        let lost = gap.offset;
        assert!(lost > 0 && lost < 80);
        assert!(matches!(gap.response, AgentResponse::Gap {
            from: Some(1), to: Some(end), dropped: Some(count), ..
        } if end == lost && count == lost));
        let mut reconnected = log.read(lost).unwrap();
        for seq in lost + 1..=80 {
            let kept = stalled.next().await.unwrap();
            assert_eq!(kept.offset, seq);
            assert!(
                matches!(&kept.response, AgentResponse::TextDelta {text} if text.starts_with(&seq.to_string()))
            );
            assert_eq!(
                serde_json::to_value(kept).unwrap(),
                serde_json::to_value(reconnected.next().await.unwrap()).unwrap()
            );
        }
        assert!(stalled.next().await.is_none());
        assert!(reconnected.next().await.is_none());
    }

    #[tokio::test]
    async fn oversized_item_keeps_its_offset_as_a_gap() {
        let log = EventLog::new("2", "codex");
        text(&log, "x".repeat(BYTE_LIMIT));
        text(&log, "kept");
        log.close();
        let mut reader = log.read(0).unwrap();
        let first = reader.next().await.unwrap();
        assert_eq!(first.offset, 1);
        assert!(matches!(first.response, AgentResponse::Gap { from: Some(1), to: Some(1), dropped: Some(1), .. }));
        assert_eq!(reader.next().await.unwrap().offset, 2);
    }
}

#[cfg(all(test, unix))]
mod adapter_tests;
