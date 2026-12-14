//! A cursor is the last applied offset. Subscribers wait on a version signal,
//! never on a queue of copies. An evicted prefix is represented at its final
//! offset so reconnecting after a gap resumes at exactly the next item.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use futures::{StreamExt, stream::BoxStream};
use plexus::Json;
use serde_json::{Value, json};
use tokio::sync::watch;

use crate::locus::{AgentItem, ChatMessage, LocusError, MessagePage};

const BYTE_LIMIT: usize = 512 * 1024;

pub(crate) struct EventLog {
    pub(crate) checkpoint: std::sync::OnceLock<(std::path::PathBuf, crate::saved::Saved)>,
    session: String,
    agent: String,
    state: Mutex<State>,
    changed: watch::Sender<()>,
}

#[derive(Default)]
struct State {
    records: VecDeque<(usize, Arc<AgentItem>, Option<Arc<ChatMessage>>)>,
    history: crate::messages::History,
    bytes: usize,
    last: u64,
    closed: bool,
}

impl EventLog {
    pub(crate) fn new(session: &str, agent: &str) -> Arc<Self> {
        Arc::new(Self {
            checkpoint: Default::default(),
            session: session.into(),
            agent: agent.into(),
            state: Mutex::default(),
            changed: watch::channel(()).0,
        })
    }

    pub(crate) fn resume_id(&self) -> Option<&str> {
        self.checkpoint
            .get()
            .map(|(_, s)| s.native.as_str())
            .filter(|id| !id.is_empty())
    }

    pub(crate) fn remember(&self, id: &str) {
        if let Some((dir, s)) = self.checkpoint.get() {
            if s.save(dir, id).is_err() {
                self.push("gap", json!({"reason":"Could not save session for resume"}));
            }
        }
    }

    fn item(&self, offset: u64, kind: &str, data: Json) -> AgentItem {
        AgentItem {
            session: self.session.clone(),
            offset,
            time: crate::now_ms(),
            agent: self.agent.clone(),
            kind: kind.into(),
            data,
        }
    }

    pub(crate) fn push(&self, kind: &str, data: Value) {
        let payload = data.to_string();
        // All keys, the fixed punctuation, and the two decimal u64 fields
        // fit in 128 bytes. Session, agent and kind are internal ASCII tags.
        let overhead = 128 + self.session.len() + self.agent.len() + kind.len();
        let (kind, payload) = if payload.len().saturating_add(overhead) > BYTE_LIMIT {
            (
                "gap",
                json!({"dropped":1,"reason":"item exceeds log byte limit"}).to_string(),
            )
        } else {
            (kind, payload)
        };
        let size = 128 + self.session.len() + self.agent.len() + kind.len() + payload.len();
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return;
        }
        state.last += 1;
        let item = Arc::new(self.item(state.last, kind, Json(payload)));
        while state.bytes + size > BYTE_LIMIT {
            let (old, _, _) = state.records.pop_front().unwrap();
            state.bytes -= old;
        }
        let update = state.history.push(&item, &data);
        state.records.push_back((size, item, update.map(Arc::new)));
        state.bytes += size;
        self.changed.send_replace(());
    }

    pub(crate) fn close(&self) {
        self.state.lock().unwrap().closed = true;
        self.changed.send_replace(());
    }

    pub(crate) fn read(
        self: Arc<Self>,
        after: u64,
    ) -> Result<BoxStream<'static, AgentItem>, LocusError> {
        Ok(self
            .entries(after)?
            .map(|(item, _)| (*item).clone())
            .boxed())
    }

    pub(crate) fn page(&self, before: Option<u64>, limit: u32) -> MessagePage {
        let state = self.state.lock().unwrap();
        state.history.page(before, limit, state.last)
    }

    pub(crate) fn updates(
        self: Arc<Self>,
        after: u64,
    ) -> Result<BoxStream<'static, ChatMessage>, LocusError> {
        Ok(self
            .entries(after)?
            .filter_map(|(_, update)| async move { update.map(|row| (*row).clone()) })
            .boxed())
    }

    fn entries(
        self: Arc<Self>,
        after: u64,
    ) -> Result<BoxStream<'static, (Arc<AgentItem>, Option<Arc<ChatMessage>>)>, LocusError> {
        let changed = self.changed.subscribe();
        if after > self.state.lock().unwrap().last {
            return Err(LocusError::Failed(
                "offset is past the end of the agent log".into(),
            ));
        }
        Ok(futures::stream::unfold((self, after, changed), |(log, after, mut changed)| async move {
            loop {
                let item = {
                    let state = log.state.lock().unwrap();
                    if after == state.last {
                        if state.closed { return None; }
                        None
                    } else {
                        let first = state.last - state.records.len() as u64 + 1;
                        if after + 1 < first {
                            let gap = json!({"from":after + 1, "to":first - 1, "dropped":first - 1 - after});
                            let item = Arc::new(log.item(first - 1, "gap", Json(gap.to_string())));
                            let row = crate::messages::gap(&item);
                            Some((item, Some(Arc::new(row))))
                        } else {
                            let (_, item, update) = &state.records[(after + 1 - first) as usize];
                            Some((item.clone(), update.clone()))
                        }
                    }
                };
                if let Some(item) = item {
                    let cursor = item.0.offset;
                    return Some((item, (log, cursor, changed)));
                }
                changed.changed().await.ok()?;
            }
        }).boxed())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn lone_item_wakes_live_readers_and_reconnect_is_exclusive() {
        let log = EventLog::new("42", "claude");
        let raw = json!({"chunk":{"kind":"future","value":[true,4]}});
        let mut live = log.clone().read(0).unwrap();
        // Poll the reader first, with no event to wake it yet.
        let mut first = Box::pin(live.next());
        assert!(futures::poll!(&mut first).is_pending());
        log.push("unknown", raw.clone());
        let item = tokio::time::timeout(Duration::from_secs(1), first)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(item.offset, 1);
        assert_eq!(item.kind, "unknown");
        assert_eq!(serde_json::to_value(&item).unwrap()["data"], raw);
        assert_eq!(
            (item.session.as_str(), item.agent.as_str()),
            ("42", "claude")
        );
        assert!(item.time > 0);
        drop(live);
        log.push("text", json!("two"));
        log.push("tool", json!("three"));
        log.close();
        let replay: Vec<_> = log.clone().read(item.offset).unwrap().collect().await;
        assert_eq!(
            replay
                .iter()
                .map(|e| (e.offset, e.kind.as_str()))
                .collect::<Vec<_>>(),
            [(2, "text"), (3, "tool")]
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
                    producer.push("text", json!({"seq":seq, "delta":"x".repeat(16384)}));
                }
                producer.close();
            }),
        )
        .await
        .expect("producer waited for a subscriber")
        .unwrap();
        {
            let state = log.state.lock().unwrap();
            let wire_bytes: usize = state
                .records
                .iter()
                .map(|(_, i, _)| serde_json::to_vec(&**i).unwrap().len())
                .sum();
            assert!(wire_bytes <= state.bytes && state.bytes <= BYTE_LIMIT);
        }
        let gap = stalled.next().await.unwrap();
        let lost = gap.offset;
        assert!(lost > 0 && lost < 80);
        assert_eq!(gap.kind, "gap");
        assert_eq!(
            serde_json::to_value(gap).unwrap()["data"],
            json!({"from":1,"to":lost,"dropped":lost})
        );
        let mut reconnected = log.read(lost).unwrap();
        for seq in lost + 1..=80 {
            let kept = stalled.next().await.unwrap();
            assert_eq!(kept.offset, seq);
            assert_eq!(serde_json::to_value(&kept).unwrap()["data"]["seq"], seq);
            assert_eq!(kept.data, reconnected.next().await.unwrap().data);
        }
        assert!(stalled.next().await.is_none());
        assert!(reconnected.next().await.is_none());
    }

    #[tokio::test]
    async fn oversized_item_keeps_its_offset_as_a_gap() {
        let log = EventLog::new("2", "codex");
        log.push("text", json!("x".repeat(BYTE_LIMIT)));
        log.push("text", json!("kept"));
        log.close();
        let mut reader = log.read(0).unwrap();
        let first = reader.next().await.unwrap();
        assert_eq!((first.kind.as_str(), first.offset), ("gap", 1));
        assert_eq!(serde_json::to_value(first).unwrap()["data"]["dropped"], 1);
        assert_eq!(reader.next().await.unwrap().offset, 2);
    }
}

#[cfg(test)]
mod chat_tests {
    use super::*;

    #[tokio::test]
    async fn page_and_update_have_a_single_boundary() {
        let log = EventLog::new("a", "codex");
        log.push("text", json!({"params":{"itemId":"x","delta":"Hel"}}));
        log.push(
            "thinking",
            json!({"method":"item/reasoning/textDelta","params":{"itemId":"x","delta":"private"}}),
        );
        let page = log.page(None, 30);
        assert_eq!(page.messages.len(), 1);
        let first = &page.messages[0];
        assert_eq!(first.text, "Hel");
        assert!(!first.append);
        log.push("text", json!({"params":{"itemId":"x","delta":"lo"}}));
        let update = log
            .clone()
            .updates(page.cursor)
            .unwrap()
            .next()
            .await
            .unwrap();
        assert_eq!(update.id, first.id);
        assert!(update.append);
        assert_eq!(update.text, "lo");
        log.push(
            "text",
            json!({"params":{"item":{"id":"x","text":"Hello!"}}}),
        );
        log.close();
        let rest: Vec<_> = log.clone().updates(update.offset).unwrap().collect().await;
        assert_eq!(rest.len(), 1);
        assert!(!rest[0].append);
        let page = log.page(None, 30);
        assert_eq!(page.messages.len(), 1);
        assert_eq!(page.messages[0].text, "Hello!");
        assert!(log.updates(page.cursor).unwrap().next().await.is_none());
    }

    #[test]
    fn bounded_pages_survive_raw_eviction_and_report_history_loss() {
        let log = EventLog::new("a", "claude");
        for i in 1..=100_000 {
            log.push(
                "user",
                json!({"message":{"content":[{"text":i.to_string()}]}}),
            );
        }
        let recent = log.page(None, 1000);
        assert_eq!(recent.messages.len(), 30);
        assert_eq!(recent.messages[0].text, "99971");
        let mut before = recent.previous;
        let mut next = 99971;
        while before.is_some() {
            let older = log.page(before, 30);
            for m in older.messages.iter().rev() {
                next -= 1;
                assert_eq!(m.id, next);
            }
            before = older.previous;
            assert_eq!(older.truncated, before.is_none());
        }
        assert!(next > 1 && next < 98000);
    }

    #[test]
    fn claude_blocks_join_within_a_message_only() {
        let log = EventLog::new("a", "claude");
        for _ in 0..2 {
            log.push("engine", json!({"event":{"type":"message_start"}}));
            for text in ["one", "two"] {
                log.push("text", json!({"event":{"index":0,"delta":{"text":text}}}));
            }
        }
        let rows = log.page(None, 30).messages;
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r.text == "onetwo"));
    }
}
