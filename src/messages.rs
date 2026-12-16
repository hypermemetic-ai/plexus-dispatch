//! Independent, bounded history. Pages and the live event log share the
//! already redacted items, source identities, lock and exclusive cursor.
use crate::dispatch::{AgentItem, MessagePage};
use std::collections::VecDeque;
use std::sync::Arc;

const MAX_BYTES: usize = 2 * 1024 * 1024;

#[derive(Default)]
pub(crate) struct History {
    rows: VecDeque<(usize, Arc<AgentItem>)>,
    bytes: usize,
}

impl History {
    pub(crate) fn push(&mut self, size: usize, item: Arc<AgentItem>) {
        self.rows.push_back((size, item));
        self.bytes += size;
        while self.bytes > MAX_BYTES {
            self.bytes -= self.rows.pop_front().unwrap().0;
        }
    }

    pub(crate) fn page(&self, before: Option<u64>, limit: u32, cursor: u64) -> MessagePage {
        let end = self.rows.partition_point(|(_, item)| before.is_none_or(|bound| item.offset < bound));
        let start = end.saturating_sub(limit.clamp(1, 30) as usize);
        let messages = self.rows.range(start..end).map(|(_, item)| (**item).clone()).collect();
        MessagePage {
            messages,
            previous: (start != 0).then(|| self.rows[start].1.offset),
            cursor,
            truncated: start == 0 && self.rows.front().is_some_and(|(_, item)| item.offset > 1),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::dispatch::AgentResponse;
    use crate::events::{EventLog, Source};
    use futures::StreamExt;

    #[tokio::test]
    async fn page_and_typed_events_have_one_boundary() {
        let log = EventLog::new("a", "codex");
        assert_eq!(log.page(None, 30).cursor, 0);
        let source = Source::turn("turn").item("x");
        source.emit(&log, AgentResponse::TextDelta { text: "Hel".into() });
        let page = log.page(None, 30);
        assert_eq!(page.messages.len(), 1);
        assert_eq!(page.cursor, 1);
        assert!(matches!(&page.messages[0].response, AgentResponse::TextDelta {text} if text == "Hel"));
        source.emit(&log, AgentResponse::TextDelta { text: "lo".into() });
        source.emit(&log, AgentResponse::Message { text: "Hello!".into() });
        log.close();
        let live: Vec<_> = log.clone().read(page.cursor).unwrap().collect().await;
        assert_eq!(live.len(), 2);
        assert_eq!(live[0].offset, page.cursor + 1);
        assert!(live.iter().all(|item| item.turn == page.messages[0].turn && item.item == page.messages[0].item));
        assert!(matches!(&live[1].response, AgentResponse::Message {text} if text == "Hello!"));
        assert!(log.clone().read(log.page(None, 1).cursor).unwrap().next().await.is_none());
    }

    #[tokio::test]
    async fn pages_survive_raw_eviction_and_report_loss_only_on_the_oldest_page() {
        let log = EventLog::new("a", "claude");
        for i in 1..=4000 {
            Source::default()
                .emit(&log, AgentResponse::UserMessage { text: format!("{i}{}", "x".repeat(1000)), by: None });
        }
        let mut page = log.page(None, 1000);
        assert_eq!(page.messages.len(), 30);
        assert_eq!(page.messages[0].offset, 3971);
        let mut first = 4001;
        loop {
            for m in page.messages.iter().rev() {
                first -= 1;
                assert_eq!(m.offset, first);
            }
            assert_eq!(page.truncated, page.previous.is_none());
            if page.previous.is_none() {
                break;
            }
            page = log.page(page.previous, 30);
        }
        let gap = log.read(0).unwrap().next().await.unwrap();
        assert!(first > 1 && first < gap.offset);
        assert!(matches!(gap.response, AgentResponse::Gap { .. }));
    }
}
