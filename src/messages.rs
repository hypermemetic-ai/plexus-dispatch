//! Project public chat rows once, under the same lock as the raw event cursor.
use crate::locus::{AgentItem, ChatMessage, MessagePage};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};

const MAX_BYTES: usize = 2 * 1024 * 1024;
const MAX_ROW: usize = 512 * 1024;

#[derive(Default)]
pub(crate) struct History {
    rows: BTreeMap<u64, (String, ChatMessage)>,
    keys: HashMap<String, u64>,
    bytes: usize,
    turn: u64,
    step: u64,
    truncated: bool,
}

pub(crate) fn gap(item: &AgentItem) -> ChatMessage {
    ChatMessage {
        id: item.offset,
        offset: item.offset,
        time: item.time,
        kind: "gap".into(),
        title: None,
        text: "Some events are unavailable. Check the conversation before resending.".into(),
        append: false,
    }
}

fn display(v: &Value) -> String {
    v.as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| serde_json::to_string_pretty(v).unwrap_or_default())
}

fn content(v: &Value) -> String {
    if let Some(parts) = v.as_array() {
        parts
            .iter()
            .filter_map(|x| x["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n")
    } else {
        v.as_str().unwrap_or_default().to_owned()
    }
}

impl History {
    fn project(&mut self, event: &AgentItem, d: &Value) -> Option<(String, ChatMessage)> {
        let e = &d["event"];
        if event.kind == "turn-start" {
            self.turn = event.offset;
        }
        if e["type"] == "message_start" {
            self.step = event.offset;
        }
        let p = &d["params"];
        let item = p.get("item").unwrap_or(d);
        let block = d.get("chunk").unwrap_or(&e["delta"]);
        let mut row = gap(event);
        row.kind = event.kind.clone();
        let data = item.get("content").unwrap_or(&d["message"]["content"]);
        match event.kind.as_str() {
            "gap" => return Some((event.offset.to_string(), row)),
            "turn-end"
                if !p["turn"]["error"].is_null()
                    || d["is_error"] == true
                    || p["turn"]["status"] == "interrupted" =>
            {
                row.kind = "gap".into();
                row.text = p["turn"]["error"]["message"]
                    .as_str()
                    .unwrap_or("Turn interrupted.")
                    .into();
            }
            "text" | "user" => {
                let delta = block["text"].as_str().or(p["delta"].as_str());
                row.append = delta.is_some();
                row.text = delta
                    .or(item["text"].as_str())
                    .map(str::to_owned)
                    .unwrap_or_else(|| content(data));
                if row.text.is_empty() {
                    return None;
                }
            }
            "thinking" => {
                // Only published summaries and plans can become chat text.
                row.title = Some(
                    if item["type"] == "plan" {
                        "Plan"
                    } else {
                        "Thinking"
                    }
                    .into(),
                );
                row.text = match d["method"].as_str() {
                    Some("item/reasoning/summaryTextDelta" | "item/plan/delta") => {
                        row.append = true;
                        p["delta"].as_str()?.into()
                    }
                    _ if item["type"] == "plan" => item["text"].as_str()?.into(),
                    _ => item["summary"]
                        .as_array()?
                        .iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join("\n"),
                };
            }
            "tool" => {
                let tool = e.get("content_block").or(d.get("chunk")).unwrap_or(item);
                let result = data
                    .as_array()
                    .and_then(|a| a.iter().find(|v| v["type"] == "tool_result"));
                row.title = tool["name"]
                    .as_str()
                    .or(tool["tool"].as_str())
                    .or(match tool["type"].as_str() {
                        Some("commandExecution") => Some("Command"),
                        Some("fileChange") => Some("File changes"),
                        Some("webSearch") => Some("Search"),
                        Some("functionCallOutput") => Some("Tool result"),
                        _ => result.map(|_| "Tool result"),
                    })
                    .map(str::to_owned);
                if let Some(delta) = p["delta"].as_str().or(block["partial_json"].as_str()) {
                    row.append = true;
                    row.text = delta.into();
                } else {
                    let output = tool
                        .get("aggregatedOutput")
                        .or(tool.get("result"))
                        .or(tool.get("output"))
                        .or_else(|| result.map(|v| &v["content"]));
                    row.text = [
                        &tool["command"],
                        &tool["query"],
                        &tool["arguments"],
                        &tool["changes"],
                        output.unwrap_or(&Value::Null),
                        &p["message"],
                        &tool["status"],
                    ]
                    .into_iter()
                    .filter(|v| !v.is_null())
                    .map(display)
                    .collect::<Vec<_>>()
                    .join("\n");
                }
                if row.title.is_none() && row.text.is_empty() {
                    return None;
                }
            }
            _ => return None,
        }
        let key = if event.agent == "codex" {
            p.get("itemId")
                .or(item.get("id"))
                .filter(|v| !v.is_null())
                .map(Value::to_string)
        } else if matches!(event.kind.as_str(), "text" | "thinking" | "tool") {
            e.get("index").or(block.get("index")).map(|index| {
                format!(
                    "{}:{}:{}:{}:{}",
                    self.turn, self.step, d["turnId"], d["step"], index
                )
            })
        } else {
            None
        };
        let key = format!(
            "{}/{}",
            row.kind,
            key.unwrap_or_else(|| event.offset.to_string())
        );
        Some((key, row))
    }

    pub(crate) fn push(&mut self, event: &AgentItem, d: &Value) -> Option<ChatMessage> {
        let (key, mut update) = self.project(event, d)?;
        if let Some(&id) = self.keys.get(&key) {
            update.id = id;
        }
        let (_, row) = self.rows.entry(update.id).or_insert_with(|| {
            self.keys.insert(key.clone(), update.id);
            self.bytes += key.len() * 2 + 256;
            (
                key,
                ChatMessage {
                    text: String::new(),
                    append: false,
                    title: None,
                    ..update.clone()
                },
            )
        });
        self.bytes -= row.text.len() + row.title.as_ref().map_or(0, String::len);
        if update.append {
            row.text.push_str(&update.text);
        } else {
            row.text.clone_from(&update.text);
        }
        if update.title.is_some() {
            row.title.clone_from(&update.title);
        }
        row.offset = update.offset;
        row.time = update.time;
        if row.text.len() > MAX_ROW {
            row.text = "Message exceeds the display limit.".into();
            update.text.clone_from(&row.text);
            update.append = false;
        }
        self.bytes += row.text.len() + row.title.as_ref().map_or(0, String::len);
        while self.bytes > MAX_BYTES {
            let (_, (old, row)) = self.rows.pop_first().unwrap();
            self.keys.remove(&old);
            self.bytes -=
                old.len() * 2 + 256 + row.text.len() + row.title.as_ref().map_or(0, String::len);
            self.truncated = true;
        }
        Some(update)
    }

    pub(crate) fn page(&self, before: Option<u64>, limit: u32, cursor: u64) -> MessagePage {
        let mut rows = self.rows.range(..before.unwrap_or(u64::MAX)).rev();
        let mut messages: Vec<_> = rows
            .by_ref()
            .take(limit.clamp(1, 30) as usize)
            .map(|(_, (_, row))| row.clone())
            .collect();
        messages.reverse();
        let previous = rows.next().and_then(|_| messages.first().map(|m| m.id));
        MessagePage {
            messages,
            previous,
            cursor,
            truncated: self.truncated && previous.is_none(),
        }
    }
}
