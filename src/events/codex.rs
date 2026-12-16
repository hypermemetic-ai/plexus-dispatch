//! Codex events arrive both as history snapshots and live notifications.
//! Use the same source id and normalization for both paths.
use serde_json::{Value, json};

use super::public::{Lifecycle, field, fields, payload, string, text};
use super::{AgentResponse as R, EventLog, Source};
use crate::dispatch::PlanStep;

#[derive(Default)]
pub(crate) struct CodexEvents {
    lifecycle: Lifecycle,
}

fn joined(v: &Value) -> String {
    if let Some(value) = v.as_str() {
        return text(value);
    }
    let pieces = v
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|part| {
            if let Some(value) = part.as_str() {
                return Some(value);
            }
            matches!(part["type"].as_str(), Some("text" | "input_text" | "summary_text" | "summaryText"))
                .then(|| part["text"].as_str())
                .flatten()
        })
        .collect::<Vec<_>>();
    text(&pieces.join("\n"))
}

fn tool_input(kind: &str, item: &Value) -> Value {
    // Command output and MCP results are separate from the invocation.
    let names: &[&str] = match kind {
        "commandExecution" => &["command", "cwd"],
        "fileChange" => &["changes"],
        "mcpToolCall" => &["server", "tool", "arguments"],
        "dynamicToolCall" => &["namespace", "tool", "arguments"],
        "collabAgentToolCall" => &["tool"],
        "webSearch" => &["query", "action"],
        "imageView" => &["path"],
        "imageGeneration" => &["size", "quality"],
        _ => &[],
    };
    fields(item, names)
}

fn tool_output<'a>(kind: &str, item: &'a Value) -> &'a Value {
    match kind {
        "commandExecution" => &item["aggregatedOutput"],
        "fileChange" => &item["changes"],
        "mcpToolCall" => field(item, &["result", "error"]),
        "dynamicToolCall" => &item["contentItems"],
        "webSearch" => &item["action"],
        "collabAgentToolCall" | "imageGeneration" => &Value::Null,
        _ => &item["output"],
    }
}

impl CodexEvents {
    pub(crate) fn item(&mut self, log: &EventLog, turn: Option<String>, item: &Value, completed: bool, new: bool) {
        let Some(kind) = item["type"].as_str() else {
            return log.gap("Codex item missing a type", Some(1));
        };
        let source = Source { turn, actor: None, item: string(item, &["id", "callId"]) };
        let emit = |r| source.emit(log, r);
        match kind {
            "userMessage" => {
                if item["isMeta"] == true {
                    return;
                }
                let text = joined(&item["content"]);
                if !text.is_empty() {
                    emit(R::UserMessage { text, by: None });
                }
            }
            "agentMessage" => {
                if let Some(s) = item["text"].as_str().filter(|s| !s.is_empty()) {
                    emit(R::Message { text: text(s) });
                }
            }
            "plan" | "reasoning" => {
                // The published summary and the plan are displayable.
                // Never use reasoning.content or raw reasoning text.
                let (kind, text) = if kind == "plan" {
                    ("plan", joined(&item["text"]))
                } else {
                    ("summary", joined(&item["summary"]))
                };
                if !text.is_empty() {
                    emit(R::ThinkingDelta { text, kind: kind.into(), snapshot: true });
                }
            }
            "commandExecution"
            | "fileChange"
            | "mcpToolCall"
            | "dynamicToolCall"
            | "collabAgentToolCall"
            | "functionCallOutput"
            | "webSearch"
            | "imageView"
            | "imageGeneration" => {
                let Some(id) = source.item.clone() else {
                    return source.malformed(log, "Codex tool item missing an id");
                };
                let input = tool_input(kind, item);
                if kind != "functionCallOutput" && (new || !completed || kind == "fileChange") {
                    emit(R::ToolCall { id: id.clone(), name: kind.into(), input: payload(&input), delta: None });
                }
                if kind == "collabAgentToolCall" {
                    self.collaborators(log, &source, item);
                }
                if completed || kind == "functionCallOutput" {
                    let status = string(item, &["status"]).unwrap_or_else(|| "completed".into());
                    let is_error = matches!(status.as_str(), "failed" | "declined" | "errored" | "error")
                        || item["success"] == false
                        || item["result"]["isError"] == true
                        || !item["error"].is_null()
                        || item["exitCode"].as_i64().is_some_and(|code| code != 0);
                    emit(R::ToolResult {
                        id,
                        is_error,
                        output: payload(tool_output(kind, item)),
                        delta: None,
                        status: Some(status),
                    });
                }
            }
            "hookPrompt" | "developerMessage" | "systemMessage" | "contextCompaction" => {}
            _ => {
                if !self.lifecycle.notify(log, &source, kind, item) {
                    source.native(log, kind, item);
                }
            }
        }
    }

    fn collaborators(&mut self, log: &EventLog, source: &Source, item: &Value) {
        // The parent gets public lifecycle information only. Never subscribe
        // to the receiver threads or read their messages from agentsStates.
        let tool = item["tool"].as_str().unwrap_or_default();
        let states = &item["agentsStates"];
        let mut ids = item["receiverThreadIds"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>();
        if let Some(values) = states.as_object() {
            for id in values.keys() {
                if !ids.contains(&id.as_str()) {
                    ids.push(id);
                }
            }
        }
        for id in ids {
            let status = states[id]["status"].as_str().unwrap_or("pendingInit");
            let kind = match status {
                "completed" | "errored" | "shutdown" | "notFound" | "failed" => "subagent.ended",
                _ if matches!(tool, "spawnAgent" | "resumeAgent") && !self.lifecycle.contains(id) => {
                    "subagent.started"
                }
                _ => "subagent.progress",
            };
            let fields = json!({"id":id,"toolUse":source.item,"description":tool,"resumed":tool=="resumeAgent",
                "status": match status { "errored"|"notFound" => "failed", "shutdown" => "stopped", status => status }});
            self.lifecycle.notify(log, source, kind, &fields);
        }
    }

    pub(crate) fn notification(&mut self, log: &EventLog, source: &Source, method: &str, p: &Value) {
        let emit = |r| source.emit(log, r);
        let delta = || string(p, &["delta", "message"]).map(|s| text(&s));
        match method {
            // This observer never receives the TUI's actionable RPC. Keep
            // just the public wait state, including its falling edge, with
            // the original turn on both the live and replay paths.
            "thread/status/changed" => {
                let status = &p["status"];
                let Some(kind) = status["type"].as_str() else { return };
                let flags: Vec<_> = status["activeFlags"].as_array().into_iter().flatten()
                    .filter_map(Value::as_str)
                    .filter(|s| matches!(*s, "waitingOnApproval" | "waitingOnUserInput"))
                    .collect();
                source.native(log, method, &json!({"status":{"type":kind,"activeFlags":flags}}));
            }
            "item/agentMessage/delta" => {
                if let Some(text) = delta() {
                    emit(R::TextDelta { text });
                }
            }
            "item/reasoning/summaryTextDelta" | "item/plan/delta" => {
                if let Some(text) = delta() {
                    emit(R::ThinkingDelta {
                        text,
                        kind: if method == "item/plan/delta" { "plan" } else { "summary" }.into(),
                        snapshot: false,
                    });
                }
            }
            "item/reasoning/summaryPartAdded" if p["summaryIndex"].as_u64().unwrap_or(0) > 0 => {
                emit(R::ThinkingDelta { text: "\n".into(), kind: "summary".into(), snapshot: false })
            }
            "item/reasoning/textDelta" | "item/reasoning/summaryPartAdded" => {}
            "item/commandExecution/outputDelta" | "item/fileChange/outputDelta" | "item/mcpToolCall/progress" => {
                if let (Some(id), Some(delta)) = (source.item.clone(), delta()) {
                    emit(R::ToolResult {
                        id,
                        is_error: false,
                        output: None,
                        delta: Some(delta),
                        status: Some("inProgress".into()),
                    });
                } else {
                    source.malformed(log, "Codex tool update missing its id or delta");
                }
            }
            "item/fileChange/patchUpdated" => {
                if let Some(id) = source.item.clone() {
                    emit(R::ToolCall {
                        id,
                        name: "fileChange".into(),
                        input: payload(&fields(p, &["changes"])),
                        delta: None,
                    });
                } else {
                    source.malformed(log, "Codex patch update missing an id");
                }
            }
            "thread/tokenUsage/updated" => {
                let usage = &p["tokenUsage"];
                let current = field(usage, &["last", "total"]);
                source.usage(log, if current.is_null() { usage } else { current }, None);
            }
            "turn/diff/updated" => {
                if let Some(diff) = p["diff"].as_str() {
                    emit(R::CodexDiff { diff: text(diff) });
                }
            }
            "turn/plan/updated" => {
                let steps = p["plan"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|step| {
                        Some(PlanStep { step: text(step["step"].as_str()?), status: string(step, &["status"])? })
                    })
                    .collect();
                emit(R::CodexPlan { explanation: string(p, &["explanation"]).map(|s| text(&s)), steps });
            }
            "thread/goal/updated" | "thread/goal/cleared" => {
                let goal = if p["goal"].is_object() { &p["goal"] } else { p };
                let status = string(goal, &["status"])
                    .unwrap_or_else(|| if method.ends_with("cleared") { "cleared" } else { "updated" }.into());
                emit(R::CodexGoal { objective: string(goal, &["objective"]).map(|s| text(&s)), status });
            }
            "skills/changed" | "skills/updated" => {
                source.native(log, method, &fields(p, &["name", "names", "status", "count"]))
            }
            "mcpServer/startupStatus/updated" | "mcpServer/status/updated" => {
                source.native(log, method, &fields(p, &["name", "server", "status"]))
            }
            "item/commandExecution/terminalInteraction"
            | "thread/started"
            | "thread/resumed"
            | "thread/settings/updated"
            | "thread/realtime/itemAdded"
            | "thread/realtime/outputAudio/delta" => {}
            _ if method.starts_with("codex/event/")
                || method.starts_with("rawResponseItem/")
                || method.starts_with("hook/")
                || method.starts_with("account/") => {}
            _ => {
                if !self.lifecycle.notify(log, source, method, p) {
                    source.native(log, method, p);
                }
            }
        }
    }
}
