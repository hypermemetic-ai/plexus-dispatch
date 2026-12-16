//! Both Claude transports use this state per process. The collector supplies
//! turn and step ids, while stream-json relies on submission order. Keep the
//! id chosen on the first delta even when a later snapshot has more metadata.
use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};

use serde_json::Value;

use super::public::{Lifecycle, field, payload, string, text};
use super::{AgentResponse as R, BYTE_LIMIT, EventLog, Source};

#[derive(Default)]
struct Step {
    id: String,
    provider_id: Option<String>,
    index: u64,
    text_item: Option<String>,
    several_texts: bool,
    snapshot: bool,
    thinking: Option<u64>,
    usage: Value,
}

impl Step {
    fn block(&self, source: &Source, index: u64) -> Source {
        source.item(&format!("{}:block-{index}", self.id))
    }

    fn text(&mut self, source: &Source, log: &EventLog, value: &str, snapshot: bool) {
        if value.is_empty() {
            return;
        }
        if self.text_item.is_some() && self.text_item != source.item {
            self.several_texts = true;
        }
        self.text_item.clone_from(&source.item);
        self.snapshot = snapshot;
        let text = text(value);
        source.emit(log, if snapshot { R::Message { text } } else { R::TextDelta { text } });
    }

    fn activity(&mut self, source: &Source, log: &EventLog) {
        if self.thinking.replace(self.index) != Some(self.index) {
            source.emit(log, R::ThinkingDelta { text: String::new(), kind: "activity".into(), snapshot: false });
        }
    }

    fn tokens(&mut self, log: &EventLog, source: &Source, usage: &Value) {
        let Some(changed) = usage.as_object() else {
            return;
        };
        let mut next = self.usage.clone();
        for key in ["input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens"] {
            if let Some(n) = changed.get(key).and_then(Value::as_u64) {
                next[key] = n.into();
            }
        }
        if self.usage != next {
            source.usage(log, &next, None);
            self.usage = next;
        }
    }
}

struct Tool {
    source: Source,
    block: Option<String>,
    name: String,
    partial: String,
    boundaries: Vec<usize>,
    input_hash: Option<u64>,
}

impl Tool {
    fn input(&mut self, log: &EventLog, id: &str, input: &Value) {
        let Some(public) = payload(input) else {
            return;
        };
        let mut hash = std::collections::hash_map::DefaultHasher::new();
        public.0.hash(&mut hash);
        let hash = hash.finish();
        if self.input_hash == Some(hash) {
            return;
        }
        self.input_hash = Some(hash);
        if log.sensitive(&public.0) {
            log.gap("Credential removed from Claude tool input", Some(1));
            return;
        }
        // A field name, a credential, or a private value can span chunks.
        // Publish partial JSON only after validating the entire object.
        if !self.partial.is_empty() {
            let unchanged = public.0 == self.partial;
            let mut start = 0;
            if unchanged && self.boundaries.last() == Some(&self.partial.len()) {
                for &end in &self.boundaries {
                    self.source.emit(
                        log,
                        R::ToolCall {
                            id: id.into(),
                            name: self.name.clone(),
                            input: None,
                            delta: Some(self.partial[start..end].into()),
                        },
                    );
                    start = end;
                }
            } else {
                self.source.emit(
                    log,
                    R::ToolCall {
                        id: id.into(),
                        name: self.name.clone(),
                        input: None,
                        delta: Some(public.0.clone()),
                    },
                );
            }
        }
        self.source
            .emit(log, R::ToolCall { id: id.into(), name: self.name.clone(), input: Some(public), delta: None });
    }
}

#[derive(Default)]
pub(crate) struct ClaudeEvents {
    session: String,
    turns: u64,
    steps: u64,
    queued: VecDeque<String>,
    current: Option<String>,
    messages: HashMap<Option<String>, Step>,
    tools: HashMap<String, Tool>,
    partial_bytes: usize,
    lifecycle: Lifecycle,
}

impl ClaudeEvents {
    pub(crate) fn new(session: &str) -> Self {
        Self { session: session.into(), ..Self::default() }
    }

    pub(crate) fn in_turn(&self) -> bool {
        self.current.is_some()
    }

    fn belongs(&self, v: &Value) -> bool {
        field(v, &["session_id", "sessionId"]).as_str().is_none_or(|s| s == self.session)
    }

    fn next_turn(&mut self) -> String {
        self.turns += 1;
        format!("turn-{}", self.turns)
    }

    pub(crate) fn submit(&mut self, log: &EventLog, prompt: &str) {
        let turn = self.next_turn();
        if self.queued.len() >= 1024 {
            log.gap("Too many queued Claude turns", Some(1));
            return;
        }
        Source::turn(&turn).item("prompt").emit(log, R::UserMessage { text: text(prompt), by: None });
        self.queued.push_back(turn);
        self.start(log, &mut Source::default());
    }

    fn start(&mut self, log: &EventLog, source: &mut Source) {
        if source.actor.is_some() && source.turn.is_some() {
            return;
        }
        if self.current.is_none() {
            let prompted = !self.queued.is_empty();
            let id = self.queued.pop_front().unwrap_or_else(|| self.next_turn());
            self.current = Some(id.clone());
            Source::turn(&id).emit(
                log,
                R::TurnStarted { origin: if prompted { "prompt" } else { "task_notification" }.into() },
            );
        }
        source.turn.clone_from(&self.current);
    }

    fn tool(&mut self, log: &EventLog, block: &Source, v: &Value, snapshot: bool) {
        let Some(id) = string(v, &["id", "tool_use_id"]) else {
            return block.malformed(log, "Claude tool call missing an id");
        };
        let input = &v["input"];
        // A streaming tool starts with a placeholder {}, whereas {} in
        // an assistant snapshot is a complete invocation without arguments.
        let placeholder = !snapshot && input.as_object().is_some_and(|obj| obj.is_empty());
        if !self.tools.contains_key(&id) {
            if self.tools.len() >= 512 || id.len() > 512 {
                log.gap("Claude tool index limit exceeded", Some(1));
                return;
            }
            let name = string(v, &["name", "tool_name"]).unwrap_or_else(|| "tool".into());
            let source = block.item(&id);
            if input.is_null() || placeholder {
                source.emit(log, R::ToolCall { id: id.clone(), name: name.clone(), input: None, delta: None });
            }
            self.tools.insert(
                id.clone(),
                Tool {
                    source,
                    block: block.item.clone(),
                    name,
                    partial: String::new(),
                    boundaries: vec![],
                    input_hash: None,
                },
            );
        }
        if !input.is_null() && !placeholder {
            let tool = self.tools.get_mut(&id).unwrap();
            // A snapshot can complete a missing or invalid partial sequence.
            self.partial_bytes -= tool.partial.len();
            tool.partial = String::new();
            tool.boundaries.clear();
            tool.input(log, &id, input);
        }
    }

    fn fragment(&mut self, log: &EventLog, block: &Source, delta: &Value) {
        let Some(part) = field(delta, &["partial_json", "json"]).as_str() else {
            return block.malformed(log, "Claude tool input missing a fragment");
        };
        let Some((id, tool)) = self.tools.iter_mut().find(|(_, tool)| {
            tool.block == block.item && tool.source.turn == block.turn && tool.source.actor == block.actor
        }) else {
            log.gap("Claude tool input without a call", Some(1));
            return;
        };
        if self.partial_bytes + part.len() > BYTE_LIMIT {
            self.partial_bytes -= tool.partial.len();
            tool.partial = String::new();
            tool.boundaries.clear();
            tool.block = None;
            log.gap("Claude tool input exceeds byte limit", Some(1));
            return;
        }
        self.partial_bytes += part.len();
        tool.partial.push_str(part);
        if tool.boundaries.len() < 1024 {
            tool.boundaries.push(tool.partial.len());
        }
        if part.trim_end().ends_with(['}', ']'])
            && let Ok(input) = serde_json::from_str::<Value>(&tool.partial)
        {
            tool.input(log, id, &input);
            self.partial_bytes -= tool.partial.len();
            tool.partial = String::new();
            tool.boundaries.clear();
        }
    }

    fn result(&mut self, log: &EventLog, source: &Source, v: &Value, failed: bool) {
        let Some(id) = string(v, &["tool_use_id", "toolUseId", "id"]) else {
            return source.malformed(log, "Claude tool result missing an id");
        };
        let source = if let Some(tool) = self.tools.remove(&id) {
            self.partial_bytes -= tool.partial.len();
            if !tool.partial.is_empty() {
                log.gap("Incomplete Claude tool input", Some(1));
            }
            tool.source
        } else {
            source.item(&id)
        };
        let output = payload(field(v, &["tool_response", "content", "error"]));
        let is_error = failed || v["is_error"] == true;
        source.emit(
            log,
            R::ToolResult {
                id,
                is_error,
                output,
                delta: None,
                status: Some(if is_error { "failed" } else { "completed" }.into()),
            },
        );
    }

    pub(crate) fn hook(&mut self, log: &EventLog, v: &Value) {
        if !self.belongs(v) {
            return;
        }
        let Some(name) = v["event"].as_str() else {
            return;
        };
        let mut source = Source {
            turn: string(v, &["turnId"]).or_else(|| self.current.clone()),
            actor: string(v, &["agentId"]),
            item: None,
        };
        match name {
            "prompt.submit" => {
                if v["isMeta"] == true {
                    return;
                }
                if source.turn.is_none() {
                    source.turn = Some(self.next_turn());
                }
                if let Some(prompt) = v["text"].as_str() {
                    source.item("prompt").emit(log, R::UserMessage { text: text(prompt), by: None });
                }
                self.current.clone_from(&source.turn);
            }
            "turn.start" => {
                if source.turn.is_none() {
                    source.turn = Some(self.next_turn());
                }
                if source.actor.is_none() {
                    self.current.clone_from(&source.turn);
                }
                source.emit(log, R::TurnStarted { origin: "prompt".into() });
            }
            "turn.step" => {
                let chunk = &v["chunk"];
                let step = v["step"].as_u64().unwrap_or_default();
                let index = chunk["index"].as_u64().unwrap_or_default();
                let block = source
                    .item(&format!("{}:step-{step}:block-{index}", source.turn.as_deref().unwrap_or("turn")));
                match chunk["kind"].as_str().unwrap_or_default() {
                    "text" => {
                        if let Some(value) = chunk["text"].as_str() {
                            block.emit(log, R::TextDelta { text: text(value) });
                        }
                    }
                    "thinking" => block.emit(
                        log,
                        R::ThinkingDelta { text: String::new(), kind: "activity".into(), snapshot: false },
                    ),
                    "tool" => self.tool(log, &block, chunk, false),
                    "input" => self.fragment(log, &block, chunk),
                    "stop" | "usage" => source.usage(log, &chunk["usage"], None),
                    "engine" => {}
                    kind => block.native(log, kind, chunk),
                }
            }
            "classic.PostToolUse" | "classic.PostToolUseFailure" => {
                self.result(log, &source, v, name.ends_with("Failure"))
            }
            "turn.complete" => {
                let status = match v["reason"].as_str() {
                    Some("error" | "failed") => "failed",
                    Some("abort" | "aborted" | "cancelled" | "interrupted") => "interrupted",
                    _ => "completed",
                };
                source.terminal(log, status, v);
                if source.actor.is_none() {
                    self.current = None;
                }
            }
            "gap" => log.gap("Claude collector dropped events", v["dropped"].as_u64()),
            _ if self.lifecycle.notify(log, &source, name, v) => {}
            // No generic classic.* body leaves the hook process.
            _ if name.starts_with("classic.") => {}
            _ => source.native(log, name, v),
        }
    }

    fn status(&mut self, log: &EventLog, source: &Source, name: &str, v: &Value) -> bool {
        match name {
            "status" => source.emit(
                log,
                R::ClaudeStatus {
                    status: string(v, &["status"]).unwrap_or_else(|| "idle".into()),
                    permission_mode: string(v, &["permissionMode", "permission_mode"]),
                },
            ),
            "compact_boundary" => {
                let meta = &v["compact_metadata"];
                source.emit(
                    log,
                    R::ClaudeCompact {
                        trigger: string(meta, &["trigger"]).unwrap_or_else(|| "unknown".into()),
                        pre_tokens: meta["pre_tokens"].as_u64(),
                    },
                );
            }
            "rate_limit_event" => {
                let info = &v["rate_limit_info"];
                source.emit(
                    log,
                    R::ClaudeRateLimit {
                        status: string(info, &["status"]).unwrap_or_else(|| "unknown".into()),
                        resets_at: field(info, &["resetsAt", "resets_at"]).as_u64(),
                        limit_type: string(info, &["rateLimitType", "rate_limit_type"]),
                    },
                );
            }
            _ => return self.lifecycle.notify(log, source, name, v),
        }
        true
    }

    pub(crate) fn stream(&mut self, log: &EventLog, v: &Value) {
        if !self.belongs(v) || v["isMeta"] == true || v["is_meta"] == true {
            return;
        }
        let Some(name) = v["type"].as_str() else {
            return log.gap("Claude message missing a type", Some(1));
        };
        let mut source = Source {
            turn: self.current.clone(),
            actor: string(v, &["agent_id", "agentId", "parent_tool_use_id"]),
            item: None,
        };
        self.lifecycle.attribute(&mut source);
        match name {
            "system" => {
                // init, hook output, prompts and diagnostics stay private.
                if let Some(subtype) = v["subtype"].as_str() {
                    self.status(log, &source, subtype, v);
                    if subtype == "task_notification"
                        && let Some(id) = string(v, &["task_id"])
                    {
                        self.messages.remove(&Some(id));
                    }
                }
            }
            "user" => {
                // Submitted text is recorded by the writer, never by echo.
                for block in v["message"]["content"].as_array().into_iter().flatten() {
                    if block["type"] == "tool_result" {
                        self.result(log, &source, block, false);
                    }
                }
            }
            "stream_event" | "assistant" => {
                if name == "assistant" && v["message"]["role"].as_str().is_some_and(|role| role != "assistant") {
                    return;
                }
                let event = &v["event"];
                let event_kind =
                    if name == "assistant" { "assistant" } else { event["type"].as_str().unwrap_or_default() };
                if event_kind.is_empty() {
                    return source.malformed(log, "Claude stream event missing a type");
                }
                self.start(log, &mut source);
                let mut step = self.messages.remove(&source.actor).unwrap_or_default();
                let message = if name == "assistant" { &v["message"] } else { &event["message"] };
                let message_id = string(message, &["id"]);
                if event_kind == "message_start"
                    || step.id.is_empty()
                    || (name == "assistant"
                        && step.provider_id.is_some()
                        && message_id.is_some()
                        && step.provider_id != message_id)
                {
                    self.steps += 1;
                    step = Step {
                        id: message_id.clone().unwrap_or_else(|| format!("step-{}", self.steps)),
                        ..Step::default()
                    };
                }
                if message_id.is_some() {
                    step.provider_id = message_id;
                }
                step.index = event["index"].as_u64().unwrap_or(step.index);
                let block = step.block(&source, step.index);
                match event_kind {
                    "message_start" => step.tokens(log, &source, &message["usage"]),
                    "message_delta" => step.tokens(log, &source, &event["usage"]),
                    "content_block_start" => {
                        let content = &event["content_block"];
                        match content["type"].as_str().unwrap_or_default() {
                            "tool_use" | "server_tool_use" => self.tool(log, &block, content, false),
                            "thinking" => step.activity(&block, log),
                            "text" => {
                                if let Some(value) = content["text"].as_str() {
                                    step.text(&block, log, value, false)
                                }
                            }
                            kind => block.native(log, kind, content),
                        }
                    }
                    "content_block_delta" => {
                        let delta = &event["delta"];
                        match delta["type"].as_str().unwrap_or_default() {
                            "text_delta" => {
                                if let Some(value) = delta["text"].as_str() {
                                    step.text(&block, log, value, false)
                                }
                            }
                            "thinking_delta" => step.activity(&block, log),
                            "input_json_delta" => self.fragment(log, &block, delta),
                            "signature_delta" => {}
                            kind => block.native(log, kind, delta),
                        }
                    }
                    "assistant" => {
                        let content = &message["content"];
                        // A late snapshot may contain only the text, omitting
                        // prior thinking or tool blocks and their indices.
                        let text_block = step
                            .text_item
                            .as_deref()
                            .filter(|_| !step.several_texts)
                            .map(|id| source.item(id))
                            .unwrap_or_else(|| block.clone());
                        if let Some(value) = content.as_str() {
                            step.text(&text_block, log, value, true);
                        }
                        if let Some(blocks) = content.as_array() {
                            for (index, content) in blocks.iter().enumerate() {
                                let block = if blocks.len() == 1 && content["type"] == "text" {
                                    text_block.clone()
                                } else {
                                    step.block(&source, index as u64)
                                };
                                match content["type"].as_str().unwrap_or_default() {
                                    "text" => {
                                        if let Some(value) = content["text"].as_str() {
                                            step.text(&block, log, value, true)
                                        }
                                    }
                                    "tool_use" | "server_tool_use" => self.tool(log, &block, content, true),
                                    "thinking" | "redacted_thinking" => {}
                                    kind => block.native(log, kind, content),
                                }
                            }
                        }
                        step.tokens(log, &source, &message["usage"]);
                    }
                    "content_block_stop" => {
                        if let Some(tool) = self.tools.values_mut().find(|tool| {
                            tool.block == block.item
                                && tool.source.turn == block.turn
                                && tool.source.actor == block.actor
                                && !tool.partial.is_empty()
                        }) {
                            self.partial_bytes -= tool.partial.len();
                            tool.partial = String::new();
                            tool.boundaries.clear();
                            block.malformed(log, "Incomplete Claude tool input");
                        }
                    }
                    "message_stop" => {}
                    kind => block.native(log, kind, event),
                }
                if self.messages.len() < 256 {
                    self.messages.insert(source.actor, step);
                } else {
                    log.gap("Claude concurrent message limit exceeded", None);
                }
            }
            "result" => {
                self.start(log, &mut source);
                let failed =
                    v["is_error"] == true || v["subtype"].as_str().is_some_and(|s| s.starts_with("error"));
                let mut step = self.messages.remove(&source.actor).unwrap_or_default();
                if !failed
                    && !step.snapshot
                    && !step.several_texts
                    && let Some(value) = v["result"].as_str()
                {
                    let item = source.item(step.text_item.as_deref().unwrap_or("result"));
                    step.text(&item, log, value, true);
                }
                source.usage(log, &v["usage"], v["total_cost_usd"].as_f64());
                source.terminal(log, if failed { "failed" } else { "completed" }, v);
                if source.actor.is_none() {
                    self.current = None;
                }
            }
            "tool_progress" => {
                if let Some(id) = string(v, &["tool_use_id"]) {
                    source.item(&id).emit(
                        log,
                        R::ToolResult {
                            id,
                            is_error: false,
                            output: None,
                            delta: None,
                            status: Some("inProgress".into()),
                        },
                    );
                } else {
                    source.malformed(log, "Claude tool progress missing an id");
                }
            }
            "control_request" | "control_response" | "control_cancel_request" | "keep_alive" | "auth_status" => {}
            _ if self.status(log, &source, name, v) => {}
            _ => source.native(log, name, v),
        }
    }
}
