//! The boundary between provider frames and the public stream. Normalize
//! known records field by field. Extensions keep their name and public JSON,
//! never the surrounding envelope, credentials or control messages.
use plexus::Json;
use serde_json::{Value, json};
use std::collections::HashMap;

use super::{AgentResponse as R, EventLog, Source};
use crate::dispatch::{SubagentUsage, TokenUsage};

pub(super) fn field<'a>(v: &'a Value, keys: &[&str]) -> &'a Value {
    keys.iter().find_map(|key| v.get(key).filter(|v| !v.is_null())).unwrap_or(&Value::Null)
}

pub(super) fn string(v: &Value, keys: &[&str]) -> Option<String> {
    match field(v, keys) {
        Value::String(s) if !s.is_empty() => Some(text(s)),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn count(v: &Value, keys: &[&str]) -> u64 {
    field(v, keys).as_u64().unwrap_or_default()
}

fn normalized(value: &str) -> String {
    value.chars().filter(char::is_ascii_alphanumeric).map(|c| c.to_ascii_lowercase()).collect()
}

pub(crate) fn credential(name: &str) -> bool {
    let key = normalized(name);
    [
        "password",
        "passwd",
        "secret",
        "credential",
        "token",
        "apikey",
        "privatekey",
        "accesskey",
        "authorization",
        "cookie",
        "bearer",
        "oauth",
        "authkey",
    ]
    .iter()
    .any(|word| key.contains(word))
        || matches!(key.as_str(), "auth" | "key" | "headers" | "authentication")
}

fn private(name: &str) -> bool {
    let key = normalized(name);
    credential(&key)
        || key.starts_with("raw")
        || [
            "reasoning",
            "thinking",
            "prompt",
            "instructions",
            "system",
            "control",
            "request",
            "approval",
            "hook",
            "signature",
            "private",
            "encrypted",
            "transcript",
            "settings",
            "environment",
            "context",
            "permission",
            "redacted",
            "threadid",
            "sessionid",
            "userdata",
            "debug",
            "internal",
            "metadata",
            "config",
            "diagnostic",
            "chainofthought",
            "hidden",
            "transport",
        ]
        .iter()
        .any(|word| key.contains(word))
        || matches!(key.as_str(), "env" | "body" | "messages" | "stdin" | "history" | "login" | "auth" | "headers")
}

fn carries_credential(s: &str) -> bool {
    let lower = s.to_ascii_lowercase();
    [
        "bearer ",
        "authorization:",
        "-----begin private key",
        "-----begin openssh private key",
        "sk-ant-",
        "sk-proj-",
        "ghp_",
        "github_pat_",
        "xoxb-",
        "xoxp-",
        "--password ",
        "--api-key ",
        "--token ",
        "://oauth2:",
    ]
    .iter()
    .any(|m| lower.contains(m))
        || lower.split(|c: char| c.is_whitespace() || matches!(c, ',' | '{' | '[' | ';')).any(|word| {
            let Some((key, _)) = word.split_once(['=', ':']) else {
                return false;
            };
            credential(key)
        })
}

pub(super) fn text(value: &str) -> String {
    if carries_credential(value) { "[redacted]" } else { value }.to_owned()
}

fn filtered(v: &Value) -> Value {
    match v {
        Value::Object(map) => {
            if ["type", "kind", "role", "event", "method"].iter().any(|key| v[key].as_str().is_some_and(private)) {
                return Value::Null;
            }
            Value::Object(
                map.iter()
                    .filter(|(key, _)| !private(key) && !carries_credential(key))
                    .map(|(key, value)| (key.clone(), filtered(value)))
                    .collect(),
            )
        }
        Value::Array(values) => Value::Array(values.iter().map(filtered).collect()),
        Value::String(s) if carries_credential(s) => json!("[redacted]"),
        _ => v.clone(),
    }
}

pub(super) fn payload(v: &Value) -> Option<Json> {
    if v.is_null() {
        return None;
    }
    let public = filtered(v);
    (!public.is_null()).then(|| Json(public.to_string()))
}

/// Select the public subset of a known envelope; do not implicitly expose
/// new fields when the provider extends that envelope.
pub(super) fn fields(v: &Value, names: &[&str]) -> Value {
    Value::Object(
        names
            .iter()
            .filter_map(|&key| v.get(key).filter(|v| !v.is_null()).map(|value| (key.to_owned(), value.clone())))
            .collect(),
    )
}

impl Source {
    pub(super) fn native(&self, log: &EventLog, name: &str, data: &Value) {
        if name.is_empty() || private(name) || carries_credential(name) {
            return;
        }
        if let Some(data) = payload(data) {
            self.emit(log, R::Native { name: name.into(), data });
        }
    }

    pub(super) fn usage(&self, log: &EventLog, v: &Value, cost: Option<f64>) {
        if !v.is_object() && cost.is_none() {
            return;
        }
        self.emit(
            log,
            R::Tokens {
                usage: TokenUsage {
                    input: count(v, &["input_tokens", "inputTokens", "input"]),
                    output: count(v, &["output_tokens", "outputTokens", "output"]),
                    cache_read: count(
                        v,
                        &["cache_read_input_tokens", "cachedInputTokens", "cacheRead", "cache_read"],
                    ),
                    cache_write: count(v, &["cache_creation_input_tokens", "cacheWrite", "cache_write"]),
                    cumulative_cost_usd: cost,
                },
            },
        );
    }

    pub(crate) fn terminal(&self, log: &EventLog, status: &str, v: &Value) {
        self.emit(
            log,
            R::TurnTerminal {
                status: status.into(),
                detail: string(v, &["detail"]),
                thread_disposition: string(v, &["threadDisposition", "thread_disposition"])
                    .or_else(|| Some("reusable".into())),
                stopped_by: string(v, &["stoppedBy", "stopped_by"]),
            },
        );
    }
}

/// Public background notifications can arrive after the turn that started
/// the task. Keep the originating turn and parent with the task until then.
#[derive(Default)]
pub(super) struct Lifecycle {
    jobs: HashMap<String, Job>,
}

#[derive(Clone)]
struct Job {
    owner: Source,
    subagent: bool,
    tool_use: Option<String>,
}

fn job_usage(v: &Value) -> Option<SubagentUsage> {
    let u = &v["usage"];
    u.is_object().then(|| SubagentUsage {
        total_tokens: count(u, &["total_tokens", "totalTokens"]),
        tool_uses: count(u, &["tool_uses", "toolUses"]),
        duration_ms: count(u, &["duration_ms", "durationMs"]),
    })
}

impl Lifecycle {
    pub(super) fn contains(&self, id: &str) -> bool {
        self.jobs.contains_key(id)
    }

    /// Claude identifies nested frames by parent_tool_use_id, while
    /// task notifications use task_id. Keep one actor and originating turn.
    pub(super) fn attribute(&self, source: &mut Source) {
        let Some(actor) = source.actor.as_deref() else {
            return;
        };
        if let Some((id, job)) = self
            .jobs
            .get_key_value(actor)
            .or_else(|| self.jobs.iter().find(|(_, job)| job.subagent && job.tool_use.as_deref() == Some(actor)))
        {
            source.actor = Some(id.clone());
            source.turn.clone_from(&job.owner.turn);
        }
    }

    /// This path receives notifications only. Requests and replies belong
    /// to the terminal. A resolution notification alone says nothing about
    /// whether a tool was allowed.
    pub(super) fn notify(&mut self, log: &EventLog, source: &Source, name: &str, v: &Value) -> bool {
        let key = normalized(name);
        let kind = key.strip_prefix("classic").unwrap_or(&key);
        let emit = |r| source.emit(log, r);
        if kind == "turnparked" {
            let calls = v["calls"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|id| id.as_str().map(str::to_owned).or_else(|| string(id, &["id", "callId"])))
                .collect();
            emit(R::TurnParked { calls });
            return true;
        }
        if let Some(id) = string(v, &["requestId", "request_id", "callId", "call_id", "id"]) {
            let input = source.item(&id);
            let response = match kind {
                "inputrequested" => Some(R::InputRequested {
                    id,
                    kind: string(v, &["inputKind", "input_kind", "kind"]).unwrap_or_else(|| "input".into()),
                    description: string(v, &["description"]),
                }),
                "inputresolved" | "serverrequestresolved" => Some(R::InputResolved {
                    id,
                    outcome: string(v, &["outcome", "status"]).unwrap_or_else(|| "resolved".into()),
                    by: string(v, &["by"]),
                }),
                "inputrerouted" => {
                    Some(R::InputRerouted { id, route: string(v, &["route"]).unwrap_or_else(|| "unknown".into()) })
                }
                "inputoutcomeunknown" => Some(R::InputOutcomeUnknown { id }),
                _ => None,
            };
            if let Some(response) = response {
                input.emit(log, response);
                return true;
            }
        }
        let start = matches!(kind, "subagentstart" | "subagentstarted" | "taskstarted" | "taskcreated");
        let progress = matches!(kind, "subagentprogress" | "taskprogress" | "taskupdated");
        let end =
            matches!(kind, "subagentstop" | "subagentended" | "taskended" | "taskcompleted" | "tasknotification");
        if !(start || progress || end) {
            return false;
        }
        let Some(id) = string(v, &["task_id", "taskId", "agent_id", "agentId", "id"]) else {
            return false;
        };
        let task_type = string(v, &["task_type", "taskType"]).unwrap_or_else(|| "task".into());
        let Job { owner, subagent, tool_use } = self.jobs.get(&id).cloned().unwrap_or_else(|| Job {
            owner: source.clone(),
            subagent: kind.starts_with("subagent")
                || matches!(
                    task_type.as_str(),
                    "local_agent" | "remote_agent" | "agent" | "subagent" | "in_process_teammate"
                ),
            tool_use: string(v, &["tool_use_id", "toolUseId", "toolUse"]),
        });
        let mut src = owner.item(&id);
        let parent = string(v, &["parent", "parent_id", "parentId"])
            .or_else(|| owner.actor.clone())
            .filter(|parent| parent != &id);
        if subagent {
            src.actor = Some(id.clone());
        }
        let description = string(v, &["description", "subject"]).unwrap_or_default();
        if start {
            if self.jobs.len() < 4096 && id.len() <= 160 {
                self.jobs.insert(id.clone(), Job { owner, subagent, tool_use: tool_use.clone() });
            } else {
                log.gap("Too many concurrent background tasks", None);
            }
            src.emit(
                log,
                if subagent {
                    R::SubagentStarted {
                        id,
                        parent,
                        tool_use,
                        agent_type: string(v, &["agent_type", "agentType"]),
                        description,
                        background: v["background"].as_bool().unwrap_or(true),
                        depth: v["depth"].as_u64().and_then(|n| n.try_into().ok()).unwrap_or(1),
                        resumed: v["resumed"].as_bool().unwrap_or_default(),
                    }
                } else {
                    R::TaskStarted {
                        id,
                        owner: string(v, &["owner"]).or_else(|| src.actor.clone()),
                        tool_use,
                        task_type,
                        description,
                    }
                },
            );
        } else if progress {
            if subagent {
                src.emit(
                    log,
                    R::SubagentProgress {
                        id,
                        description,
                        last_tool: string(v, &["last_tool_name", "lastTool"]),
                        usage: job_usage(v),
                    },
                );
            } else {
                src.native(log, name, &fields(v, &["task_id", "taskId", "description", "status", "subject"]));
            }
        } else {
            self.jobs.remove(&id);
            let status = string(v, &["status"]).unwrap_or_else(|| "completed".into());
            let summary = string(v, &["summary"]);
            src.emit(
                log,
                if subagent {
                    R::SubagentEnded { id, status, summary, usage: job_usage(v) }
                } else {
                    R::TaskEnded { id, status, summary }
                },
            );
        }
        true
    }
}
