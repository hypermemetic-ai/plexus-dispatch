//! Exercise provider frames directly so privacy regressions are caught
//! before any generated client, renderer, or test double can hide them.
use std::collections::BTreeSet;
use std::sync::Arc;

use futures::StreamExt;
use serde_json::json;

use super::claude::ClaudeEvents;
use super::codex::CodexEvents;
use super::{AgentItem, AgentResponse as R, EventLog, Source, Status};

async fn read(log: Arc<EventLog>) -> Vec<AgentItem> {
    log.close();
    let mut page = log.page(None, 30);
    let mut history = page.messages;
    while let Some(previous) = page.previous {
        page = log.page(Some(previous), 30);
        history.splice(0..0, page.messages);
    }
    let events = log.read(0).unwrap().collect::<Vec<_>>().await;
    assert_eq!(serde_json::to_value(&history).unwrap(), serde_json::to_value(&events).unwrap());
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event.offset, index as u64 + 1);
        let wire = serde_json::to_string(event).unwrap();
        assert!(!wire.contains("PRIVATE-"), "{wire}");
        let decoded: AgentItem = serde_json::from_str(&wire).unwrap();
        assert_eq!(serde_json::to_string(&decoded).unwrap(), wire);
    }
    events
}

fn tag(event: &AgentItem) -> String {
    let json = serde_json::to_value(&event.response).unwrap();
    let map = json.as_object().unwrap();
    assert_eq!(map.len(), 1);
    map.keys().next().unwrap().clone()
}

#[tokio::test]
async fn every_public_wire_variant_round_trips_from_provider_events() {
    let log = EventLog::new("s", "claude");
    log.start_session(Some("example".into()), None);
    let mut claude = ClaudeEvents::new("claude-session");
    claude.submit(&log, "describe this");
    for item in [
        json!({"type":"stream_event","event":{"type":"message_start","message":{"id":"m","usage":{"input_tokens":44}}}}),
        json!({"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"PRIVATE-thought"}}}),
        json!({"type":"stream_event","event":{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"partial"}}}),
        json!({"type":"stream_event","event":{"type":"content_block_start","index":2,"content_block":{"type":"tool_use","name":"lookup","id":"call","input":{}}}}),
        json!({"type":"stream_event","event":{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"q\":\"abc\",\"api_"}}}),
        json!({"type":"stream_event","event":{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"key\":\"PRIVATE-key\"}"}}}),
        json!({"type":"assistant","message":{"id":"m","content":[{"type":"text","text":"finished"}]}}),
        json!({"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"call","content":{"result":"shown","headers":{"Authorization":"PRIVATE-header"}}}]}}),
        json!({"type":"system","subtype":"input_requested","request_id":"r","kind":"permission","request":{"body":"PRIVATE-request"}}),
        json!({"type":"input.rerouted","id":"r","route":"terminal"}),
        json!({"type":"input.outcome_unknown","id":"r"}),
        json!({"type":"input.resolved","id":"r","outcome":"denied","payload":"PRIVATE-answer"}),
        json!({"type":"system","subtype":"task_started","task_type":"local_agent","task_id":"helper","description":"check","prompt":"PRIVATE-child"}),
        json!({"type":"system","subtype":"task_progress","task_id":"helper","description":"working","usage":{"total_tokens":45,"tool_uses":3,"duration_ms":10}}),
        json!({"type":"system","subtype":"task_started","task_type":"local_bash","task_id":"job","description":"compile"}),
        json!({"type":"system","subtype":"status","status":"compacting","permissionMode":"default","input":"PRIVATE-status"}),
        json!({"type":"system","subtype":"compact_boundary","compact_metadata":{"trigger":"auto","pre_tokens":512,"hidden":"PRIVATE-meta"}}),
        json!({"type":"rate_limit_event","rate_limit_info":{"status":"allowed","resetsAt":1234,"rateLimitType":"five_hour","key":"PRIVATE-key"}}),
        json!({"type":"future_widget","shape":{"items":[1,2,3],"system_prompt":"PRIVATE-body"},"raw_request":"PRIVATE-request"}),
        json!({"type":"result","result":"finished","usage":{"input_tokens":44,"output_tokens":13,"cache_read_input_tokens":9,"cache_creation_input_tokens":7},"total_cost_usd":0.5}),
        // These arrive after the root turn ended. Their owner is still turn-1.
        json!({"type":"system","subtype":"task_notification","task_id":"helper","status":"completed","summary":"done"}),
        json!({"type":"system","subtype":"task_notification","task_id":"job","status":"completed","summary":"built"}),
        json!({"type":"turn.parked","calls":["call"]}),
    ] {
        claude.stream(&log, &item);
    }
    log.gap("fixture gap", Some(1));
    log.end_run(Status::Ended { code: Some(0), signal: None });
    log.gap("must not append after end", None);
    let mut events = read(log).await;
    let find = |kind| events.iter().find(|item| tag(item) == kind).unwrap();
    assert_eq!(find("text.delta").item.as_deref(), Some("m:block-1"));
    assert_eq!(find("message").item, find("text.delta").item);
    assert_eq!(events.iter().filter(|item| matches!(item.response, R::Message { .. })).count(), 1);
    assert!(matches!(&find("message").response,R::Message {text} if text=="finished"));
    assert!(
        matches!(&find("thinking.delta").response,R::ThinkingDelta {text,kind,..} if text.is_empty() && kind=="activity")
    );
    assert!(matches!(&find("subagent.progress").response,R::SubagentProgress {usage:Some(u),..}
        if (u.total_tokens,u.tool_uses,u.duration_ms)==(45,3,10)));
    assert_eq!(find("subagent.ended").turn.as_deref(), Some("turn-1"));
    assert_eq!(find("subagent.ended").actor.as_deref(), Some("helper"));
    assert_eq!(find("task.ended").turn.as_deref(), Some("turn-1"));
    assert_eq!(find("input.requested").item, find("input.resolved").item);
    assert!(
        matches!(&find("claude.rate_limit").response,R::ClaudeRateLimit {resets_at:Some(1234),limit_type:Some(kind),..} if kind=="five_hour")
    );
    assert!(
        matches!(&find("claude.status").response,R::ClaudeStatus {status,permission_mode:Some(mode)} if status=="compacting" && mode=="default")
    );
    assert!(matches!(find("claude.compact").response, R::ClaudeCompact { pre_tokens: Some(512), .. }));
    assert!(
        matches!(&find("native").response,R::Native {name,data} if name=="future_widget" && serde_json::to_value(data).unwrap()["shape"]["items"]==json!([1,2,3]))
    );
    assert!(events.iter().any(|e| matches!(&e.response,R::ToolCall {input:Some(input),..}
        if serde_json::to_value(input).unwrap()==json!({"q":"abc"}))));
    assert!(events.iter().any(|e|matches!(&e.response,R::Tokens {usage}
        if (usage.input,usage.output,usage.cache_read,usage.cache_write,usage.cumulative_cost_usd)==(44,13,9,7,Some(0.5)))));
    assert!(matches!(events.last().unwrap().response, R::RunEnded { exit_code: Some(0), .. }));

    let log = EventLog::new("s2", "codex");
    let mut codex = CodexEvents::default();
    let turn = Source::turn("t");
    codex.notification(&log, &turn, "turn/diff/updated", &json!({"diff":"+line","raw":"PRIVATE-raw"}));
    codex.notification(
        &log,
        &turn,
        "turn/plan/updated",
        &json!({"explanation":"why","plan":[{"step":"build","status":"inProgress"}]}),
    );
    codex.notification(
        &log,
        &turn,
        "thread/goal/updated",
        &json!({"goal":{"objective":"finish","status":"active","instructions":"PRIVATE-goal"}}),
    );
    let extra = read(log).await;
    assert!(matches!(&extra[0].response,R::CodexDiff {diff} if diff=="+line"));
    assert!(
        matches!(&extra[1].response,R::CodexPlan {steps,..} if steps[0].step=="build" && steps[0].status=="inProgress")
    );
    assert!(matches!(&extra[2].response,R::CodexGoal {objective:Some(s),..} if s=="finish"));
    events.extend(extra);
    let actual: BTreeSet<_> = events.iter().map(tag).collect();
    let expected = [
        "session.started",
        "turn.started",
        "user.message",
        "text.delta",
        "thinking.delta",
        "message",
        "tool.call",
        "tool.result",
        "tokens",
        "input.requested",
        "input.resolved",
        "input.rerouted",
        "input.outcome_unknown",
        "subagent.started",
        "subagent.progress",
        "subagent.ended",
        "task.started",
        "task.ended",
        "turn.parked",
        "turn.terminal",
        "run.ended",
        "native",
        "gap",
        "codex.diff",
        "codex.plan",
        "codex.goal",
        "claude.status",
        "claude.compact",
        "claude.rate_limit",
    ];
    assert_eq!(actual, expected.into_iter().map(str::to_owned).collect());
}

#[tokio::test]
async fn codex_snapshots_extensions_and_tools_share_only_parent_public_data() {
    let log = EventLog::new("s", "codex");
    let mut codex = CodexEvents::default();
    let turn = Source::turn("t");
    codex.notification(&log, &turn.item("a"), "item/agentMessage/delta", &json!({"delta":"part"}));
    for item in [
        json!({"type":"agentMessage","id":"a","text":"answer"}),
        json!({"type":"reasoning","id":"r","summary":["summary"],"content":["PRIVATE-reasoning"]}),
        json!({"type":"hookPrompt","id":"h","fragments":["PRIVATE-hook"]}),
        json!({"type":"mcpToolCall","id":"m","server":"example","tool":"lookup","arguments":{"q":"term","token":"PRIVATE-token"},"result":{"content":"found","private":"PRIVATE-secret"}}),
        json!({"type":"fileChange","id":"patch","changes":[{"path":"src/lib.rs","kind":{"type":"update"},"diff":"+line"}]}),
        json!({"type":"collabAgentToolCall","id":"child","tool":"spawnAgent","receiverThreadIds":["child-1"],"prompt":"PRIVATE-prompt","agentsStates":{"child-1":{"status":"running","message":"PRIVATE-child"}}}),
        json!({"type":"collabAgentToolCall","id":"wait","tool":"wait","receiverThreadIds":["child-1"],"agentsStates":{"child-1":{"status":"completed","message":"PRIVATE-child"}}}),
        json!({"type":"futureCard","id":"c","data":{"nested":{"ok":true,"authorization":"PRIVATE-auth"}}}),
    ] {
        codex.item(&log, turn.turn.clone(), &item, true, true);
    }
    for (method, params) in [
        ("item/reasoning/textDelta", json!({"delta":"PRIVATE-text"})),
        ("hook/completed", json!({"payload":"PRIVATE-hook"})),
        ("item/commandExecution/terminalInteraction", json!({"stdin":"PRIVATE-input"})),
        ("rawResponseItem/completed", json!({"item":{"x":"PRIVATE-raw"}})),
        ("item/commandExecution/requestApproval", json!({"id":123,"command":"PRIVATE-approval"})),
        (
            "thread/tokenUsage/updated",
            json!({"tokenUsage":{"last":{"inputTokens":40,"outputTokens":3,"cachedInputTokens":12}}}),
        ),
        ("serverRequest/resolved", json!({"requestId":123,"result":"PRIVATE-decision"})),
        ("skills/changed", json!({"name":"editor","instructions":"PRIVATE-skill"})),
        (
            "mcpServer/startupStatus/updated",
            json!({"name":"example","status":"ready","config":"PRIVATE-endpoint"}),
        ),
        (
            "item/future",
            json!({"future":{"shape":true},"hidden":"PRIVATE-private","other":{"type":"control_request","data":"PRIVATE-command"}}),
        ),
    ] {
        codex.notification(&log, &turn, method, &params);
    }
    let events = read(log).await;
    assert_eq!(events[0].item, events[1].item);
    assert!(matches!(&events[1].response,R::Message {text} if text=="answer"));
    assert!(matches!(&events[2].response,R::ThinkingDelta {text,..} if text=="summary"));
    assert!(events.iter().any(|e| matches!(&e.response,R::ToolCall {id,input:Some(data),..}
        if id=="patch" && serde_json::to_value(data).unwrap()["changes"][0]["diff"]=="+line")));
    assert!(events.iter().any(|e| matches!(&e.response,R::ToolCall {id,input:Some(data),..}
        if id=="m" && serde_json::to_value(data).unwrap()["arguments"]==json!({"q":"term"}))));
    assert!(events.iter().any(|e| matches!(&e.response,R::SubagentStarted {id,..} if id=="child-1")));
    assert!(events.iter().any(|e| matches!(&e.response,R::SubagentEnded {id,..} if id=="child-1")));
    assert!(
        events
            .iter()
            .any(|e| matches!(&e.response,R::InputResolved {id,outcome,..} if id=="123" && outcome=="resolved"))
    );
    assert!(events.iter().any(
        |e| matches!(&e.response,R::Tokens {usage} if (usage.input,usage.output,usage.cache_read)==(40,3,12))
    ));
    let native: Vec<_> = events
        .iter()
        .filter_map(|e| match &e.response {
            R::Native { name, .. } => Some(name.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(native, ["futureCard", "skills/changed", "mcpServer/startupStatus/updated", "item/future"]);
}

#[tokio::test]
async fn claude_rejects_other_sessions_control_and_credentials_across_tool_fragments() {
    let log = EventLog::new("s", "claude");
    log.secrets.set(vec!["PRIVATE-bearer".into()]).unwrap();
    let mut claude = ClaudeEvents::new("mine");
    for item in [
        json!({"type":"system","subtype":"hook_response","stdout":"PRIVATE-hook"}),
        json!({"type":"control_request","request":{"body":"PRIVATE-request"}}),
        json!({"type":"control_response","response":"PRIVATE-decision"}),
        json!({"type":"assistant","session_id":"other","message":{"content":[{"type":"text","text":"PRIVATE-other"}]}}),
        json!({"type":"future","data":{"headers":{"Authorization":"PRIVATE-header"},"password":"PRIVATE-password","visible":4}}),
    ] {
        claude.stream(&log, &item);
    }
    for item in [
        json!({"event":"prompt.submit","session_id":"other","text":"PRIVATE-other"}),
        json!({"event":"classic.Unrecognized","body":"PRIVATE-body"}),
        json!({"event":"turn.start","turnId":"t"}),
        json!({"event":"turn.step","chunk":{"kind":"tool","id":"tool","name":"Bash"}}),
        json!({"event":"turn.step","chunk":{"kind":"input","json":"{\"command\":\"echo PRIVATE-"}}),
        json!({"event":"turn.step","chunk":{"kind":"input","json":"bearer\"}"}}),
        json!({"event":"classic.PostToolUse","tool_use_id":"tool","tool_response":{"stdout":"PRIVATE-bearer"}}),
    ] {
        claude.hook(&log, &item);
    }
    log.end_run(Status::Ended { code: None, signal: Some("TERM".into()) });
    let events = read(log).await;
    let tags: Vec<_> = events.iter().map(tag).collect();
    assert_eq!(tags, ["native", "turn.started", "tool.call", "gap", "gap", "turn.terminal", "run.ended"]);
    assert!(matches!(&events[5].response,R::TurnTerminal {status,..} if status=="interrupted"));
    assert!(matches!(&events[6].response,R::RunEnded {signal:Some(s),..} if s=="TERM"));
}

#[tokio::test]
async fn malformed_tools_report_a_gap_instead_of_disappearing_or_exposing_the_frame() {
    let log = EventLog::new("s", "claude");
    let mut claude = ClaudeEvents::new("mine");
    claude.stream(
        &log,
        &json!({"type":"stream_event","event":{"type":"content_block_start","index":0,
        "content_block":{"type":"tool_use","name":"lookup","input":{"x":"PRIVATE-input"}}}}),
    );
    claude.hook(&log, &json!({"event":"classic.PostToolUse","tool_response":"PRIVATE-result"}));
    let mut codex = CodexEvents::default();
    codex.item(
        &log,
        Some("t".into()),
        &json!({"type":"commandExecution","command":"PRIVATE-command"}),
        false,
        true,
    );
    codex.notification(&log, &Source::turn("t"), "item/fileChange/patchUpdated", &json!({"diff":"PRIVATE-diff"}));
    let events = read(log).await;
    assert_eq!(events.len(), 5);
    for item in &events[1..] {
        assert!(matches!(&item.response,R::Gap {dropped:Some(1),reason,..} if reason.contains("missing")));
        assert!(item.turn.is_some());
    }
}

#[tokio::test]
async fn late_claude_subagent_output_stays_on_its_original_turn() {
    let log = EventLog::new("s", "claude");
    let mut claude = ClaudeEvents::new("mine");
    claude.submit(&log, "first");
    claude.stream(&log, &json!({"type":"stream_event","event":{"type":"message_start"}}));
    claude.stream(&log,&json!({"type":"system","subtype":"task_started","task_id":"child","task_type":"local_agent","tool_use_id":"tool"}));
    claude.stream(&log, &json!({"type":"result","result":"first answer"}));
    claude.submit(&log, "second");
    claude.stream(&log, &json!({"type":"stream_event","event":{"type":"message_start"}}));
    claude.stream(&log,&json!({"type":"assistant","parent_tool_use_id":"tool","message":{"id":"late","content":[{"type":"text","text":"child answer"}]}}));
    claude.stream(&log, &json!({"type":"result","result":"second answer"}));
    let events = read(log).await;
    let answers: Vec<_> = events
        .iter()
        .filter_map(|e| match &e.response {
            R::Message { text } => Some((text.as_str(), e.turn.as_deref(), e.actor.as_deref())),
            _ => None,
        })
        .collect();
    assert_eq!(
        answers,
        [
            ("first answer", Some("turn-1"), None),
            ("child answer", Some("turn-1"), Some("child")),
            ("second answer", Some("turn-2"), None)
        ]
    );
}
