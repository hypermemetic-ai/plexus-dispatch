use std::path::PathBuf;
use std::time::Duration;

use futures::StreamExt;
use plexus_dispatch::{Dispatch, Programs, dispatch::AgentResponse as R, terminal::pty::Pty};
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

#[tokio::test]
async fn codex_screen_and_observer_retry_backfill_stream_tools_and_leave_approval_to_screen() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("dispatch.json");
    let standin = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/codex_standin.py");
    let argv = json!(["/usr/bin/python3", standin]);
    let report_path = temp.path().join("report.json");
    let physical = temp.path().join("physical.sock");
    let policy = json!({"programs":{"mock":{"agent":"codex","argv":argv}},"folders":[temp.path()], "env":{"STANDIN_REPORT":report_path, "STANDIN_PHYSICAL_SOCKET":physical}});
    std::fs::write(&config, policy.to_string()).unwrap();
    let service = Dispatch::new(Box::new(Pty), Programs::load(&config).unwrap());
    let id = service
        .start(
            "mock".into(),
            temp.path().display().to_string(),
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap()
        .id;

    let until_screen = |needle: &'static str| {
        let (service, id) = (service.clone(), id.clone());
        async move {
            timeout(Duration::from_secs(6), async {
                loop {
                    let screen = service.screen(id.clone()).unwrap().text;
                    assert!(!screen.contains("UNEXPECTED REPLY"), "{screen}");
                    if screen.contains(needle) {
                        return;
                    }
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "screen missing {needle}: {}",
                    service.screen(id).unwrap().text
                )
            });
        }
    };
    until_screen("ready to type").await; // A resume was refused before the first user message.
    let keys = |s: &'static str| {
        service
            .write(id.clone(), s.as_bytes().to_vec())
            .unwrap()
    };
    keys("begin\r");
    let events = service.events(id.clone(), None).unwrap();
    futures::pin_mut!(events);
    let mut received = vec![];
    loop {
        let event = timeout(Duration::from_secs(5), events.next())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.agent, "codex");
        assert_eq!(event.offset, received.len() as u64 + 1);
        let ready = matches!(&event.response, R::TextDelta {text} if text=="first");
        received.push(event);
        if ready {
            break;
        }
    }
    until_screen("approval requested").await;
    assert!(service.screen(id.clone()).unwrap().text.contains("first"));
    assert!(!service.screen(id.clone()).unwrap().text.contains("second"));
    keys("approve\r");
    until_screen("approval answered on screen").await;
    until_screen("second").await;

    loop {
        let event = timeout(Duration::from_secs(5), events.next())
            .await
            .unwrap()
            .unwrap();
        let ended = matches!(event.response, R::TurnTerminal {..});
        assert_eq!(event.offset, received.len() as u64 + 1);
        received.push(event);
        if ended {
            break;
        }
    }
    keys("disconnect\r");
    until_screen("still here").await;
    keys("typing after loss\r");
    until_screen("heard typing after loss").await;
    let gap = timeout(Duration::from_secs(5), events.next())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(gap.response, R::Gap {..}));
    until_screen("observer rejoined").await;
    assert!(
        timeout(Duration::from_millis(240), events.next())
            .await
            .is_err(),
        "rejoin duplicated history"
    );
    let reply: Value = serde_json::from_slice(&std::fs::read(report_path).unwrap()).unwrap();
    let pid = PathBuf::from(format!("/proc/{}", reply["pid"].as_u64().unwrap()));
    let socket = PathBuf::from(reply["socket"].as_str().unwrap());
    assert!(pid.exists() && socket.is_symlink() && physical.exists());
    assert!(!service.stop(id).await.unwrap().alive);
    assert!(!pid.exists() && !socket.parent().unwrap().exists() && !physical.exists());
    assert_eq!(reply["observer_replies"], json!([]));
    assert_eq!(
        reply["screen_replies"],
        json!([{"id":991,"result":{"decision":"accept"}}])
    );

    assert!(matches!(events.next().await.unwrap().response, R::RunEnded { .. }));
    assert!(events.next().await.is_none());
    assert!(matches!(received[0].response, R::SessionStarted { .. }));
    let mut user = Vec::new();
    let mut answers = Vec::new();
    let mut summaries = Vec::new();
    let mut tools = Vec::new();
    let mut unknown = Vec::new();
    for event in &received {
        match &event.response {
            R::UserMessage { text, .. } => user.push(text.as_str()),
            R::TextDelta { text } => {
                assert_eq!(event.turn.as_deref(), Some("turn"));
                assert_eq!(event.item.as_deref(), Some("msg"));
                answers.push(text.as_str());
            }
            R::ThinkingDelta { text, kind, .. } => {
                assert_eq!(kind, "summary");
                assert_eq!(event.turn.as_deref(), Some("earlier"));
                summaries.push(text.as_str());
            }
            R::ToolCall { id, name, input: Some(input), .. } => {
                assert_eq!(name, "commandExecution");
                assert_eq!(event.item.as_ref(), Some(id));
                assert_eq!(serde_json::to_value(input).unwrap(), json!({"command":"echo ok"}));
                tools.push(("call", id.as_str()));
            }
            R::ToolResult { id, output: Some(output), is_error: false, .. } => {
                assert_eq!(event.item.as_ref(), Some(id));
                assert_eq!(serde_json::to_value(output).unwrap(), "ok");
                tools.push(("result", id.as_str()));
            }
            R::Native { name, data } => {
                assert_eq!(serde_json::to_value(data).unwrap()["future"]["shape"], true);
                unknown.push(name.as_str());
            }
            R::TurnTerminal { .. } | R::TurnStarted { .. } | R::SessionStarted { .. } => {}
            _ => panic!("unexpected event: {}", serde_json::to_string(event).unwrap()),
        }
    }
    assert_eq!(user, ["begin"], "overlap between resume history and live items");
    assert_eq!(answers, ["first", "second"]);
    assert_eq!(tools, [("call", "tool"), ("result", "tool")]);
    assert_eq!(unknown, ["item/future"]);
    assert_eq!(summaries, ["earlier thought"]);
    let transcript = serde_json::to_string(&received).unwrap();
    assert!(!transcript.contains("APPROVAL PAYLOAD") && !transcript.contains("CHILD SECRET"));
    assert!(!transcript.contains("SYSTEM INSTRUCTIONS"));
    assert_eq!(std::fs::read_to_string(config).unwrap(), policy.to_string());
    let ordinary = std::process::Command::new("/usr/bin/python3")
        .arg(standin)
        .output()
        .unwrap();
    assert_eq!(ordinary.stdout, b"ordinary invocation\n");
}

#[tokio::test]
async fn codex_stops_an_unresponsive_app_server_within_the_deadline() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("dispatch.json");
    let report = temp.path().join("report.json");
    let standin = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/codex_standin.py");
    let policy = json!({"programs":{"mock":{"agent":"codex","argv":["/usr/bin/python3",standin]}},
        "folders":[temp.path()], "env":{"STANDIN_STALL":"1","STANDIN_REPORT":report}});
    std::fs::write(&config, policy.to_string()).unwrap();
    let service = Dispatch::new(Box::new(Pty), Programs::load(&config).unwrap());
    let session = service
        .start(
            "mock".into(),
            temp.path().display().to_string(),
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let info: Value = serde_json::from_slice(&std::fs::read(report).unwrap()).unwrap();
    let pid = PathBuf::from(format!("/proc/{}", info["pid"].as_u64().unwrap()));
    let socket = PathBuf::from(info["socket"].as_str().unwrap());
    assert!(pid.exists() && socket.exists());
    let stopped = timeout(Duration::from_secs(4), service.stop(session.id))
        .await
        .unwrap()
        .unwrap();
    assert!(!stopped.alive && !pid.exists() && !socket.parent().unwrap().exists());
}
