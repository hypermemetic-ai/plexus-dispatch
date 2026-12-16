#![cfg(unix)]
use std::fs;
use std::time::Duration;

use futures::StreamExt;
use plexus_dispatch::dispatch::{AgentInput, AgentResponse as R, LaunchOptions};
use plexus_dispatch::{Dispatch, ModelAvailability, Programs, ProviderStatus, terminal::pty::Pty};
use serde_json::json;

const SCRIPT: &str = r#"
import sys,json,os
assert sys.argv[1:]==["--model","writer","--effort","medium"]
assert 'OPENAI_API_KEY' not in os.environ
assert os.environ["DISPATCH_PROVIDER_TOKEN"]=="fixture-only"
for line in sys.stdin:
    msg=json.loads(line)
    turn=msg["turn"]
    def send(**props):
        print(json.dumps(dict(turn=turn,**props)),flush=True)
    if msg["type"]=="prompt":
        send(type="progress",public={"done":1,"total":2})
        send(type="future",public={"result":"public","token":"private"})
        send(type="input.requested",id="1",kind="approval",description="Continue?")
    elif msg["type"]=="answer":
        assert msg["id"]=="1" and msg["decision"]=="decline"
        send(type="input.resolved",id="1",outcome="declined")
        send(type="turn.terminal",status="interrupted")
"#;

#[tokio::test]
async fn only_one_writer_can_answer_the_specific_request() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("programs.json");
    fs::write(&path,json!({
        "programs":{"writer":{"agent":"jsonl","screen":false,"argv":["/usr/bin/python3","-B","-c",SCRIPT],
            "provider":"team","profile":"named","access":"delegated","models":[{"id":"writer","efforts":["medium"]}]}},
        "folders":[temp.path()],"env":{"OPENAI_API_KEY":"ambient"}
    }).to_string()).unwrap();
    let d = Dispatch::new(Box::new(Pty), Programs::load(&path).unwrap())
        .with_provider_access(|q| {
            assert_eq!(q.harness, "jsonl");
            assert_eq!(q.profile, "named");
            Ok(ProviderStatus {
                availability: ModelAvailability::Ready,
                revision: "scoped".into(),
            })
        })
        .with_provider_env(|_| {
            Ok([("DISPATCH_PROVIDER_TOKEN".into(), "fixture-only".into())].into())
        });
    let cwd = temp.path().to_string_lossy().into_owned();
    let catalog = d.catalog("writer".into(), cwd.clone()).await.unwrap();
    assert!(
        catalog.requires_model
            && !catalog.attachments
            && catalog.commands.is_empty()
            && catalog.modes.is_empty()
    );
    let opts = LaunchOptions {
        model: Some("writer".into()),
        selection: Some(catalog.models[0].selection.clone()),
        effort: Some("medium".into()),
        mode: None,
    };
    let s = d
        .start("writer".into(), cwd, None, None, None, Some(opts))
        .await
        .unwrap();
    let stream = d.events(s.id.clone(), None).unwrap();
    futures::pin_mut!(stream);
    d.send(s.id.clone(), AgentInput::Prompt("hello".into()))
        .await
        .unwrap();
    let mut kinds = Vec::new();
    tokio::time::timeout(Duration::from_secs(8), async {
        while let Some(row) = stream.next().await {
            match row.response {
                R::Native { name, data } => {
                    assert!(!data.0.contains("private"));
                    kinds.push(name);
                }
                R::InputRequested { id, kind, .. } => {
                    assert_eq!(kind, "chat.approval");
                    let reader = d.with_write_access(|| false);
                    assert!(
                        reader
                            .answer(s.id.clone(), s.started, id.clone(), "approve".into())
                            .await
                            .is_err()
                    );
                    assert!(
                        d.answer(s.id.clone(), s.started + 1, id.clone(), "approve".into())
                            .await
                            .is_err()
                    );
                    assert!(
                        d.answer(s.id.clone(), s.started, id.clone(), "anything".into())
                            .await
                            .is_err()
                    );
                    d.answer(s.id.clone(), s.started, id.clone(), "decline".into())
                        .await
                        .unwrap();
                    assert!(
                        d.answer(s.id.clone(), s.started, id, "approve".into())
                            .await
                            .is_err()
                    );
                }
                R::InputResolved {
                    outcome, by: None, ..
                } => kinds.push(outcome),
                R::TurnTerminal { status, .. } => {
                    kinds.push(status);
                    break;
                }
                _ => (),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        kinds,
        ["jsonl.progress", "jsonl.future", "declined", "interrupted"]
    );
    d.stop(s.id).await.unwrap();
}
