#![cfg(unix)]

use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;
use std::time::Duration;

use plexus_dispatch::dispatch::{ChatCatalog, LaunchOptions};
use plexus_dispatch::{Dispatch, DispatchError, Programs, terminal::pty::Pty};
use serde_json::{Value, json};

struct Machine {
    files: tempfile::TempDir,
}

impl Machine {
    fn new() -> Self {
        let files = tempfile::tempdir().unwrap();
        for dir in ["home", "work", "other"] {
            fs::create_dir(files.path().join(dir)).unwrap();
        }
        Self { files }
    }

    fn write(&self, file: &str, text: &str) {
        let path = self.files.path().join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }

    fn cwd(&self) -> String {
        self.files.path().join("work").display().to_string()
    }

    fn load(&self, programs: Value) -> std::io::Result<Programs> {
        self.write(
            "dispatch.json",
            &json!({
                "folders": [self.cwd()],
                "programs": programs,
                "env": {"HOME":self.files.path().join("home"), "MACHINE_SECRET": "never expose"}
            })
            .to_string(),
        );
        Programs::load(&self.files.path().join("dispatch.json"))
    }

    fn dispatch(&self, programs: Value) -> Dispatch {
        Dispatch::new(Box::new(Pty), self.load(programs).unwrap())
    }
}

fn options(id: Option<&str>, effort: Option<&str>, mode: Option<&str>) -> LaunchOptions {
    LaunchOptions {
        selection: None,
        model: id.map(Into::into),
        effort: effort.map(Into::into),
        mode: mode.map(Into::into),
    }
}

fn names(catalog: &ChatCatalog) -> Vec<&str> {
    catalog.commands.iter().map(|s| s.name.as_str()).collect()
}

#[test]
fn malformed_machine_choices_do_not_become_launchable() {
    let machine = Machine::new();
    for invalid in [
        json!({"models":[{"id":"--help"}]}),
        json!({"models":[{"id":"a / b"}]}),
        json!({"models":[{"id":"a"},{"id":"a"}]}),
        json!({"models":[{"id":"a","efforts":["high\";echo bad"]}]}),
        json!({"models":[{"id":"a","effrot":"low"}]}),
        json!({"efforts":["high","high"]}),
        json!({"commands":[{"name":"/../../escape"}]}),
        json!({"skills":[{"name":"/bad prefix"}]}),
        json!({"skills":[{"name":"$bad","description":"unsafe\nline"}]}),
        json!({"skills":[{"name":"$bad","argv":["/bin/sh"]}]}),
        json!({"unknown":true}),
    ] {
        let mut p = invalid;
        p["argv"] = json!(["/bin/true"]);
        p["agent"] = json!("codex");
        assert!(machine.load(json!({"test":p})).is_err(), "{p}");
    }
}

#[tokio::test]
async fn watch_only_plain_unknown_and_unlisted_cannot_discover_or_choose() {
    let machine = Machine::new();
    let dispatch = machine.dispatch(json!({
        "dev":{"agent":"codex","argv":["/bin/true"]}, "shell":["/bin/true"]
    }));
    let reader = dispatch.with_write_access(|| false);
    for (service, kind, dir) in [
        (&reader, "dev", machine.cwd()),
        (&dispatch, "missing", machine.cwd()),
        (&dispatch, "shell", machine.cwd()),
        (&dispatch, "dev", machine.files.path().join("other").display().to_string()),
    ] {
        assert!(matches!(service.catalog(kind.into(), dir.clone()).await, Err(DispatchError::Refused(_))));
        let request = Some(options(None, None, None));
        assert!(matches!(
            service.start(kind.into(), dir, None, None, None, request).await,
            Err(DispatchError::Refused(_))
        ));
    }
}

#[tokio::test]
async fn provider_metadata_uses_only_the_configured_home_and_approved_project() {
    let machine = Machine::new();
    machine.write("home/.codex/models_cache.json", &json!({"models":[
        {"slug":"local-1","display_name":"Local One","visibility":"list","supported_reasoning_levels":[{"effort":"slow"}],"instructions":"never expose"},
        {"slug":"hidden","display_name":"Hidden","visibility":"hide","supported_reasoning_levels":[]},
        {"slug":"--bad","display_name":"Bad","visibility":"list","supported_reasoning_levels":[]}
    ]}).to_string());
    machine.write(
        "home/.codex/skills/home/SKILL.md",
        "---\nname: home\ndescription: 'Home skill'\n---\nnever expose",
    );
    machine.write("home/.agents/skills/demo/SKILL.md", "---\nname: demo\ndescription: user copy\n---\n");
    machine.write(
        "work/.agents/skills/demo/SKILL.md",
        "---\nname: demo\ndescription: project copy\n---\nnever expose",
    );
    machine.write("work/.agents/skills/invalid/SKILL.md", "---\nname: ../bad\ndescription: never expose\n---\n");
    machine.write(
        "work/.agents/skills/truncated/SKILL.md",
        &format!("---\nname: truncated\n{}\n---", "x".repeat(9000)),
    );
    machine.write("work/.agents/skills/linked/SKILL.md", "stub");
    machine.write("other/external/SKILL.md", "---\nname: external\ndescription: never expose\n---\n");
    let files = machine.files.path();
    symlink(files.join("other/external"), files.join("work/.agents/skills/link")).unwrap();
    fs::hard_link(files.join("work/.agents/skills/linked/SKILL.md"), files.join("other/linked")).unwrap();
    machine.write(
        "home/.claude/skills/check/SKILL.md",
        "---\nname: check\ndescription: Check work\n---\nnever expose",
    );
    machine.write("work/.claude/skills/private/SKILL.md", "---\nname: private\nuser-invocable: false\n---\n");
    machine.write("work/.claude/commands/report.md", "---\ndescription: Make report\n---\nnever expose");
    machine.write("work/.claude/commands/app/create.md", "---\nname: ignored\ndescription: Create app\n---\n");
    symlink(files.join("other/external/SKILL.md"), files.join("work/.claude/commands/link.md")).unwrap();
    let dispatch = machine.dispatch(json!({
        "code":{"agent":"codex","argv":["/bin/true","never expose"]},
        "chat":{"agent":"claude","argv":["/bin/true"]},
        "user":{"agent":"claude","argv":["/bin/true","--setting-sources","user"]},
        "project":{"agent":"claude","argv":["/bin/true","--setting-sources=project"]},
        "off":{"agent":"claude","argv":["/bin/true","--disable-slash-commands"]},
    }));
    let code = dispatch.catalog("code".into(), machine.cwd()).await.unwrap();
    assert_eq!(code.models.len(), 1);
    assert_eq!(code.models[0].id, "local-1");
    assert_eq!(code.models[0].label, "Local One");
    assert_eq!(code.models[0].efforts, ["slow"]);
    assert_eq!(code.modes, ["plan"]);
    assert!(names(&code).contains(&"/goal"));
    assert!(names(&code).contains(&"/plan"));
    let skills: Vec<_> = code
        .commands
        .iter()
        .filter(|s| s.kind == "skill")
        .map(|s| (s.name.as_str(), s.description.as_str()))
        .collect();
    assert_eq!(skills, [("$demo", "project copy"), ("$home", "Home skill")]);
    let chat = dispatch.catalog("chat".into(), machine.cwd()).await.unwrap();
    assert!(chat.models.iter().any(|m| m.id == "sonnet"));
    assert!(names(&chat).contains(&"/goal"));
    assert!(names(&chat).contains(&"/check"));
    assert!(names(&chat).contains(&"/report"));
    assert!(names(&chat).contains(&"/app:create"));
    assert!(!names(&chat).contains(&"/private"));
    assert!(!names(&chat).contains(&"/link"));
    for catalog in [code, chat] {
        let text = serde_json::to_string(&catalog).unwrap();
        assert!(
            !text.contains("never expose")
                && !text.contains("/bin/true")
                && !text.contains(files.to_str().unwrap())
        );
    }
    assert!(dispatch.catalog("off".into(), machine.cwd()).await.unwrap().commands.is_empty());
    let user = dispatch.catalog("user".into(), machine.cwd()).await.unwrap();
    let project = dispatch.catalog("project".into(), machine.cwd()).await.unwrap();
    assert!(names(&user).contains(&"/check") && !names(&user).contains(&"/report"));
    assert!(names(&project).contains(&"/report") && !names(&project).contains(&"/check"));

    // Re-check the metadata on start even when a previously valid menu was shown.
    machine.write("home/.codex/models_cache.json", r#"{"models":[]}"#);
    let options = options(Some("local-1"), Some("slow"), None);
    assert!(matches!(
        dispatch.start("code".into(), machine.cwd(), None, None, None, Some(options)).await,
        Err(DispatchError::Refused(_))
    ));
}

#[tokio::test]
async fn explicit_choices_and_fixed_settings_are_enforced_again_at_start() {
    let machine = Machine::new();
    machine.write("home/.agents/skills/local/SKILL.md", "private");
    let service = machine.dispatch(json!({
        "custom": {"agent":"codex","argv":["/bin/true"],"efforts":["medium"],
            "models":[{"id":"private/fast","label":"Fast","efforts":["low"]},{"id":"deep","efforts":["high"]}],
            "commands":[{"name":"/review","description":"Review"}],"skills":[{"name":"$team"}]},
        "fixed":{"agent":"codex","argv":["/bin/true","--config=model=\"pinned\"","-c","model_reasoning_effort=\"high\""],"plan":false},
        "claude":{"agent":"claude","argv":["/bin/true","--model","pinned","--effort=high","--permission-mode","manual"]},
        "disabled":{"agent":"claude","argv":["/bin/true"],"models":[],"skills":[],"commands":[],"plan":false}
    }));
    let custom = service.catalog("custom".into(), machine.cwd()).await.unwrap();
    assert_eq!(custom.models[0].id, "private/fast");
    assert_eq!(custom.models[0].label, "Fast");
    assert_eq!(custom.models[1].label, "deep");
    assert_eq!(custom.efforts, ["medium"]);
    assert!(custom.modes.is_empty());
    assert_eq!(names(&custom), ["$team", "/review"]);
    for kind in ["fixed", "claude", "disabled"] {
        let c = service.catalog(kind.into(), machine.cwd()).await.unwrap();
        if kind == "disabled" {
            assert!(c.models.is_empty());
        } else {
            assert_eq!(c.models.len(), 1);
            assert_eq!(c.models[0].availability, plexus_dispatch::ModelAvailability::Fixed);
            assert!(!serde_json::to_string(&c).unwrap().contains("pinned"));
        }
        assert!(c.efforts.is_empty() && c.modes.is_empty());
        assert!(!names(&c).contains(&"/plan"));
    }
    for (kind, selection) in [
        ("custom", options(Some("unknown"), None, None)),
        ("custom", options(Some("private/fast"), Some("high"), None)),
        ("custom", options(None, Some("low"), None)),
        ("custom", options(None, None, Some("plan"))),
        ("custom", options(None, None, Some("bypassPermissions"))),
        ("custom", options(Some("--help"), None, None)),
        ("fixed", options(None, Some("low"), None)),
        ("claude", options(None, None, Some("plan"))),
        ("disabled", options(Some("sonnet"), None, None)),
    ] {
        assert!(
            matches!(
                service.start(kind.into(), machine.cwd(), None, None, None, Some(selection)).await,
                Err(DispatchError::Refused(_))
            ),
            "{kind}"
        );
    }
}

// Verify the actual child argv in all three launch paths without a logged-in
// agent. The private app-server and plugin validator reject extra switches.
#[tokio::test]
async fn approved_arguments_reach_only_the_agent_and_preserve_the_machine_argv() {
    let machine = Machine::new();
    machine.write(
        "driver.py",
        r#"
import json, os, socket, sys
from pathlib import Path
fixed, *args = sys.argv[1:]
assert fixed == 'one fixed argument'
if args[:2] == ['-c','plan_mode_reasoning_effort="low"'] and 'app-server' in args:
    args = args[2:]
if 'plugin' in args:
    assert args[:2] == ['plugin','validate'] and len(args) == 3
elif 'app-server' in args:
    assert args[:2] == ['app-server','--listen'] and len(args) == 3
    with socket.socket(socket.AF_UNIX) as listener:
        listener.bind(args[2].removeprefix('unix://'))
        listener.listen()
        while True:
            listener.accept()[0].close()
else:
    assert os.environ['MACHINE_SECRET'] == 'never expose'
    Path('partial').write_text(json.dumps(args))
    Path('partial').rename('report')
"#,
    );
    let argv = json!(["/usr/bin/python3", machine.files.path().join("driver.py"), "one fixed argument"]);
    let policy = json!({"agent":"claude","argv":argv,"models":[{"id":"local","provider":"local","access":"local","efforts":["high"]}]});
    let mut pipe = policy.clone();
    pipe["screen"] = json!(false);
    let mut code = policy.clone();
    code["agent"] = json!("codex");
    let mut pinned = code.clone();
    pinned["argv"].as_array_mut().unwrap().extend([json!("-c"), json!("plan_mode_reasoning_effort=\"low\"")]);
    let dispatch = machine.dispatch(json!({"code":code, "pinned":pinned, "chat":policy, "pipe":pipe}));
    let report = Path::new(&machine.cwd()).join("report");
    for kind in ["chat", "pipe", "code", "pinned"] {
        let mut request = options(Some("local"), Some("high"), Some("plan"));
        request.selection =
            Some(dispatch.catalog(kind.into(), machine.cwd()).await.unwrap().models[0].selection.clone());
        let session = dispatch.start(kind.into(), machine.cwd(), None, None, None, Some(request)).await.unwrap();
        assert_eq!(session.screen, kind != "pipe");
        let selected = session.choice.as_ref().unwrap();
        assert_eq!(selected.id, "local");
        assert_eq!(selected.provider, "local");
        assert!(selected.profile.is_none());
        assert_eq!(selected.binding.len(), 64);
        assert_eq!(session.options.unwrap().model.as_deref(), Some("local"));
        let args: Vec<String> = tokio::time::timeout(Duration::from_secs(5), async {
            while !report.is_file() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            serde_json::from_slice(&fs::read(&report).unwrap()).unwrap()
        })
        .await
        .unwrap();
        fs::remove_file(&report).unwrap();
        let has = |name: &str| args.iter().any(|a| a == name);
        assert!(args.windows(2).any(|a| a == ["--model", "local"]));
        if matches!(kind, "code" | "pinned") {
            assert!(args.windows(2).any(|a| a == ["-c", "model_reasoning_effort=\"high\""]));
            let plan = if kind == "pinned" { "low" } else { "high" };
            assert_eq!(args.iter().filter(|s| s.starts_with("plan_mode_reasoning_effort=")).count(), 1);
            assert!(has(&format!("plan_mode_reasoning_effort=\"{plan}\"")));
            assert!(args.windows(2).any(|a| a[0] == "--remote" && a[1].starts_with("unix://")));
            assert!(!has("--effort") && !has("--permission-mode") && !has("--plan") && !has("/plan"));
        } else {
            assert!(args.windows(2).any(|a| a == ["--effort", "high"]));
            assert!(args.windows(2).any(|a| a == ["--permission-mode", "plan"]));
            assert_eq!(has("--print"), kind == "pipe");
            assert_eq!(has("--plugin-dir"), kind == "chat");
        }
    }
}
