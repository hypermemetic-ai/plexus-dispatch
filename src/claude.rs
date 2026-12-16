//! A Claude mod receives a per-launch Unix socket and bearer secret. A fresh
//! private directory also isolates Claude's generated plugin types and reloads.
use std::fs;
use std::io::{self, Read};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixListener;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{oneshot, watch};

use crate::events::EventLog;
use crate::terminal::Spec;

#[path = "claude_pipe.rs"]
mod pipe;
pub(crate) use pipe::headless;

const MAX_BODY: usize = 256 * 1024;
const MAX_HEADERS: usize = 8192;

pub(crate) struct Collector {
    _files: tempfile::TempDir,
    _stop: oneshot::Sender<()>,
}

fn random<const N: usize>() -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes)
}

pub(crate) fn session_id() -> io::Result<String> {
    let mut bytes = random::<16>()?;
    bytes[6] = (bytes[6] & 15) | 0x40;
    bytes[8] = (bytes[8] & 63) | 0x80;
    let hex = hex(&bytes);
    Ok(format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

// Run the installed host's loader against the exact copy it will receive.
// The validator can write its own caches and configuration only in a fresh
// home. Interactive settings and credentials are unnecessary for validation.
fn validate(spec: &Spec, plugin: &Path, home: &Path) -> io::Result<()> {
    let mut cmd = Command::new(&spec.argv[0]);
    cmd.args(&spec.argv[1..]).args(["plugin", "validate"]).arg(plugin)
        .env_clear().env("HOME", home).env("CLAUDE_CONFIG_DIR", home.join("config"))
        .env("PATH", spec.env.get("PATH").map(String::as_str).unwrap_or("/usr/bin:/bin"))
        .current_dir(home).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
    unsafe { cmd.pre_exec(|| if libc::setsid() == -1 { Err(io::Error::last_os_error()) } else { Ok(()) }); }
    let mut child = cmd.spawn()?;
    let deadline = std::time::Instant::now() + Duration::from_secs(4);
    let result = loop {
        match child.try_wait() {
            Ok(Some(s)) if s.success() => break Ok(()),
            Ok(Some(_)) => break Err(io::Error::other("Claude rejected the event mod")),
            Ok(None) if std::time::Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
            Ok(None) => break Err(io::Error::new(io::ErrorKind::TimedOut, "Claude mod validation timed out")),
            Err(e) => break Err(e),
        }
    };
    crate::terminal::pty::end_all(child.id(), libc::SIGKILL);
    let _ = child.wait();
    result
}

pub(crate) fn prepare(spec: &mut Spec, log: Arc<EventLog>) -> io::Result<Collector> {
    let id = session_id()?;
    let token = hex(&random::<32>()?);
    let files = tempfile::Builder::new().prefix("dispatch-").tempdir()?;
    fs::set_permissions(files.path(), fs::Permissions::from_mode(0o700))?;
    let plugin = files.path().join("plugin");
    fs::create_dir_all(plugin.join(".claude-plugin"))?;
    fs::create_dir(plugin.join("hooks"))?;
    for (name, contents) in [
        (".claude-plugin/plugin.json", include_str!("../claude-mod/.claude-plugin/plugin.json")),
        ("hooks/hooks.json", include_str!("../claude-mod/hooks/hooks.json")),
        ("hooks/register.mjs", include_str!("../claude-mod/hooks/register.mjs")),
    ] {
        fs::write(plugin.join(name), contents)?;
    }
    let home = files.path().join("validation");
    fs::create_dir(&home)?;
    validate(spec, &plugin, &home)?;
    let path = files.path().join("events.sock");
    let listener = UnixListener::bind(&path)?;
    listener.set_nonblocking(true)?;
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    let (stop, mut stopped) = oneshot::channel::<()>();
    let bearer = format!("Bearer {token}");
    std::thread::Builder::new().name("dispatch-claude-events".into()).spawn(move || {
        runtime.block_on(async move {
            let Ok(listener) = tokio::net::UnixListener::from_std(listener) else { return };
            let mut clients = tokio::task::JoinSet::new();
            // The socket may be unreachable or a host policy may disable the
            // mod. Tell readers even when there is no sender to report a gap.
            let (alive, mut activity) = watch::channel(());
            let mut warned = false;
            let mut deadline = tokio::time::Instant::now() + Duration::from_secs(8);
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    _ = tokio::time::sleep_until(deadline), if !warned => {
                        log.push("gap", serde_json::json!({"reason":"Claude mod has not checked in; items may be missing"}));
                        warned = true;
                    }
                    _ = activity.changed() => {
                        warned = false;
                        deadline = tokio::time::Instant::now() + Duration::from_secs(8);
                    }
                    _ = clients.join_next(), if !clients.is_empty() => {},
                    result = listener.accept(), if clients.len() < 8 => {
                        let Ok((mut socket, _)) = result else { break };
                        let bearer = bearer.clone();
                        let log = log.clone();
                        let alive = alive.clone();
                        clients.spawn(async move {
                            let _ = tokio::time::timeout(Duration::from_secs(2), async {
                                let status = receive(&mut socket, &bearer, &log).await.unwrap_or("400 Bad Request");
                                if status == "204 No Content" { alive.send_replace(()); }
                                let reply = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                                let _ = socket.write_all(reply.as_bytes()).await;
                            }).await;
                        });
                    }
                }
            }
        });
    })?;
    spec.argv.extend(["--session-id".into(), id, "--plugin-dir".into(), plugin.to_string_lossy().into_owned()]);
    spec.env.insert("PLEXUS_DISPATCH_CLAUDE_SOCKET".into(), path.to_string_lossy().into_owned());
    spec.env.insert("PLEXUS_DISPATCH_CLAUDE_TOKEN".into(), token);
    Ok(Collector { _files: files, _stop: stop })
}

async fn receive(socket: &mut tokio::net::UnixStream, bearer: &str, log: &EventLog) -> io::Result<&'static str> {
    let mut buffer = Vec::new();
    let mut chunk = [0; 2048];
    let header_end = loop {
        let n = socket.read(&mut chunk).await?;
        if n == 0 { return Ok("400 Bad Request"); }
        buffer.extend_from_slice(&chunk[..n]);
        if let Some(at) = buffer.windows(4).position(|w| w == b"\r\n\r\n") { break at + 4 }
        if buffer.len() >= MAX_HEADERS { return Ok("431 Request Header Fields Too Large"); }
    };
    if header_end > MAX_HEADERS { return Ok("431 Request Header Fields Too Large"); }
    let mut headers = [httparse::EMPTY_HEADER; 32];
    let mut request = httparse::Request::new(&mut headers);
    if !matches!(request.parse(&buffer[..header_end]), Ok(httparse::Status::Complete(_))) {
        return Ok("400 Bad Request");
    }
    let one = |name: &str| {
        let mut matching = request.headers.iter().filter(|h| h.name.eq_ignore_ascii_case(name));
        let h = matching.next()?;
        matching.next().is_none().then_some(h.value)
    };
    if request.method != Some("POST") || request.path != Some("/events")
        || request.headers.iter().any(|h| h.name.eq_ignore_ascii_case("Origin") || h.name.eq_ignore_ascii_case("Transfer-Encoding"))
        || one("Authorization") != Some(bearer.as_bytes()) {
        return Ok("403 Forbidden");
    }
    if one("Content-Type") != Some(b"application/json") { return Ok("415 Unsupported Media Type"); }
    let Some(len) = one("Content-Length").and_then(|v| std::str::from_utf8(v).ok()).and_then(|v| v.parse::<usize>().ok())
        else { return Ok("400 Bad Request"); };
    if len > MAX_BODY { return Ok("413 Payload Too Large"); }
    let mut body = buffer.split_off(header_end);
    if body.len() > len { return Ok("400 Bad Request"); }
    let have = body.len();
    body.resize(len, 0);
    socket.read_exact(&mut body[have..]).await?;
    let Ok(items) = serde_json::from_slice::<Vec<Value>>(&body) else { return Ok("400 Bad Request"); };
    for item in items {
        let kind = match item["event"].as_str() {
            Some("prompt.submit") => "user",
            Some("turn.start") => "turn-start",
            Some("turn.complete") => "turn-end",
            Some("classic.PostToolUse" | "classic.PostToolUseFailure") => "tool",
            Some("turn.step") => match item["chunk"]["kind"].as_str() {
                Some("text") => "text",
                Some("thinking") => "thinking",
                Some("tool" | "input") => "tool",
                Some("stop") => "step-end",
                Some("engine") => "engine",
                _ => "unknown",
            },
            Some("gap") => "gap",
            _ => "unknown",
        };
        log.push(kind, item);
    }
    Ok("204 No Content")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::unix::net::UnixStream;
    use crate::terminal::Size;
    use futures::StreamExt;

    #[tokio::test]
    async fn collector_rejects_another_session_a_local_client_and_a_browser_origin() {
        let mut first = Spec { argv: vec!["/bin/true".into()], env: Default::default(),
            cwd: "/tmp".into(), size: Size {rows: 24, cols: 80} };
        let mut second = first.clone();
        let log = EventLog::new("one", "claude");
        let _first = prepare(&mut first, log.clone()).unwrap();
        let _second = prepare(&mut second, EventLog::new("two", "claude")).unwrap();
        let path = &first.env["PLEXUS_DISPATCH_CLAUDE_SOCKET"];
        let request = |token: &str, origin: &str| {
            let mut socket = UnixStream::connect(path).unwrap();
            let body = r#"[{"event":"future","data":{"raw":true}}]"#;
            write!(socket, "POST /events HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n{token}{origin}Content-Length: {}\r\n\r\n{body}", body.len()).unwrap();
            let mut response = String::new();
            socket.read_to_string(&mut response).unwrap();
            response.lines().next().unwrap().to_owned()
        };
        let bearer = |spec: &Spec| format!("Authorization: Bearer {}\r\n", spec.env["PLEXUS_DISPATCH_CLAUDE_TOKEN"]);
        assert_ne!(bearer(&first), bearer(&second));
        for (token, origin) in [
            (String::new(), ""), (bearer(&second), ""), (bearer(&first), "Origin: https://foreign.invalid\r\n")
        ] {
            assert_eq!(request(&token, origin), "HTTP/1.1 403 Forbidden");
        }
        assert_eq!(request(&bearer(&first), ""), "HTTP/1.1 204 No Content");
        log.close();
        let got = log.read(0).unwrap().collect::<Vec<_>>().await;
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].kind, "unknown");
        assert_eq!(got[0].offset, 1);
    }
}
