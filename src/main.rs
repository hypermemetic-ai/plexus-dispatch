//! `plexus-dispatch`: the activation as this process.
//!
//! ```text
//! plexus-dispatch --wss 127.0.0.1:PORT --key-file KEY --allow-key PRINCIPAL...   pinned TLS, loopback only
//! plexus-dispatch                                                              over stdin and stdout
//! plexus-dispatch key PATH                                                     make a key file (if absent), print its principal
//! ```
//!
//! A plain `--ws` is refused: a WebSocket on loopback is open to every
//! program on this machine and to any web page its browser loads, and this
//! one starts programs and types into them.

use plexus_dispatch::{Dispatch, Programs, terminal::pty::Pty};
use std::io;
use std::net::SocketAddr;

fn refuse(why: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, why.into())
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("plexus-dispatch: {e}");
            std::process::ExitCode::from(if e.kind() == io::ErrorKind::InvalidInput { 2 } else { 1 })
        }
    }
}

fn run() -> io::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("key") {
        let [_, path] = &args[..] else { return Err(refuse("usage: plexus-dispatch key PATH")) };
        return key(path);
    }
    let mut words = args.iter();
    while let Some(flag) = words.next() {
        match flag.as_str() {
            "--ws" => return Err(refuse("plexus-dispatch listens only with --wss and --allow-key: a plain WebSocket would let anything on this machine, a web page included, start programs")),
            "--wss" => {
                let addr: SocketAddr = words.next().and_then(|a| a.parse().ok()).ok_or_else(|| refuse("--wss takes 127.0.0.1:PORT"))?;
                if !addr.ip().is_loopback() {
                    return Err(refuse(format!("plexus-dispatch listens on loopback only, not {addr}")));
                }
            }
            _ => {
                words.next();
            }
        }
    }
    let programs = std::env::var_os("PLEXUS_DISPATCH_CONFIG")
        .map(|p| Programs::load(p.as_ref()))
        .transpose()?
        .unwrap_or_default();
    // The local stdio owner can browse history. A generic TLS allow-list
    // alone does not confer access to private harness conversations.
    let local = !args.iter().any(|arg| arg == "--wss");
    plexus::main(Dispatch::new(Box::new(Pty), programs).with_harness_history(local))
}

/// A new Ed25519 seed written to `path` (0600) unless a key is there, and
/// its principal printed: what a caller is told to pin.
fn key(path: &str) -> io::Result<()> {
    use std::io::{Read, Write};
    use std::os::unix::fs::OpenOptionsExt;
    if !std::path::Path::new(path).exists() {
        let mut seed = [0u8; 32];
        std::fs::File::open("/dev/urandom")?.read_exact(&mut seed)?;
        let mut f = std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(path)?;
        writeln!(f, "{}", base64(&seed))?;
    }
    println!("{}", plexus::tls::Identity::from_key_file(path)?.principal());
    Ok(())
}

fn base64(bytes: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for c in bytes.chunks(3) {
        let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
        for i in 0..4 {
            if i <= c.len() {
                out.push(A[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}
