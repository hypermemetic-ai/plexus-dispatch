//! Draw a saved watch (`axon -j … dispatch watch --id N > watch.jsonl`) the way
//! a renderer would, and print the screen as text: after every frame with
//! `--every`, otherwise once at the end.
//!
//! ```sh
//! cargo run --example replay -- watch.jsonl [--every]
//! ```

use std::io::BufRead;

fn main() {
    let mut args = std::env::args().skip(1);
    let path = args.next().expect("usage: replay WATCH.jsonl [--every]");
    let every = args.next().as_deref() == Some("--every");
    let mut screen: Option<vt100::Parser> = None;
    let file = std::io::BufReader::new(std::fs::File::open(&path).expect("the watch file opens"));
    for (n, line) in file.lines().enumerate() {
        let frame: serde_json::Value = serde_json::from_str(&line.expect("a line")).expect("a frame is JSON");
        let bytes = |v: &serde_json::Value| plexus_proto::bytes::decode(v.as_str().expect("base64")).expect("base64");
        if let Some(s) = frame.get("screen") {
            let mut p = vt100::Parser::new(s["rows"].as_u64().unwrap() as u16, s["cols"].as_u64().unwrap() as u16, 0);
            p.process(&bytes(&s["ansi"]));
            screen = Some(p);
        } else if let (Some(out), Some(p)) = (frame.get("output"), screen.as_mut()) {
            p.process(&bytes(out));
        } else if let (Some(size), Some(p)) = (frame.get("resized"), screen.as_mut()) {
            p.set_size(size["rows"].as_u64().unwrap() as u16, size["cols"].as_u64().unwrap() as u16);
        } else {
            println!("── frame {n}: {frame}");
        }
        if every && let Some(p) = &screen {
            println!("── frame {n}\n{}", p.screen().contents());
        }
    }
    if let Some(p) = screen.filter(|_| !every) {
        println!("{}", p.screen().contents());
    }
}
