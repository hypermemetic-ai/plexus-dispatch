//! Questions a program asks its terminal, answered here.
//!
//! A terminal user interface asks the terminal where the cursor is, what
//! kind of terminal it is, how large it is and what its colours are, and
//! some wait for the answer before they draw at all. Nobody is at this
//! terminal to answer, so the terminal model does: every query found in
//! the output is answered from the screen as it stands once the bytes
//! before the query are drawn.

use std::borrow::Cow;
use vt100::Screen;

/// What was asked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Query {
    /// `CSI 6 n` (or `CSI ? 6 n`): where is the cursor.
    Cursor { private: bool },
    /// `CSI 5 n`: are you well.
    Status,
    /// `CSI c` / `CSI 0 c`: what are you.
    Primary,
    /// `CSI > c`: which version.
    Secondary,
    /// `CSI 18 t`: the text area in characters; `CSI 14 t` in pixels.
    Chars,
    Pixels,
    /// `CSI ? Ps $ p`: is this mode set.
    Mode(String),
    /// `OSC 10 ; ?`, `OSC 11 ; ?`, `OSC 12 ; ?`: a colour, and whether it
    /// ended with BEL.
    Colour(u8, bool),
}

impl Query {
    pub fn answer(&self, screen: &Screen) -> Vec<u8> {
        let (row, col) = screen.cursor_position();
        let (rows, cols) = screen.size();
        match self {
            Query::Cursor { private } => {
                format!("\x1b[{}{};{}R", if *private { "?" } else { "" }, row + 1, col + 1).into_bytes()
            }
            Query::Status => b"\x1b[0n".to_vec(),
            Query::Primary => b"\x1b[?62;22c".to_vec(),
            Query::Secondary => b"\x1b[>0;276;0c".to_vec(),
            Query::Chars => format!("\x1b[8;{rows};{cols}t").into_bytes(),
            Query::Pixels => format!("\x1b[4;{};{}t", rows as u32 * 16, cols as u32 * 8).into_bytes(),
            // 0: not recognised. A program falls back to what every
            // terminal does.
            Query::Mode(mode) => format!("\x1b[?{mode};0$y").into_bytes(),
            Query::Colour(which, bel) => {
                let colour = match which {
                    11 => "0000/0000/0000",
                    _ => "e5e5/e5e5/e5e5",
                };
                let end = if *bel { "\x07" } else { "\x1b\\" };
                format!("\x1b]{which};rgb:{colour}{end}").into_bytes()
            }
        }
    }
}

#[derive(Default)]
enum State {
    #[default]
    Ground,
    Esc,
    Csi(Vec<u8>),
    Osc(Vec<u8>),
    OscEsc(Vec<u8>),
}

/// Finds queries in output that arrives in pieces: a sequence split across
/// two reads is found in the second.
#[derive(Default)]
pub struct Scanner {
    state: State,
}

/// Longest sequence kept while looking for its end.
const LIMIT: usize = 64;

impl Scanner {
    /// The queries in `bytes`, each with the offset just past its last byte.
    pub fn scan(&mut self, bytes: &[u8]) -> Vec<(usize, Query)> {
        let mut found = Vec::new();
        self.visit(bytes, |end, _, query| found.push((end, query)));
        found
    }

    // Each complete query's end in this chunk and its full length (even
    // when its start was in the previous chunk).
    fn visit(&mut self, bytes: &[u8], mut found: impl FnMut(usize, usize, Query)) {
        for (i, &b) in bytes.iter().enumerate() {
            let state = std::mem::take(&mut self.state);
            self.state = match state {
                State::Ground => {
                    if b == 0x1b {
                        State::Esc
                    } else {
                        State::Ground
                    }
                }
                State::Esc => match b {
                    b'[' => State::Csi(Vec::new()),
                    b']' => State::Osc(Vec::new()),
                    0x1b => State::Esc,
                    _ => State::Ground,
                },
                State::Csi(mut seq) => {
                    if (0x40..=0x7e).contains(&b) {
                        if let Some(q) = csi(&seq, b) {
                            found(i + 1, seq.len() + 3, q);
                        }
                        State::Ground
                    } else if b == 0x1b {
                        State::Esc
                    } else if seq.len() < LIMIT {
                        seq.push(b);
                        State::Csi(seq)
                    } else {
                        State::Ground
                    }
                }
                State::Osc(mut seq) => match b {
                    0x07 => {
                        if let Some(q) = osc(&seq, true) { found(i + 1, seq.len() + 3, q); }
                        State::Ground
                    }
                    0x1b => State::OscEsc(seq),
                    _ if seq.len() < LIMIT => {
                        seq.push(b);
                        State::Osc(seq)
                    }
                    _ => State::Ground,
                },
                State::OscEsc(seq) => {
                    if b == b'\\' {
                        if let Some(q) = osc(&seq, false) { found(i + 1, seq.len() + 4, q); }
                        State::Ground
                    } else if b == b'[' {
                        State::Csi(Vec::new())
                    } else {
                        State::Ground
                    }
                }
            };
        }
    }
}

/// A physical terminal displaying the PTY must not send another answer to
/// requests Dispatch already answered. Hold only the unfinished escape sequence
/// between chunks. Other escape sequences pass through byte-for-byte.
#[derive(Default)]
pub struct DisplayFilter {
    scanner: Scanner,
    pending: Vec<u8>,
}

impl DisplayFilter {
    pub fn render<'a>(&mut self, bytes: &'a [u8]) -> Cow<'a, [u8]> {
        if self.pending.is_empty() && !bytes.contains(&0x1b) {
            return Cow::Borrowed(bytes);
        }
        let prior = self.pending.len();
        self.pending.extend_from_slice(bytes);
        let mut rendered = Vec::with_capacity(self.pending.len());
        let mut start = 0;
        self.scanner.visit(bytes, |end, len, _| {
            let end = prior + end;
            rendered.extend_from_slice(&self.pending[start..end - len]);
            start = end;
        });
        let held = match &self.scanner.state {
            State::Ground => 0,
            State::Esc => 1,
            State::Csi(seq) | State::Osc(seq) => seq.len() + 2,
            State::OscEsc(seq) => seq.len() + 3,
        };
        let end = self.pending.len() - held;
        rendered.extend_from_slice(&self.pending[start..end]);
        self.pending.drain(..end);
        Cow::Owned(rendered)
    }
}

fn csi(params: &[u8], last: u8) -> Option<Query> {
    let p = std::str::from_utf8(params).ok()?;
    Some(match (p, last) {
        ("6", b'n') => Query::Cursor { private: false },
        ("?6", b'n') => Query::Cursor { private: true },
        ("5", b'n') => Query::Status,
        ("" | "0", b'c') => Query::Primary,
        (">" | ">0", b'c') => Query::Secondary,
        ("18", b't') => Query::Chars,
        ("14", b't') => Query::Pixels,
        (p, b'p') => {
            let mode = p.strip_prefix('?')?.strip_suffix('$')?;
            if mode.is_empty() || !mode.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            Query::Mode(mode.to_owned())
        }
        _ => return None,
    })
}

fn osc(body: &[u8], bel: bool) -> Option<Query> {
    match body {
        b"10;?" => Some(Query::Colour(10, bel)),
        b"11;?" => Some(Query::Colour(11, bel)),
        b"12;?" => Some(Query::Colour(12, bel)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_queries_split_across_reads() {
        let mut s = Scanner::default();
        assert_eq!(s.scan(b"hello\x1b[6"), vec![]);
        assert_eq!(s.scan(b"nmore\x1b[c\x1b]11;?\x07"), vec![(1, Query::Cursor { private: false }), (8, Query::Primary), (15, Query::Colour(11, true))]);
        assert_eq!(s.scan(b"\x1b[?2026$p\x1b[31m\x1b[>c"), vec![(9, Query::Mode("2026".into())), (18, Query::Secondary)]);
        assert_eq!(s.scan(b"\x1b]10;?\x1b\\"), vec![(8, Query::Colour(10, false))]);
    }

    #[test]
    fn physical_display_omits_answered_queries_across_every_split() {
        let original = b"a\x1b[31m\x1b[6nb\x1b]10;?\x1b\\\x1b]11;?\x07c\x1b[9nd\x1b[0m";
        let expected = b"a\x1b[31mbc\x1b[9nd\x1b[0m";
        for width in 1..=original.len() {
            let mut filter = DisplayFilter::default();
            let mut rendered = Vec::new();
            for part in original.chunks(width) {
                rendered.extend_from_slice(&filter.render(part));
            }
            assert_eq!(rendered, expected);
        }
    }

    #[test]
    fn answers_the_cursor_from_the_screen() {
        let mut p = vt100::Parser::new(24, 80, 0);
        p.process(b"ab\r\ncd");
        assert_eq!(Query::Cursor { private: false }.answer(p.screen()), b"\x1b[2;3R");
        assert_eq!(Query::Chars.answer(p.screen()), b"\x1b[8;24;80t");
    }
}
