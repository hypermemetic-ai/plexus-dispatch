//! Framed, screenless agents supplied by this computer's launch policy.
//! Every frame belongs to one random turn. A response also names the exact
//! request within that turn. No fallback to keystrokes or prompt text.
use std::collections::BTreeSet;
use std::io;
use std::sync::{Arc, Mutex};

use crate::dispatch::{AgentInput, AgentResponse as R};
use crate::events::{EventLog, Source, public_text};
use crate::terminal::{Spec, Terminal};
use serde_json::{Value, json};

pub(crate) fn headless(spec: Spec, log: Arc<EventLog>) -> io::Result<Box<dyn Terminal>> {
    let adapter = Arc::new(Adapter {
        log: log.clone(),
        turn: Mutex::new(None),
    });
    crate::claude::pipe::launch(spec, log, Some(adapter))
}

pub(crate) struct Adapter {
    log: Arc<EventLog>,
    turn: Mutex<Option<Turn>>,
}

struct Turn {
    id: String,
    seen: BTreeSet<String>,
    request: Option<Request>,
    interrupted: bool,
}

struct Request {
    id: String,
    reference: String,
    approval: bool,
    sent: bool,
}

fn token(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| {
        !s.is_empty()
            && s.len() <= 80
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    })
}

impl Adapter {
    pub(crate) fn send(
        &self,
        action: AgentInput,
        enqueue: impl FnOnce(Value) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut active = self.turn.lock().unwrap();
        match action {
            AgentInput::Prompt(text) => {
                if active.is_some() {
                    return Err(io::Error::other("agent is still responding"));
                }
                let id = crate::session_id()?;
                enqueue(json!({"type":"prompt","turn":id,"text":text}))?;
                let source = Source::turn(&id);
                *active = Some(Turn {
                    id,
                    seen: BTreeSet::new(),
                    request: None,
                    interrupted: false,
                });
                source.emit(
                    &self.log,
                    R::TurnStarted {
                        origin: "prompt".into(),
                    },
                );
                source.emit(
                    &self.log,
                    R::UserMessage {
                        text: public_text(&text),
                        by: None,
                    },
                );
            }
            AgentInput::Interrupt => {
                let t = active
                    .as_mut()
                    .filter(|t| !t.interrupted)
                    .ok_or(io::ErrorKind::InvalidInput)?;
                enqueue(json!({"type":"interrupt","turn":t.id}))?;
                t.interrupted = true;
                self.expire(t);
            }
        }
        Ok(())
    }

    pub(crate) fn answer(
        &self,
        request: &str,
        decision: &str,
        enqueue: impl FnOnce(Value) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut active = self.turn.lock().unwrap();
        let t = active
            .as_mut()
            .filter(|t| !t.interrupted)
            .ok_or(io::ErrorKind::InvalidInput)?;
        let r = t
            .request
            .as_mut()
            .filter(|r| !r.sent && r.reference == request)
            .ok_or(io::ErrorKind::InvalidInput)?;
        if r.approval && !matches!(decision, "approve" | "decline") {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        enqueue(json!({"type":"answer","turn":t.id,"id":r.id,"decision":decision}))?;
        r.sent = true;
        Ok(())
    }

    // The request may have expired between enqueueing and reaching stdin.
    pub(crate) fn current(&self, frame: &Value) -> bool {
        self.turn.lock().unwrap().as_ref().is_some_and(|t| {
            frame["turn"] == t.id
                && (frame["type"] != "answer"
                    || t.request
                        .as_ref()
                        .is_some_and(|r| r.sent && frame["id"] == r.id))
        })
    }

    fn expire(&self, t: &mut Turn) {
        if let Some(r) = t.request.take() {
            Source::turn(&t.id)
                .item(&r.reference)
                .emit(&self.log, R::InputOutcomeUnknown { id: r.reference });
        }
    }

    pub(crate) fn close(&self) {
        if let Some(mut t) = self.turn.lock().unwrap().take() {
            self.expire(&mut t);
            self.log.gap("Adapter disconnected during a turn", None);
        }
    }

    pub(crate) fn stream(&self, frame: &Value) {
        let mut active = self.turn.lock().unwrap();
        let Some(t) = active.as_mut().filter(|t| frame["turn"] == t.id) else {
            return;
        };
        let mut source = Source::turn(&t.id);
        source.item = token(&frame["item"]).map(str::to_owned);
        let emit = |response| source.emit(&self.log, response);
        let bad = || self.log.gap("Unexpected adapter event", Some(1));
        let Some(kind) = token(&frame["type"]) else {
            return bad();
        };
        match kind {
            "message" | "text.delta" => {
                let Some(text) = frame["text"].as_str().map(public_text) else {
                    return bad();
                };
                emit(if kind == "message" {
                    R::Message { text }
                } else {
                    R::TextDelta { text }
                });
            }
            "input.requested" => {
                let Some(id) = token(&frame["id"]) else {
                    return bad();
                };
                let Some(description) = frame["description"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty() && s.len() <= 8192)
                else {
                    return bad();
                };
                let approval = match frame["kind"].as_str() {
                    Some("approval") => true,
                    Some("input") => false,
                    _ => return bad(),
                };
                if t.interrupted
                    || t.request.is_some()
                    || t.seen.len() >= 256
                    || !t.seen.insert(id.into())
                {
                    return bad();
                }
                let reference = format!("{}:{id}", t.id);
                t.request = Some(Request {
                    id: id.into(),
                    reference: reference.clone(),
                    approval,
                    sent: false,
                });
                source.item(&reference).emit(
                    &self.log,
                    R::InputRequested {
                        id: reference,
                        kind: if approval {
                            "chat.approval"
                        } else {
                            "chat.input"
                        }
                        .into(),
                        description: Some(public_text(description)),
                    },
                );
            }
            "input.resolved" => {
                if !t.request.as_ref().is_some_and(|r| frame["id"] == r.id) {
                    return;
                }
                let r = t.request.take().unwrap();
                let outcome = match frame["outcome"].as_str() {
                    Some(outcome @ ("approved" | "declined" | "answered" | "cancelled")) => outcome,
                    _ => "resolved",
                };
                source.item(&r.reference).emit(
                    &self.log,
                    R::InputResolved {
                        id: r.reference,
                        outcome: outcome.into(),
                        by: None,
                    },
                );
            }
            "turn.terminal" => {
                let status = match frame["status"].as_str() {
                    Some(s @ ("completed" | "failed" | "interrupted")) => s,
                    _ => return bad(),
                };
                self.expire(t);
                let detail = frame["detail"].as_str().map(public_text);
                source.terminal(&self.log, status, &json!({"detail":detail}));
                *active = None;
            }
            // Unknown events must opt into a public payload. Neither a
            // method name nor the content can grant a capability to the page.
            _ => {
                if let Some(data) = frame.get("public") {
                    source.native(&self.log, &format!("jsonl.{kind}"), data);
                }
            }
        }
    }
}
