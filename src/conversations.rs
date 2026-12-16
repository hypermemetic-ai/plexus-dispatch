//! A public conversation is a sequence of local execution records, linked
//! across registrations by signed assignments. Replicas store assignment
//! metadata only. They can neither display another host's history nor submit
//! input for it. One SQL transition precedes the first possible terminal I/O.
use crate::{
    Dispatch, DispatchError, Session,
    dispatch::{AgentInput, ThreadSummary, Turn, TurnPage},
    events::EventLog,
    now_ms,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};
use std::{hash::BuildHasher, path::Path, sync::Arc};

mod observe;
mod proof;
mod store;
pub(crate) use observe::{Pending, observe};
pub(crate) use proof::Access;
pub(crate) use store::Ledger;

type Result<T> = std::result::Result<T, DispatchError>;

fn failed() -> DispatchError {
    DispatchError::Failed("Conversation storage unavailable".into())
}

fn refused(reason: &str) -> DispatchError {
    DispatchError::Refused(reason.into())
}

fn missing() -> DispatchError {
    DispatchError::NotFound("Turn unavailable on this computer".into())
}

fn digest(value: &impl serde::Serialize) -> String {
    format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(value).expect("public identity"))
    )
}

fn project(cwd: &str) -> Option<String> {
    Path::new(cwd).file_name()?.to_str().map(prose)
}

/// Keep published prose only. Do not copy file addresses (including staged
/// images), tool traffic, authentication strings or native identities.
pub(crate) fn prose(value: &str) -> String {
    #[cfg(unix)]
    let value = crate::events::public_text(value);
    let mut out = String::new();
    for token in value.split_inclusive(char::is_whitespace) {
        let word = token.trim_start_matches(['"', '\'', '`', '[', '(', '<', '@']);
        if word.starts_with("file://")
            || word.starts_with("~/")
            || (word.starts_with('/') && word[1..].contains('/'))
            || word.contains(":\\")
            || word.contains("/.claude/")
            || word.contains("/.codex/")
        {
            out.push_str("[local file]");
            if let Some(c) = token.chars().last().filter(|c| c.is_whitespace()) {
                out.push(c);
            }
        } else {
            out.push_str(token);
        }
    }
    out
}

impl Dispatch {
    pub(crate) fn history_scope(&self) -> Option<String> {
        (self.history_enabled
            && self
                .may_read_history
                .as_ref()
                .map_or_else(|| (self.may_write)(), |read| read()))
        .then(|| self.conversations.scope())
    }

    pub(crate) fn can_access_owner(&self, owner: Option<&str>) -> bool {
        owner.is_none_or(|o| self.history_scope().as_deref() == Some(o))
    }

    pub(crate) fn check_session_access(&self, id: &str) -> Result<()> {
        let owner = self
            .registry
            .sessions
            .lock()
            .unwrap()
            .iter()
            .find(|h| h.id == id)
            .and_then(|s| s.owner.clone());
        if self.can_access_owner(owner.as_deref()) {
            Ok(())
        } else {
            Err(DispatchError::NotFound(id.into()))
        }
    }

    pub(crate) fn owner_scope(&self) -> Result<String> {
        self.history_scope()
            .ok_or_else(|| refused("Private history requires computer ownership"))
    }

    pub(crate) fn ledger(&self) -> Result<Arc<Ledger>> {
        self.registry
            .ledger
            .get_or_init(|| Ledger::open(self.registry.programs.conversations.as_deref()?))
            .clone()
            .ok_or_else(failed)
    }

    fn runtime(&self) -> String {
        format!(
            "{:016x}",
            self.registry.instance.hash_one("dispatch.input.v1")
        )
    }

    pub(crate) fn link_session(&self, session: &mut Session) {
        if session.agent.is_none() {
            return;
        }
        let Some(scope) = self.history_scope() else {
            return;
        };
        let Ok(ledger) = self.ledger() else { return };
        let Ok(linked) = store::linked(
            &ledger.db.lock().unwrap(),
            &scope,
            &session.id,
            session.started,
        ) else {
            return;
        };
        session.conversation =
            Some(linked.unwrap_or_else(|| ledger.root(&scope, &session.id, session.started)));
        if (self.may_write)() {
            session.destination = Some(ledger.destination(&scope, &session.id, session.started));
        }
    }

    fn ledger_if_authorized(&self) -> Result<Arc<Ledger>> {
        self.owner_scope()?;
        self.ledger()
    }

    pub(crate) fn thread_summaries(&self) -> Result<Vec<ThreadSummary>> {
        self.ledger_if_authorized()?
            .summaries(&self.conversations, self.sessions())
    }

    /// Commit the imported public transcript as one unit after the private
    /// launch has succeeded. Failed launches leave the index readable.
    pub(crate) fn continue_with_history(
        &self,
        ledger: &Ledger,
        record: &crate::saved::Saved,
        title: &str,
        updated: u64,
        transcript: Vec<(String, Option<String>)>,
        launch: impl FnOnce() -> Result<Session>,
    ) -> Result<Session> {
        let scope = self.owner_scope()?;
        let conversation = ledger.root(&scope, &record.id, record.started);
        let mut db = ledger.db.lock().unwrap();
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        store::save_title(&tx, &scope, &record.id, record.started, title)?;
        for (i, (prompt, reply)) in transcript.into_iter().enumerate() {
            let sequence = (i + 1) as u64;
            let turn = Turn {
                conversation: conversation.clone(),
                turn: digest(&("dispatch.import.v1", &conversation, sequence)),
                sequence,
                session: record.id.clone(),
                started: record.started,
                time: updated,
                agent: record.agent.clone(),
                project: project(&record.cwd),
                model: None,
                effort: None,
                status: if reply.is_some() {
                    "complete"
                } else {
                    "interrupted"
                }
                .into(),
                prompt,
                reply,
                from: 0,
                until: Some(0),
                proof: String::new(),
            };
            store::insert(&tx, &scope, &turn, None, "")?;
        }
        let mut session = launch()?;
        tx.commit()?;
        drop(db);
        self.link_session(&mut session);
        Ok(session)
    }

    pub(crate) fn turn_page(
        &self,
        conversation: &str,
        before: Option<u64>,
        limit: u32,
    ) -> Result<TurnPage> {
        let ledger = self.ledger_if_authorized()?;
        store::page(
            &ledger,
            &self.conversations,
            conversation,
            before,
            limit,
            &self.runtime(),
        )
    }

    pub(crate) fn lookup_turn(&self, id: &str) -> Result<Turn> {
        let scope = self.owner_scope()?;
        let ledger = self.ledger()?;
        let item = store::lookup(&ledger.db.lock().unwrap(), &scope, id, &self.runtime())?
            .ok_or_else(missing)?;
        ledger.sign(&self.conversations, item)
    }

    pub(crate) fn merge_turn(&self, proof: &str) -> Result<()> {
        let scope = self.owner_scope()?;
        let ledger = self.ledger()?;
        let statement = self.conversations.read(&ledger, proof)?;
        if !self.conversations.is_peer(&statement) {
            return Err(refused("Expected a registered peer"));
        }
        // A browser cannot plant conversations in an unrelated registry.
        let joined = self
            .sessions()
            .iter()
            .any(|s| s.conversation.as_ref() == Some(&statement.conversation));
        let db = ledger.db.lock().unwrap();
        if !joined && store::newest_local(&db, &scope, &statement.conversation)?.0 == 0 {
            return Err(missing());
        }
        self.require_write()?;
        self.owner_scope()?;
        statement.merge(&db, &scope)
    }

    fn target(&self, id: &str, started: u64) -> Result<(Session, Arc<EventLog>)> {
        self.require_session_write(id)?;
        let (session, log) = self
            .registry
            .sessions
            .lock()
            .unwrap()
            .iter()
            .find(|h| h.id == id && h.started == started && h.agent.is_some())
            .map(|h| (crate::describe(h), h.log.clone()))
            .ok_or_else(missing)?;
        if !session.alive {
            return Err(DispatchError::Ended(id.into()));
        }
        // The owner may have removed the project or provider since launch.
        self.registry
            .programs
            .folder(Path::new(&session.cwd))
            .map_err(|_| refused("The original project is unavailable"))?;
        if let Some(choice) = &session.choice {
            let fresh = self.public_catalog(&session.kind, Path::new(&session.cwd))?;
            if !fresh.models.iter().any(|m| {
                m.binding == choice.binding
                    && matches!(
                        m.availability,
                        crate::ModelAvailability::Ready | crate::ModelAvailability::Fixed
                    )
            }) {
                return Err(refused("The original model or provider is unavailable"));
            }
        }
        self.owner_scope()?;
        Ok((session, log))
    }

    /// An explicit assignment retains one owner-only manual handle even
    /// when ordinary agent launches have no restart policy. Never arm it.
    fn remember_conversation(&self, session: &Session, log: &EventLog, scope: &str) -> Result<()> {
        if self.registry.programs.directory.is_some()
            || log.checkpoint.get().is_some()
            || !matches!(session.agent.as_deref(), Some("codex" | "claude"))
        {
            return Ok(());
        }
        let (route, agent) = self
            .registry
            .sessions
            .lock()
            .unwrap()
            .iter()
            .find(|h| h.id == session.id && h.started == session.started)
            .and_then(|h| Some((h.route.clone(), h.agent?)))
            .ok_or_else(missing)?;
        let dir = self
            .registry
            .programs
            .conversations
            .as_ref()
            .ok_or_else(failed)?
            .join("continuations");
        crate::saved::ensure_directory(&dir).map_err(|_| failed())?;
        let record = crate::saved::Saved {
            id: session.id.clone(),
            started: session.started,
            kind: session.kind.clone(),
            cwd: session.cwd.clone(),
            agent: agent.name().to_owned(),
            options: session.options.clone(),
            route,
            choice: session.choice.clone(),
            native: String::new(),
            owner: Some(scope.into()),
            running: false,
            screen: Some(session.screen),
            native_profile: crate::history::profile_id(&self.registry.programs, agent),
        };
        let checkpoint = log
            .checkpoint
            .get_or_init(|| crate::saved::Checkpoint::new(dir, record, false));
        if let Some(native) = log.native.get() {
            checkpoint.remember(native).map_err(|_| failed())?;
        }
        checkpoint.launched(session.screen).map_err(|_| failed())
    }

    pub(crate) fn assign_turn(
        &self,
        id: &str,
        started: u64,
        conversation: Option<&str>,
        nonce: &str,
        previous: Option<&str>,
    ) -> Result<Turn> {
        let scope = self.owner_scope()?;
        let ledger = self.ledger()?;
        let destination = ledger.destination(&scope, id, started);
        if !nonce
            .strip_prefix(&destination)
            .and_then(|v| v.strip_prefix('.'))
            .is_some_and(crate::saved::valid)
        {
            return Err(refused("The send identity is for a different destination"));
        }
        let (session, log) = self.target(id, started)?;
        let from = log.cursor();
        let mut db = ledger.db.lock().unwrap();
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(existing) = store::lookup(&tx, &scope, nonce, &self.runtime())? {
            if existing.session != id
                || existing.started != started
                || conversation.is_some_and(|c| c != existing.conversation)
            {
                return Err(refused("This send was assigned already"));
            }
            return ledger.sign(&self.conversations, existing);
        }
        let linked = store::linked(&tx, &scope, id, started)?;
        let root = ledger.root(&scope, id, started);
        let conversation = conversation.or(linked.as_deref()).unwrap_or(&root);
        if linked.as_deref().is_some_and(|c| c != conversation) {
            return Err(refused("This session belongs to a different conversation"));
        }
        let prior = previous
            .map(|p| self.conversations.read(&ledger, p))
            .transpose()?;
        if let Some(s) = &prior {
            if s.conversation != conversation {
                return Err(refused("The conversation changed"));
            }
            if self.conversations.is_peer(s) {
                s.merge(&tx, &scope)?;
            }
        }
        let local = store::newest_local(&tx, &scope, conversation)?;
        let peer = store::newest_peer(&tx, &scope, conversation)?.unwrap_or_default();
        if linked.is_none() && conversation != root && prior.is_none() && local.0 == 0 {
            return Err(refused("Refresh the conversation before switching"));
        }
        if peer > local
            && prior
                .as_ref()
                .is_none_or(|s| (s.sequence, s.turn.as_str()) < (peer.0, peer.1.as_str()))
        {
            return Err(refused("Reconnect to the latest computer before sending"));
        }
        let time = now_ms();
        let sequence = local.0.max(peer.0).checked_add(1).ok_or_else(failed)?;
        let item = Turn {
            conversation: conversation.into(),
            turn: digest(&("dispatch.turn.v1", &scope, nonce)),
            session: id.into(),
            started,
            time,
            sequence,
            agent: session.agent.clone().ok_or_else(missing)?,
            project: project(&session.cwd),
            model: session.options.as_ref().and_then(|o| o.model.clone()),
            effort: session.options.as_ref().and_then(|o| o.effort.clone()),
            status: "assigned".into(),
            prompt: String::new(),
            reply: None,
            from,
            until: None,
            proof: String::new(),
        };
        self.require_write()?;
        self.owner_scope()?;
        if let Some(name) = &session.name {
            store::save_title(&tx, &scope, id, started, &log.public_prose(name))?;
        }
        self.remember_conversation(&session, &log, &scope)?;
        store::insert(&tx, &scope, &item, Some(nonce), &self.runtime())?;
        tx.commit()?;
        ledger.sign(&self.conversations, item)
    }

    pub(crate) fn claim_turn(&self, turn: &Turn, log: &EventLog, text: &str) -> Result<bool> {
        let scope = self.owner_scope()?;
        let ledger = self.ledger()?;
        let digest = digest(&text);
        let prompt = log.public_prose(text);
        // Install correlation atomically with respect to the source cursor.
        // No code acquires a log lock while holding the ledger connection.
        log.claim(|cursor| {
            let db = ledger.db.lock().unwrap();
            let claimed = db.execute(
                "UPDATE turns SET status='uncertain',digest=?1,prompt=?2,cursor=?3
                 WHERE scope=?4 AND turn=?5 AND session=?6 AND started=?7
                   AND status='assigned' AND instance=?8",
                params![
                    digest,
                    prompt,
                    cursor,
                    scope,
                    turn.turn,
                    turn.session,
                    turn.started,
                    self.runtime()
                ],
            )?;
            if claimed == 0 {
                verify_submission(&db, &scope, &turn.turn, &digest)?;
                return Ok(None);
            }
            Ok(Some(Pending::new(
                ledger.clone(),
                scope,
                turn.turn.clone(),
                text,
            )))
        })
    }

    pub(crate) async fn submit_turn(&self, id: &str, text: String) -> Result<Turn> {
        let scope = self.owner_scope()?;
        let ledger = self.ledger()?;
        let item = self.lookup_turn(id)?;
        if item.turn != id {
            return Err(missing());
        }
        if item.status != "assigned" {
            verify_submission(&ledger.db.lock().unwrap(), &scope, id, &digest(&text))?;
            self.owner_scope()?;
            return Ok(item);
        }
        self.target(&item.session, item.started)?;
        let submitted = digest(&text);
        let answer = self
            .send_input(item.session.clone(), AgentInput::Prompt(text), Some(&item))
            .await;
        self.owner_scope()?;
        if answer.is_ok() {
            // An echo can race the input acknowledgement. Never move a confirmed
            // or terminal state backwards. A crash before this write is uncertain.
            ledger.db.lock().unwrap().execute(
                "UPDATE turns SET status='accepted' WHERE scope=?1 AND turn=?2 AND status='uncertain' AND last IS NULL",
                params![scope, id],
            )?;
        }
        let result = self.lookup_turn(id)?;
        self.owner_scope()?;
        if let Err(error) = answer {
            if result.status == "assigned" {
                return Err(error);
            }
            verify_submission(&ledger.db.lock().unwrap(), &scope, id, &submitted)?;
        }
        Ok(result)
    }
}

fn verify_submission(db: &Connection, scope: &str, turn: &str, digest: &str) -> Result<()> {
    let accepted: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM turns WHERE scope=?1 AND turn=?2 AND digest=?3)",
        params![scope, turn, digest],
        |r| r.get(0),
    )?;
    if !accepted {
        return Err(refused(
            "This turn is stale or already contains a different message",
        ));
    }
    Ok(())
}
