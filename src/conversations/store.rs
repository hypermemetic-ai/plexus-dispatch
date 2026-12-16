use super::*;
use ring::{
    rand::{SecureRandom, SystemRandom},
    signature::Ed25519KeyPair,
};
use rusqlite::{OpenFlags, Row};
use std::{fs, path::Path, sync::Mutex};

pub(crate) struct Ledger {
    pub(super) db: Mutex<Connection>,
    pub(super) local_key: Ed25519KeyPair,
}

impl From<rusqlite::Error> for DispatchError {
    fn from(_: rusqlite::Error) -> Self {
        failed()
    }
}

impl Ledger {
    pub(super) fn open(root: &Path) -> Option<Arc<Self>> {
        let mut dir = fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut dir, 0o700);
        match dir.create(root) {
            Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return None,
            _ => {}
        }
        let meta = fs::symlink_metadata(root).ok()?;
        if !meta.is_dir() {
            return None;
        }
        let path = root.join("history.db");
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
            // SAFETY: geteuid has no preconditions.
            let uid = unsafe { libc::geteuid() };
            if meta.uid() != uid || meta.mode() & 0o077 != 0 {
                return None;
            }
            let f = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(&path)
                .ok()?;
            let m = f.metadata().ok()?;
            if m.uid() != uid || m.mode() & 0o077 != 0 || !m.is_file() || m.nlink() != 1 {
                return None;
            }
        }
        let db = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .ok()?;
        db.busy_timeout(std::time::Duration::from_secs(2)).ok()?;
        db.execute_batch(
            "PRAGMA synchronous=FULL;
             PRAGMA trusted_schema=OFF;
             CREATE TABLE IF NOT EXISTS local(id INTEGER PRIMARY KEY, seed BLOB NOT NULL);
             CREATE TABLE IF NOT EXISTS turns(
               scope TEXT NOT NULL, conversation TEXT NOT NULL, turn TEXT NOT NULL,
               sequence INTEGER NOT NULL, session TEXT NOT NULL, started INTEGER NOT NULL,
               time INTEGER NOT NULL, agent TEXT NOT NULL, project TEXT, model TEXT, effort TEXT,
               status TEXT NOT NULL, prompt TEXT NOT NULL, reply TEXT, cursor INTEGER NOT NULL,
               last INTEGER, nonce TEXT, digest TEXT, instance TEXT NOT NULL,
               PRIMARY KEY(scope, turn), UNIQUE(scope,nonce), UNIQUE(scope,conversation,sequence)
             );
             CREATE INDEX IF NOT EXISTS contributions ON turns(scope,session,started,sequence);
             CREATE TABLE IF NOT EXISTS titles(
               scope TEXT NOT NULL, session TEXT NOT NULL, started INTEGER NOT NULL,
               title TEXT NOT NULL, PRIMARY KEY(scope,session,started)
             );
             CREATE TABLE IF NOT EXISTS replicas(
               scope TEXT NOT NULL, conversation TEXT NOT NULL, sequence INTEGER NOT NULL,
               turn TEXT NOT NULL, source TEXT NOT NULL, destination TEXT NOT NULL,
               status TEXT NOT NULL, stage INTEGER NOT NULL,
               PRIMARY KEY(scope,turn)
             );
             CREATE INDEX IF NOT EXISTS peer_order ON replicas(scope,conversation,sequence);",
        )
        .ok()?;
        let mut seed = [0u8; 32];
        SystemRandom::new().fill(&mut seed).ok()?;
        db.execute(
            "INSERT OR IGNORE INTO local VALUES(1,?1)",
            [seed.as_slice()],
        )
        .ok()?;
        let seed: Vec<u8> = db
            .query_row("SELECT seed FROM local WHERE id=1", [], |r| r.get(0))
            .ok()?;
        let local_key = Ed25519KeyPair::from_seed_unchecked(&seed).ok()?;
        Some(Arc::new(Self {
            db: Mutex::new(db),
            local_key,
        }))
    }

    pub(super) fn destination(&self, scope: &str, session: &str, started: u64) -> String {
        digest(&(
            "dispatch.destination.v1",
            proof::public_key(&self.local_key),
            scope,
            session,
            started,
        ))
    }

    pub(super) fn root(&self, scope: &str, session: &str, started: u64) -> String {
        digest(&(
            "dispatch.conversation.v1",
            self.destination(scope, session, started),
        ))
    }

    pub(super) fn sign(&self, access: &Access, mut turn: Turn) -> Result<Turn> {
        let destination = self.destination(&access.scope(), &turn.session, turn.started);
        turn.proof = access.sign(
            self,
            &turn.conversation,
            turn.sequence,
            &turn.turn,
            &destination,
            &turn.status,
        )?;
        Ok(turn)
    }

    pub(super) fn summaries(
        &self,
        access: &Access,
        sessions: Vec<Session>,
    ) -> Result<Vec<ThreadSummary>> {
        let scope = access.scope();
        let db = self.db.lock().unwrap();
        // Preserve local history even if the original process no longer has
        // a resume handle. Select only a local session's first and last turn.
        let mut query = db.prepare(
            "SELECT t.conversation,t.session,t.started,t.agent,t.project,t.time,t.sequence,t.turn,t.status,
               COALESCE((SELECT title FROM titles s WHERE s.scope=t.scope AND s.session=t.session
                 AND s.started=t.started),
                 (SELECT prompt FROM turns p WHERE p.scope=t.scope AND p.session=t.session
                  AND p.started=t.started AND prompt!='' ORDER BY sequence LIMIT 1))
             FROM turns t JOIN
              (SELECT session,started,MAX(sequence) AS seq FROM turns WHERE scope=?1 GROUP BY session,started) l
             ON t.scope=?1 AND t.session=l.session AND t.started=l.started AND t.sequence=l.seq"
        )?;
        let mut rows = query.query([&scope])?;
        let mut summaries = Vec::new();
        let mut known = std::collections::HashSet::new();
        while let Some(row) = rows.next()? {
            let conversation: String = row.get(0)?;
            let session: String = row.get(1)?;
            let started: u64 = row.get(2)?;
            let agent: String = row.get(3)?;
            let sequence = row.get(6)?;
            let token: String = row.get(7)?;
            let status: String = row.get(8)?;
            let prompt: Option<String> = row.get(9)?;
            let title = title(prompt.as_deref(), &agent);
            let proof = access.sign(
                self,
                &conversation,
                sequence,
                &token,
                &self.destination(&scope, &session, started),
                &status,
            )?;
            let peer = newest_peer(&db, &scope, &conversation)?;
            let other = newest_local(&db, &scope, &conversation)?;
            let current = (sequence, token) >= other.max(peer.clone().unwrap_or_default());
            known.insert((session.clone(), started));
            summaries.push(ThreadSummary {
                conversation,
                session,
                started,
                title,
                updated: row.get(5)?,
                agent,
                project: row.get(4)?,
                sequence,
                current,
                proof,
                shared: peer.is_some(),
            });
        }
        for session in sessions {
            let Some(agent) = &session.agent else {
                continue;
            };
            if known.contains(&(session.id.clone(), session.started)) {
                continue;
            }
            let conversation = self.root(&scope, &session.id, session.started);
            let peer = newest_peer(&db, &scope, &conversation)?;
            let current = peer.is_none() && newest_local(&db, &scope, &conversation)?.0 == 0;
            let destination = self.destination(&scope, &session.id, session.started);
            let proof = access.sign(self, &conversation, 0, &conversation, &destination, "root")?;
            summaries.push(ThreadSummary {
                conversation,
                title: title(session.name.as_deref(), agent),
                updated: session.started,
                started: session.started,
                session: session.id,
                agent: agent.clone(),
                project: project(&session.cwd),
                sequence: 0,
                current,
                shared: peer.is_some(),
                proof,
            });
        }
        summaries.sort_by_key(|s| std::cmp::Reverse(s.updated));
        Ok(summaries)
    }
}

pub(super) fn save_title(
    db: &Connection,
    scope: &str,
    session: &str,
    started: u64,
    label: &str,
) -> Result<()> {
    db.execute(
        "INSERT OR IGNORE INTO titles(scope,session,started,title) VALUES(?1,?2,?3,?4)",
        params![scope, session, started, title(Some(label), "Agent")],
    )?;
    Ok(())
}

fn title(text: Option<&str>, agent: &str) -> String {
    text.filter(|s| !s.trim().is_empty())
        .map(|s| {
            prose(s)
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .chars()
                .take(110)
                .collect()
        })
        .unwrap_or_else(|| format!("{agent} conversation"))
}

pub(super) fn linked(
    db: &Connection,
    scope: &str,
    session: &str,
    started: u64,
) -> Result<Option<String>> {
    Ok(db
        .query_row(
            "SELECT conversation FROM turns WHERE scope=?1 AND session=?2 AND started=?3 LIMIT 1",
            params![scope, session, started],
            |r| r.get(0),
        )
        .optional()?)
}

pub(super) fn newest_local(
    db: &Connection,
    scope: &str,
    conversation: &str,
) -> Result<(u64, String)> {
    Ok(db
        .query_row(
            "SELECT sequence,turn FROM turns WHERE scope=?1 AND conversation=?2
        ORDER BY sequence DESC LIMIT 1",
            params![scope, conversation],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .unwrap_or_default())
}

pub(super) fn newest_peer(
    db: &Connection,
    scope: &str,
    conversation: &str,
) -> Result<Option<(u64, String)>> {
    Ok(db
        .query_row(
            "SELECT sequence,turn FROM replicas WHERE scope=?1 AND conversation=?2
        ORDER BY sequence DESC,turn DESC LIMIT 1",
            params![scope, conversation],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?)
}

pub(super) fn insert(
    db: &Connection,
    scope: &str,
    t: &Turn,
    nonce: Option<&str>,
    instance: &str,
) -> Result<()> {
    db.execute(
        "INSERT INTO turns(scope,conversation,turn,sequence,session,started,time,agent,project,
        model,effort,status,prompt,reply,cursor,last,nonce,instance) VALUES(
        ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18)",
        params![
            scope,
            t.conversation,
            t.turn,
            t.sequence,
            t.session,
            t.started,
            t.time,
            t.agent,
            t.project,
            t.model,
            t.effort,
            t.status,
            t.prompt,
            t.reply,
            t.from,
            t.until,
            nonce,
            instance
        ],
    )?;
    Ok(())
}

fn turn(row: &Row<'_>, runtime: &str) -> rusqlite::Result<Turn> {
    // A resumed session keeps its public identity but its live event cursor
    // starts over. Old offsets must not select items from a later process.
    let live = row.get::<_, String>("instance")? == runtime;
    Ok(Turn {
        conversation: row.get("conversation")?,
        turn: row.get("turn")?,
        sequence: row.get("sequence")?,
        session: row.get("session")?,
        started: row.get("started")?,
        time: row.get("time")?,
        agent: row.get("agent")?,
        project: row.get("project")?,
        model: row.get("model")?,
        effort: row.get("effort")?,
        status: row.get("status")?,
        prompt: row.get("prompt")?,
        reply: row.get("reply")?,
        from: if live { row.get("cursor")? } else { 0 },
        until: if live { row.get("last")? } else { Some(0) },
        proof: String::new(),
    })
}

pub(super) fn lookup(
    db: &Connection,
    scope: &str,
    id: &str,
    runtime: &str,
) -> Result<Option<Turn>> {
    Ok(db
        .query_row(
            "SELECT * FROM turns WHERE scope=?1 AND (turn=?2 OR nonce=?2)",
            params![scope, id],
            |row| turn(row, runtime),
        )
        .optional()?)
}

pub(super) fn page(
    ledger: &Ledger,
    access: &Access,
    conversation: &str,
    before: Option<u64>,
    limit: u32,
    runtime: &str,
) -> Result<TurnPage> {
    let db = ledger.db.lock().unwrap();
    let max = limit.clamp(1, 30) as usize;
    let mut query = db.prepare(
        "SELECT * FROM turns WHERE scope=?1 AND conversation=?2
        AND (?3 IS NULL OR sequence<?3) ORDER BY sequence DESC LIMIT ?4",
    )?;
    let rows = query.query_map(
        params![access.scope(), conversation, before, max + 1],
        |row| turn(row, runtime),
    )?;
    let mut turns: Vec<Turn> = Vec::new();
    let mut bytes = 0;
    let mut previous = None;
    for row in rows {
        let item = row?;
        bytes += item.prompt.len() + item.reply.as_ref().map_or(0, String::len);
        if turns.len() == max || (!turns.is_empty() && bytes > 384 * 1024) {
            previous = turns.last().map(|t| t.sequence);
            break;
        }
        turns.push(ledger.sign(access, item)?);
    }
    turns.reverse();
    Ok(TurnPage { turns, previous })
}
