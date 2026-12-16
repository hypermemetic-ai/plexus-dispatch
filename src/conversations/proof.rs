//! A Locus signs only a small, domain-separated statement. It contains no
//! transcript, model settings, filenames, native handles or reusable authority.
//! Dispatch checks the signer against the issuer's current registration map.
use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as BASE64};
use ring::signature::{self, Ed25519KeyPair, KeyPair};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const DOMAIN: &str = "plexus.dispatch.assignment.v1";
const FRESH_MS: u64 = 300_000;

#[derive(Clone, Default)]
pub(crate) struct Access {
    key: Option<Arc<Ed25519KeyPair>>,
    admission: Option<Arc<Admission>>,
}

struct Admission {
    owner: String,
    host: String,
    generation: String,
    peers: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Statement {
    domain: String,
    owner: String,
    host: String,
    generation: String,
    issued: u64,
    pub conversation: String,
    pub sequence: u64,
    pub turn: String,
    destination: String,
    status: String,
}

pub(super) fn public_key(key: &Ed25519KeyPair) -> String {
    let mut id = String::from("key:");
    for b in key.public_key().as_ref() {
        use std::fmt::Write;
        write!(id, "{b:02x}").unwrap();
    }
    id
}

impl Dispatch {
    /// Locus supplies its existing registration key only on the hosting side.
    /// The activation exposes no generic signing or credential endpoint.
    pub fn with_conversation_key(&self, seed: [u8; 32]) -> Self {
        let mut service = self.clone();
        service.conversations.key = Ed25519KeyPair::from_seed_unchecked(&seed)
            .ok()
            .map(Arc::new);
        service
    }

    /// Bind one signed, live admission. A group or registration change starts
    /// a separate history namespace even on the same physical computer.
    pub fn with_conversation_scope(
        &self,
        group: &str,
        user: &str,
        host: &str,
        generation: &str,
        peers: BTreeMap<String, String>,
    ) -> Self {
        let mut service = self.clone();
        service.conversations.admission = Some(Arc::new(Admission {
            owner: digest(&(DOMAIN, "owner", group, user)),
            host: host.to_owned(),
            generation: digest(&(DOMAIN, "generation", generation)),
            peers,
        }));
        service
    }
}

impl Access {
    pub(super) fn scope(&self) -> String {
        match self.admission.as_deref() {
            None => String::from("local"),
            Some(a) => digest(&(DOMAIN, &a.owner, &a.host, &a.generation)),
        }
    }

    fn identity<'a>(&'a self, ledger: &'a Ledger) -> (&'a Ed25519KeyPair, String, String) {
        if let (Some(key), Some(a)) = (&self.key, &self.admission)
            && public_key(key) == a.host
        {
            return (key, a.owner.clone(), a.generation.clone());
        }
        // Unregistered standalone hosts and legacy mounts stay local only.
        (&ledger.local_key, self.scope(), "local".into())
    }

    pub(super) fn sign(
        &self,
        ledger: &Ledger,
        conversation: &str,
        sequence: u64,
        turn: &str,
        destination: &str,
        status: &str,
    ) -> Result<String> {
        let (key, owner, generation) = self.identity(ledger);
        let claim = Statement {
            domain: DOMAIN.into(),
            owner,
            host: public_key(key),
            generation,
            issued: now_ms(),
            conversation: conversation.into(),
            sequence,
            turn: turn.into(),
            destination: destination.into(),
            status: status.into(),
        };
        let data = serde_json::to_vec(&claim).map_err(|_| failed())?;
        Ok(format!(
            "{}.{}",
            BASE64.encode(&data),
            BASE64.encode(key.sign(&data).as_ref())
        ))
    }

    pub(super) fn read(&self, ledger: &Ledger, proof: &str) -> Result<Statement> {
        let invalid = || refused("Refresh the conversation on the previous computer");
        if proof.len() > 2048 {
            return Err(invalid());
        }
        let (body, signature) = proof.split_once('.').ok_or_else(invalid)?;
        let body = BASE64.decode(body).map_err(|_| invalid())?;
        let signature = BASE64.decode(signature).map_err(|_| invalid())?;
        let s: Statement = serde_json::from_slice(&body).map_err(|_| invalid())?;
        let (local, owner, generation) = self.identity(ledger);
        let source = if s.host == public_key(local) {
            if s.generation != generation {
                return Err(invalid());
            }
            local.public_key().as_ref().to_vec()
        } else {
            let a = self.admission.as_ref().ok_or_else(invalid)?;
            if generation == "local" || a.host == s.host {
                return Err(invalid());
            }
            let peer = a.peers.get(&s.host).ok_or_else(invalid)?;
            if digest(&(DOMAIN, "generation", peer)) != s.generation {
                return Err(invalid());
            }
            let key = s.host.strip_prefix("key:").ok_or_else(invalid)?;
            if key.len() != 64 || !key.is_ascii() {
                return Err(invalid());
            }
            (0..64)
                .step_by(2)
                .map(|i| u8::from_str_radix(&key[i..i + 2], 16))
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| invalid())?
        };
        signature::UnparsedPublicKey::new(&signature::ED25519, source)
            .verify(&body, &signature)
            .map_err(|_| invalid())?;
        let now = now_ms();
        if s.domain != DOMAIN
            || s.owner != owner
            || s.issued > now + 30_000
            || now.saturating_sub(s.issued) > FRESH_MS
            || !opaque(&s.conversation)
            || !opaque(&s.turn)
            || !opaque(&s.destination)
            || s.sequence >= i64::MAX as u64
            || rank(&s.status) == 0
        {
            return Err(invalid());
        }
        Ok(s)
    }

    pub(super) fn is_peer(&self, s: &Statement) -> bool {
        self.admission
            .as_ref()
            .is_some_and(|a| a.host != s.host && s.owner == a.owner)
    }
}

fn opaque(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|c| c.is_ascii_hexdigit())
}

fn rank(status: &str) -> u32 {
    match status {
        "root" => 1,
        "assigned" => 2,
        "uncertain" => 3,
        "accepted" => 4,
        "confirmed" => 5,
        "complete" | "failed" | "interrupted" => 6,
        _ => 0,
    }
}

impl Statement {
    pub(super) fn merge(&self, db: &Connection, scope: &str) -> Result<()> {
        // Only monotonically advancing receipts can update a copied assignment.
        // A replica has no nonce, prompt or executable entry in the turns table.
        let changed = db.execute(
            "INSERT INTO replicas(scope,conversation,sequence,turn,source,destination,status,stage)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
             ON CONFLICT(scope,turn) DO UPDATE SET
               status = CASE WHEN excluded.stage > stage THEN excluded.status ELSE status END,
               stage = max(stage,excluded.stage)
             WHERE conversation=excluded.conversation AND sequence=excluded.sequence
               AND source=excluded.source AND destination=excluded.destination
               AND (stage != excluded.stage OR status=excluded.status)",
            params![
                scope,
                self.conversation,
                self.sequence,
                self.turn,
                digest(&(&self.host, &self.generation)),
                self.destination,
                self.status,
                rank(&self.status)
            ],
        )?;
        if changed != 1 {
            return Err(refused("Conversation assignment conflict"));
        }
        Ok(())
    }
}
