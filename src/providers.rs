//! The embedding computer supplies profile decisions for its authenticated
//! connection. These callbacks and their arguments are outside the RPC surface.
use crate::dispatch::{ChatCatalog, LaunchOptions, ModelChoice};
use crate::programs::{Agent, AgentProgram};
use crate::saved::Saved;
use crate::{Dispatch, DispatchError, ModelAvailability, ProviderAccess};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::hash::BuildHasher;
use std::sync::Arc;

const CHOICE_LIFETIME_MS: u64 = 5 * 60 * 1000;

#[derive(Clone, Debug)]
pub struct ProviderRequest {
    pub kind: String,
    pub harness: String,
    pub cwd: String,
    pub provider: String,
    pub profile: String,
    pub model: String,
    pub access: ProviderAccess,
}

pub struct ProviderStatus {
    pub availability: ModelAvailability,
    /// Identify the authorized group and use grant as well as the profile
    /// generation. Use an opaque identifier independent of the credential.
    /// Change it on registration, configuration, policy or account changes.
    pub revision: String,
}

#[derive(Clone, Copy, Debug)]
pub enum ProviderError {
    Refused,
    Timeout,
    Unavailable,
}

impl From<ProviderError> for DispatchError {
    fn from(value: ProviderError) -> Self {
        match value {
            ProviderError::Refused => Self::Refused("provider access denied".into()),
            ProviderError::Timeout => Self::DiscoveryTimeout("provider check timed out".into()),
            ProviderError::Unavailable => Self::Discovery("provider check unavailable".into()),
        }
    }
}

type Hook<T> = Arc<dyn Fn(&ProviderRequest) -> Result<T, ProviderError> + Send + Sync>;
#[derive(Clone, Default)]
pub(crate) struct Providers {
    access: Option<Hook<ProviderStatus>>,
    env: Option<Hook<BTreeMap<String, String>>>,
}

impl Dispatch {
    /// Bind a read-only status check to this mount. Return a fresh decision
    /// for this exact caller, project, provider, profile, harness and model.
    pub fn with_provider_access(
        &self,
        check: impl Fn(&ProviderRequest) -> Result<ProviderStatus, ProviderError> + Send + Sync + 'static,
    ) -> Self {
        let mut mount = self.clone();
        mount.providers.access = Some(Arc::new(check));
        mount
    }

    /// Bind a separate local credential resolver. Only launch calls this.
    /// The host must re-check authorization before returning a binding.
    pub fn with_provider_env(
        &self,
        resolve: impl Fn(&ProviderRequest) -> Result<BTreeMap<String, String>, ProviderError> + Send + Sync + 'static,
    ) -> Self {
        let mut mount = self.clone();
        mount.providers.env = Some(Arc::new(resolve));
        mount
    }
}

impl Agent {
    pub(crate) fn provider(self) -> &'static str {
        match self {
            Self::Codex => "openai",
            Self::Claude => "anthropic",
            Self::Jsonl => "local",
        }
    }
}

impl ModelChoice {
    pub(crate) fn hint(agent: Agent, source: &str, id: String, label: String, efforts: Vec<String>) -> Self {
        Self {
            id,
            label,
            efforts,
            source: source.into(),
            provider: agent.provider().into(),
            profile: None,
            access: ProviderAccess::SignIn,
            availability: ModelAvailability::Unverified,
            reason: None,
            binding: String::new(),
            selection: String::new(),
        }
    }
}

/// The host must authorize each subsequent use under the same policy revision.
/// No credential or account material is kept on the session.
#[derive(Clone)]
pub(crate) struct Grant {
    request: ProviderRequest,
    revision: String,
}

#[derive(Default)]
pub(crate) struct Approval {
    pub args: Vec<String>,
    pub grant: Option<Grant>,
    pub route: Option<String>,
    pub choice: Option<ModelChoice>,
}

fn stale() -> DispatchError {
    DispatchError::Refused("model selection changed or expired; refresh the catalog".into())
}

impl Providers {
    fn status(&self, request: &ProviderRequest) -> Result<ProviderStatus, DispatchError> {
        let check = self.access.as_ref().ok_or(ProviderError::Refused)?;
        let status = check(request)?;
        if status.availability == ModelAvailability::Fixed
            || (status.availability == ModelAvailability::Ready
                && (status.revision.is_empty() || status.revision.len() > 256))
        {
            return Err(ProviderError::Unavailable.into());
        }
        Ok(status)
    }

    pub(crate) fn check(&self, grant: Option<&Grant>) -> Result<(), DispatchError> {
        if let Some(grant) = grant {
            if matches!(grant.request.access, ProviderAccess::PortableKey | ProviderAccess::Delegated)
                && self.env.is_none()
            {
                return Err(ProviderError::Refused.into());
            }
            let status = self.status(&grant.request)?;
            if status.availability != ModelAvailability::Ready || status.revision != grant.revision {
                return Err(stale());
            }
        }
        Ok(())
    }

    /// Resolve exactly one authorized profile. The status hook does not
    /// carry credential material, even on launch. Never merge two accounts.
    fn bind(&self, grant: &Grant, env: &mut BTreeMap<String, String>) -> Result<(), DispatchError> {
        let request = &grant.request;
        env.retain(|key, _| !crate::events::credential(key));
        if matches!(request.access, ProviderAccess::PortableKey | ProviderAccess::Delegated) {
            let resolve = self.env.as_ref().ok_or(ProviderError::Refused)?;
            let bindings = resolve(request)?;
            let valid = bindings.len() == 1
                && bindings.iter().all(|(name, value)| {
                    let allowed = match request.harness.as_str() {
                        "codex" => matches!(name.as_str(), "OPENAI_API_KEY" | "CODEX_API_KEY"),
                        "claude" => matches!(name.as_str(), "ANTHROPIC_API_KEY" | "ANTHROPIC_AUTH_TOKEN"),
                        "jsonl" => name == "DISPATCH_PROVIDER_TOKEN",
                        _ => false,
                    };
                    allowed
                        && !value.trim().is_empty()
                        && value.len() <= 16384
                        && !value.chars().any(char::is_control)
                });
            if !valid {
                return Err(DispatchError::Refused("provider binding is unavailable for this harness".into()));
            }
            env.extend(bindings);
        }
        self.check(Some(grant))
    }

    fn classify(
        &self,
        kind: &str,
        cwd: &str,
        p: &AgentProgram,
        choice: &mut ModelChoice,
    ) -> Result<Option<Grant>, DispatchError> {
        use ModelAvailability::*;
        use ProviderAccess::*;
        let fixed = choice.availability == Fixed;
        let mut grant = None;
        choice.availability = match (choice.access, &choice.profile) {
            (Unsupported, _) => Incompatible,
            (SignIn, _) if choice.provider != p.agent.provider() => SignInRequired,
            (_, Some(profile)) if self.access.is_some() => {
                let request = ProviderRequest {
                    kind: kind.into(),
                    cwd: cwd.into(),
                    harness: p.agent.name().into(),
                    provider: choice.provider.clone(),
                    profile: profile.clone(),
                    model: choice.id.clone(),
                    access: choice.access,
                };
                let status = self.status(&request)?;
                if status.availability == Ready {
                    if matches!(choice.access, PortableKey | Delegated) && self.env.is_none() {
                        SignInRequired
                    } else {
                        grant = Some(Grant { request, revision: status.revision });
                        if fixed { Fixed } else { Ready }
                    }
                } else {
                    status.availability
                }
            }
            (_, Some(_)) | (PortableKey | Delegated, None) => SignInRequired,
            (_, None) if fixed => Fixed,
            (Local, None) if choice.source == "configured" => Ready,
            _ => Unverified,
        };
        choice.reason = match choice.availability {
            Ready => None,
            Fixed => Some("The computer fixes this model.".into()),
            SignInRequired => Some("Authorize a separate connection on this computer for this harness.".into()),
            Incompatible => Some("This provider cannot run through this harness on this computer.".into()),
            Unverified => Some("This computer has not verified access to this model.".into()),
        };
        Ok(grant)
    }
}

impl AgentProgram {
    pub(crate) fn requires_model(&self) -> bool {
        self.profile.is_some()
            || matches!(self.access, Some(ProviderAccess::PortableKey | ProviderAccess::Delegated))
    }
}

// Public identity intentionally excludes argv, model aliases, environment,
// credential values, expiry and the selection's per-process salt. The host
// revision identifies the access scope and changes on rotation or revocation.
fn public_binding(
    kind: &str,
    cwd: &str,
    program: &AgentProgram,
    choice: &ModelChoice,
    grant: Option<&Grant>,
) -> Result<String, DispatchError> {
    let scope = (
        "dispatch.model-binding.v1",
        kind,
        cwd,
        program.agent.name(),
        (program.screen, program.plan, program.attachments, program.requires_model(), &program.efforts),
        (
            &choice.provider,
            &choice.profile,
            choice.access,
            &choice.id,
            &choice.efforts,
            choice.availability,
            &choice.source,
        ),
        grant.map(|g| g.revision.as_str()),
    );
    let encoded = serde_json::to_vec(&scope).map_err(|_| ProviderError::Unavailable)?;
    Ok(format!("{:x}", Sha256::digest(encoded)))
}

impl Dispatch {
    /// A writer without this profile must leave the pending restart for
    /// the right account. Launch still revalidates the exact saved route.
    pub(crate) fn has_resume_profile(&self, saved: &Saved) -> bool {
        let Some(mut choice) = saved.choice.clone() else { return false };
        let Ok(program) = self.registry.programs.structured(&saved.kind) else { return false };
        self.providers.classify(&saved.kind, &saved.cwd, program, &mut choice)
            .is_ok_and(|grant| grant.is_some())
    }

    /// Watch-only and differently authorized mounts can still see history
    /// under the terminal-read policy. Keep the profile identity scoped.
    pub(crate) fn can_read_choice(&self, kind: &str, cwd: &str, original: &ModelChoice) -> bool {
        if !(self.may_write)() {
            return false;
        }
        let Ok(program) = self.registry.programs.structured(kind) else { return false };
        let mut current = original.clone();
        let Ok(grant) = self.providers.classify(kind, cwd, program, &mut current) else { return false };
        public_binding(kind, cwd, program, &current, grant.as_ref()).is_ok_and(|id| id == original.binding)
    }

    /// Bind the selection to one live host and a short issuance window.
    /// A separate fingerprint lets a machine-owned resume handle identify
    /// its original route after restart without persisting private settings.
    fn resolve_choice(
        &self,
        kind: &str,
        cwd: &str,
        program: &AgentProgram,
        choice: &mut ModelChoice,
        index: usize,
        issued: u64,
    ) -> Result<Approval, DispatchError> {
        let grant = self.providers.classify(kind, cwd, program, choice)?;
        let argument = program.models.as_ref().and_then(|ms| ms.get(index)).and_then(|m| m.argument.as_deref());
        choice.binding = public_binding(kind, cwd, program, choice, grant.as_ref())?;
        let mut private = Sha256::new();
        private.update(b"dispatch.launch.v1");
        private.update(choice.binding.as_bytes());
        private.update((program.argv.len() as u64).to_le_bytes());
        for arg in program.argv.iter().map(String::as_str).chain(argument) {
            private.update((arg.len() as u64).to_le_bytes());
            private.update(arg.as_bytes());
        }
        let route = format!("{:x}", private.finalize());
        let scope = self.registry.instance.hash_one(&route);
        let digest = Sha256::digest(format!("{scope}:{issued}:{index}:{route}"));
        choice.selection = format!("{issued}.{index}.{digest:x}");
        Ok(Approval { grant, route: Some(route), ..Approval::default() })
    }

    pub(crate) fn public_catalog(&self, kind: &str, cwd: &std::path::Path) -> Result<ChatCatalog, DispatchError> {
        let programs = &self.registry.programs;
        let (mut catalog, canonical) = programs.catalog(kind, cwd)?;
        let program = programs.structured(kind)?;
        let issued = crate::now_ms();
        for (index, choice) in catalog.models.iter_mut().enumerate() {
            self.resolve_choice(kind, &canonical, program, choice, index, issued)?;
        }
        Ok(catalog)
    }

    pub(crate) fn approve(
        &self,
        kind: &str,
        cwd: &str,
        options: &mut Option<LaunchOptions>,
        saved: Option<&Saved>,
        env: &mut BTreeMap<String, String>,
    ) -> Result<Approval, DispatchError> {
        let mut approved = Approval::default();
        let programs = &self.registry.programs;
        if programs.structured(kind).is_ok_and(|p| matches!(p.agent, Agent::Jsonl)) {
            // A machine can share its launch environment across programs.
            // Give this adapter only an explicitly approved route binding.
            env.retain(|key, _| !crate::events::credential(key));
        }
        if options.as_ref().is_none_or(|o| o.model.is_none())
            && programs.structured(kind).is_ok_and(AgentProgram::requires_model)
        {
            return Err(DispatchError::Refused("this program requires a provider selection".into()));
        }
        let Some(options) = options else { return Ok(approved) };
        let program = programs.structured(kind)?;
        let mut catalog = program.choices(programs)?;
        let index = match (&options.model, &options.selection) {
            (None, None) => None,
            (Some(id), Some(selection)) if selection.len() < 100 => {
                let mut parts = selection.split('.');
                let issued: u64 = parts.next().and_then(|s| s.parse().ok()).ok_or_else(stale)?;
                let index: usize = parts.next().and_then(|s| s.parse().ok()).ok_or_else(stale)?;
                let choice = catalog.models.get_mut(index).filter(|m| m.id == *id).ok_or_else(stale)?;
                let now = crate::now_ms();
                approved = self.resolve_choice(
                    kind,
                    cwd,
                    program,
                    choice,
                    index,
                    if saved.is_some() { now } else { issued },
                )?;
                if let Some(record) = saved {
                    if record.route != approved.route {
                        return Err(stale());
                    }
                    options.selection = Some(choice.selection.clone());
                } else if selection != &choice.selection || issued > now || now - issued >= CHOICE_LIFETIME_MS {
                    return Err(stale());
                }
                if !matches!(choice.availability, ModelAvailability::Ready | ModelAvailability::Fixed) {
                    return Err(DispatchError::Refused(
                        choice.reason.clone().unwrap_or_else(|| "model is unavailable".into()),
                    ));
                }
                Some(index)
            }
            _ => return Err(stale()),
        };
        approved.args = program.launch_args(options, &catalog, index)?;
        approved.choice = index.map(|i| catalog.models[i].clone());
        if let Some(grant) = &approved.grant {
            if !(self.may_write)() {
                return Err(ProviderError::Refused.into());
            }
            self.providers.bind(grant, env)?;
        } else if index.is_some_and(|i| catalog.models[i].access == ProviderAccess::Local) {
            env.retain(|key, _| {
                !matches!(
                    key.as_str(),
                    "OPENAI_API_KEY" | "CODEX_API_KEY" | "ANTHROPIC_API_KEY" | "ANTHROPIC_AUTH_TOKEN"
                )
            });
        }
        Ok(approved)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::{Programs, terminal::pty::Pty};

    #[tokio::test]
    async fn authentic_selections_must_also_be_fresh() {
        let files = tempfile::tempdir().unwrap();
        let path = files.path().join("dispatch.json");
        let cwd = files.path().canonicalize().unwrap().to_string_lossy().into_owned();
        std::fs::write(
            &path,
            serde_json::json!({
                "folders":[cwd],
                "programs":{"local":{"agent":"claude","argv":["/bin/true"],"screen":false,
                    "models":[{"id":"example","access":"local"}]}}
            })
            .to_string(),
        )
        .unwrap();
        let service = Dispatch::new(Box::new(Pty), Programs::load(&path).unwrap());
        let programs = &service.registry.programs;
        let program = programs.structured("local").unwrap();
        for issued in [crate::now_ms() - CHOICE_LIFETIME_MS, crate::now_ms() + 60_000] {
            let mut choice = program.choices(programs).unwrap().models.remove(0);
            service.resolve_choice("local", &cwd, program, &mut choice, 0, issued).unwrap();
            let options = LaunchOptions {
                model: Some(choice.id),
                selection: Some(choice.selection),
                mode: None,
                effort: None,
            };
            assert!(matches!(
                service.start("local".into(), cwd.clone(), None, None, None, Some(options)).await,
                Err(DispatchError::Refused(_))
            ));
        }
        assert!(service.sessions().is_empty());
    }
}
