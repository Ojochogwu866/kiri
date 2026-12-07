//! The sandbox service: Kiri IDs, capability checks, provider keys, and the
//! one hook every call passes before it reaches an adapter.

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

use crate::{Capabilities, Capability, CreateRequest, Credential, Error, ExecRequest, ExecResult, Provider, ProviderSandbox, Result, State};

/// Kiri's ID for a sandbox, the same shape on every provider: `sbx_` and 16 hex digits.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SandboxId(String);

impl SandboxId {
    fn fresh() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let mut h = RandomState::new().build_hasher();
        h.write_u64(N.fetch_add(1, Ordering::Relaxed));
        Self(format!("sbx_{:016x}", h.finish()))
    }

    /// An ID as a caller sends it back; `None` unless it has the `sbx_` shape.
    pub fn parse(s: &str) -> Option<Self> {
        let hex = s.strip_prefix("sbx_")?;
        (hex.len() == 16 && hex.bytes().all(|b| b.is_ascii_hexdigit())).then(|| Self(s.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SandboxId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A call as the hook sees it, before any adapter does.
#[derive(Debug)]
pub enum Call<'a> {
    Create { provider: &'a str, req: &'a CreateRequest },
    Exec { id: &'a SandboxId, req: &'a ExecRequest },
    ReadFile { id: &'a SandboxId, path: &'a str },
    WriteFile { id: &'a SandboxId, path: &'a str, len: usize },
    Status { id: &'a SandboxId },
    Destroy { id: &'a SandboxId },
    Pause { id: &'a SandboxId },
    Resume { id: &'a SandboxId },
}

/// Runs before every call; an `Err` stops the call there. Governance attaches here later.
pub trait Hook: Send + Sync {
    fn before(&self, call: &Call<'_>) -> Result<()>;
}

/// Provider keys from configuration: `KIRI_SANDBOX_<PROVIDER>_KEY`, such as `KIRI_SANDBOX_E2B_KEY`.
#[derive(Clone, Default)]
pub struct Keys(BTreeMap<String, Credential>);

impl Keys {
    pub fn from_env() -> Self {
        Self::from_vars(std::env::vars())
    }

    fn from_vars(vars: impl Iterator<Item = (String, String)>) -> Self {
        let key = |(k, v): (String, String)| {
            let provider = k.strip_prefix("KIRI_SANDBOX_")?.strip_suffix("_KEY")?.to_ascii_lowercase();
            (!provider.is_empty() && !v.is_empty()).then(|| (provider, Credential::new(v)))
        };
        Self(vars.filter_map(key).collect())
    }

    pub fn set(&mut self, provider: &str, key: Credential) {
        self.0.insert(provider.to_owned(), key);
    }

    fn get(&self, provider: &str) -> Credential {
        self.0.get(provider).cloned().unwrap_or_default()
    }
}

impl fmt::Debug for Keys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Keys").field(&self.0.keys().collect::<Vec<_>>()).finish()
    }
}

struct Entry {
    provider: &'static str,
    sandbox: ProviderSandbox,
}

pub struct Service {
    providers: BTreeMap<&'static str, Box<dyn Provider>>,
    keys: Keys,
    hook: Option<Box<dyn Hook>>,
    sandboxes: Mutex<HashMap<SandboxId, Entry>>,
}

impl fmt::Debug for Service {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Service")
            .field("providers", &self.providers.keys().collect::<Vec<_>>())
            .field("keys", &self.keys)
            .field("hook", &self.hook.is_some())
            .finish()
    }
}

impl Service {
    pub fn new(keys: Keys) -> Self {
        Self { providers: BTreeMap::new(), keys, hook: None, sandboxes: Mutex::default() }
    }

    pub fn with_provider(mut self, p: impl Provider + 'static) -> Self {
        self.providers.insert(p.id(), Box::new(p));
        self
    }

    pub fn with_hook(mut self, hook: impl Hook + 'static) -> Self {
        self.hook = Some(Box::new(hook));
        self
    }

    /// Each provider and what it declares, for `GET /v1/providers`.
    pub fn providers(&self) -> impl Iterator<Item = (&'static str, Capabilities)> + '_ {
        self.providers.iter().map(|(id, p)| (*id, p.capabilities()))
    }

    pub fn create(&self, provider: &str, req: &CreateRequest) -> Result<SandboxId> {
        self.before(&Call::Create { provider, req })?;
        let p = self.provider(provider)?;
        require(p, &req.needs())?;
        let sandbox = p.create(&self.keys.get(p.id()), req)?;
        let id = SandboxId::fresh();
        self.table().insert(id.clone(), Entry { provider: p.id(), sandbox });
        Ok(id)
    }

    pub fn exec(&self, id: &SandboxId, req: &ExecRequest) -> Result<ExecResult> {
        self.before(&Call::Exec { id, req })?;
        let (p, sb) = self.entry(id)?;
        p.exec(&self.keys.get(p.id()), &sb, req)
    }

    pub fn read_file(&self, id: &SandboxId, path: &str) -> Result<Vec<u8>> {
        self.before(&Call::ReadFile { id, path })?;
        let (p, sb) = self.entry(id)?;
        p.read_file(&self.keys.get(p.id()), &sb, path)
    }

    pub fn write_file(&self, id: &SandboxId, path: &str, data: &[u8]) -> Result<()> {
        self.before(&Call::WriteFile { id, path, len: data.len() })?;
        let (p, sb) = self.entry(id)?;
        p.write_file(&self.keys.get(p.id()), &sb, path, data)
    }

    pub fn status(&self, id: &SandboxId) -> Result<State> {
        self.before(&Call::Status { id })?;
        let (p, sb) = self.entry(id)?;
        p.status(&self.keys.get(p.id()), &sb)
    }

    pub fn destroy(&self, id: &SandboxId) -> Result<()> {
        self.before(&Call::Destroy { id })?;
        let (p, sb) = self.entry(id)?;
        match p.destroy(&self.keys.get(p.id()), &sb) {
            Ok(()) | Err(Error::NotFound) => {
                self.table().remove(id);
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    pub fn pause(&self, id: &SandboxId) -> Result<()> {
        self.before(&Call::Pause { id })?;
        let (p, sb) = self.entry(id)?;
        require(p, &Capabilities::of(&[Capability::PauseResume]))?;
        p.pause(&self.keys.get(p.id()), &sb)
    }

    pub fn resume(&self, id: &SandboxId) -> Result<()> {
        self.before(&Call::Resume { id })?;
        let (p, sb) = self.entry(id)?;
        require(p, &Capabilities::of(&[Capability::PauseResume]))?;
        p.resume(&self.keys.get(p.id()), &sb)
    }

    fn before(&self, call: &Call<'_>) -> Result<()> {
        self.hook.as_ref().map_or(Ok(()), |h| h.before(call))
    }

    fn provider(&self, id: &str) -> Result<&dyn Provider> {
        self.providers.get(id).map(|p| p.as_ref()).ok_or(Error::NotFound)
    }

    fn entry(&self, id: &SandboxId) -> Result<(&dyn Provider, ProviderSandbox)> {
        let (provider, sandbox) = {
            let table = self.table();
            let e = table.get(id).ok_or(Error::NotFound)?;
            (e.provider, e.sandbox.clone())
        };
        Ok((self.provider(provider)?, sandbox))
    }

    fn table(&self) -> MutexGuard<'_, HashMap<SandboxId, Entry>> {
        self.sandboxes.lock().unwrap_or_else(|e| e.into_inner())
    }
}

fn require(p: &dyn Provider, needed: &Capabilities) -> Result<()> {
    p.capabilities().missing(needed).map_or(Ok(()), |c| Err(Error::Unsupported(c)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    /// Counts the calls that reached it, and answers `NotFound` for a destroyed sandbox.
    #[derive(Default)]
    struct Fake {
        calls: Arc<AtomicUsize>,
        keys_seen: Arc<Mutex<Vec<String>>>,
    }

    impl Fake {
        fn saw(&self, cred: &Credential) {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.keys_seen.lock().unwrap().push(cred.secret().to_owned());
        }
    }

    impl Provider for Fake {
        fn id(&self) -> &'static str {
            "fake"
        }
        fn capabilities(&self) -> Capabilities {
            Capabilities::default()
        }
        fn create(&self, cred: &Credential, _: &CreateRequest) -> Result<ProviderSandbox> {
            self.saw(cred);
            Ok(ProviderSandbox { id: "fake-1".into() })
        }
        fn exec(&self, cred: &Credential, _: &ProviderSandbox, req: &ExecRequest) -> Result<ExecResult> {
            self.saw(cred);
            Ok(ExecResult { exit_code: 0, stdout: req.cmd.join(" ").into_bytes(), stderr: vec![] })
        }
        fn read_file(&self, cred: &Credential, _: &ProviderSandbox, _: &str) -> Result<Vec<u8>> {
            self.saw(cred);
            Ok(vec![])
        }
        fn write_file(&self, cred: &Credential, _: &ProviderSandbox, _: &str, _: &[u8]) -> Result<()> {
            self.saw(cred);
            Ok(())
        }
        fn status(&self, cred: &Credential, _: &ProviderSandbox) -> Result<State> {
            self.saw(cred);
            Ok(State::Running)
        }
        fn destroy(&self, cred: &Credential, _: &ProviderSandbox) -> Result<()> {
            self.saw(cred);
            Err(Error::NotFound)
        }
    }

    struct DenyExec;

    impl Hook for DenyExec {
        fn before(&self, call: &Call<'_>) -> Result<()> {
            match call {
                Call::Exec { .. } => Err(Error::Refused("no exec".into())),
                _ => Ok(()),
            }
        }
    }

    fn service(fake: Fake) -> Service {
        let mut keys = Keys::default();
        keys.set("fake", Credential::new("k-123"));
        Service::new(keys).with_provider(fake)
    }

    #[test]
    fn a_request_needing_a_capability_the_provider_lacks_never_reaches_it() {
        let fake = Fake::default();
        let calls = fake.calls.clone();
        let req = CreateRequest { gpu: Some("a10".into()), ..CreateRequest::default() };
        assert_eq!(service(fake).create("fake", &req), Err(Error::Unsupported(Capability::Gpu)));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn pause_on_a_provider_without_it_is_unsupported_before_the_adapter() {
        let fake = Fake::default();
        let calls = fake.calls.clone();
        let s = service(fake);
        let id = s.create("fake", &CreateRequest::default()).unwrap();
        assert_eq!(s.pause(&id), Err(Error::Unsupported(Capability::PauseResume)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn the_hook_stops_a_call_before_the_adapter() {
        let fake = Fake::default();
        let calls = fake.calls.clone();
        let s = service(fake).with_hook(DenyExec);
        let id = s.create("fake", &CreateRequest::default()).unwrap();
        assert_eq!(s.exec(&id, &ExecRequest::new(["true"])), Err(Error::Refused("no exec".into())));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn the_adapter_gets_the_providers_key_on_every_call() {
        let fake = Fake::default();
        let seen = fake.keys_seen.clone();
        let s = service(fake);
        let id = s.create("fake", &CreateRequest::default()).unwrap();
        s.exec(&id, &ExecRequest::new(["echo", "hi"])).unwrap();
        assert_eq!(*seen.lock().unwrap(), ["k-123", "k-123"]);
    }

    #[test]
    fn ids_are_kiris_and_a_destroyed_sandbox_is_forgotten() {
        let s = service(Fake::default());
        let id = s.create("fake", &CreateRequest::default()).unwrap();
        assert_eq!(SandboxId::parse(id.as_str()), Some(id.clone()));
        assert!(!id.as_str().contains("fake-1"));
        s.destroy(&id).unwrap();
        assert_eq!(s.status(&id), Err(Error::NotFound));
    }

    #[test]
    fn unknown_providers_and_sandboxes_are_not_found() {
        let s = service(Fake::default());
        assert_eq!(s.create("nope", &CreateRequest::default()), Err(Error::NotFound));
        assert_eq!(s.status(&SandboxId::parse("sbx_0000000000000000").unwrap()), Err(Error::NotFound));
        assert_eq!(SandboxId::parse("sbx_xyz"), None);
    }

    #[test]
    fn keys_come_from_kiri_sandbox_vars_only() {
        let vars = [("KIRI_SANDBOX_E2B_KEY", "e"), ("KIRI_SANDBOX_DAYTONA_KEY", "d"), ("KIRI_SANDBOX__KEY", "x"), ("E2B_API_KEY", "y"), ("KIRI_SANDBOX_MODAL_KEY", "")];
        let keys = Keys::from_vars(vars.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        assert_eq!(format!("{keys:?}"), r#"Keys(["daytona", "e2b"])"#);
        assert_eq!(keys.get("e2b").secret(), "e");
        assert!(keys.get("modal").is_empty());
    }
}
