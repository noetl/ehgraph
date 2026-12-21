use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ehgraph_core::{EhError, InstanceIdentity, Role};
use ehgraph_memory::Limits;
use ehgraph_store::StoreConfig;
use serde::Deserialize;

/// One instance's configuration, independent of how it is reached.
///
/// The same struct configures an embedded instance (inside a host such as
/// noetl-server) and the standalone server, which adds only `listen`.
#[derive(Debug, Clone, Deserialize)]
pub struct GraphConfig {
    pub instance_id: String,
    pub domain: String,
    pub data_dir: PathBuf,
    pub backup_prefix: PathBuf,
    #[serde(default = "default_role")]
    pub role: String,
    #[serde(default)]
    pub build: Option<String>,
    #[serde(default)]
    pub budgets: BudgetConfig,
    #[serde(default)]
    pub session: SessionConfig,
    #[serde(default)]
    pub store: StoreSection,
    #[serde(default)]
    pub auth: AuthConfig,
    /// When non-zero, the running server ships sealed parts on this interval.
    #[serde(default)]
    pub backup_interval_s: u64,
    /// How to reach a `gs://` `backup_prefix` (endpoint, auth, timeout). Ignored for a
    /// directory prefix.
    #[serde(default)]
    pub backup: ehgraph_backup::TargetConfig,
    /// Embedded only: how the host guarantees it is this instance's only writer.
    /// Ignored by the standalone server.
    #[serde(default)]
    pub embedded: EmbeddedConfig,
}

/// The host's single-writer declaration for an embedded instance (clarification E2).
///
/// An embedded instance is a **single writer**. The data-directory lock proves that
/// only within one machine's view of one volume: two host pods, each with its own
/// volume, would each take their own lock and become two primaries for one domain,
/// and nothing on disk could notice. So embedded mode does not rely on the lock
/// across pods. It refuses to start unless the host *declares* a topology in which
/// a second writer cannot exist:
///
/// - `host_replicas` must be present and equal to `1`. An absent value refuses: an
///   embedded writer never starts on an assumption.
/// - `host_ordinal`, when the host has one (a StatefulSet pod index), must be `0`.
///   Only ordinal 0 may write, so a scaled-up StatefulSet's extra pods refuse even
///   if `host_replicas` was left at 1.
/// - `leader`, when the host runs an election, must be `true`.
///
/// A domain whose host cannot meet this runs **standalone** (`ehgraph-server`, one
/// StatefulSet replica per instance) and is reached over MCP/HTTP.
///
/// ⚠ This is a declaration, not a proof. A host that runs two replicas and
/// declares one defeats it; the host's own deployment checks (noetl-server's
/// replica-count and machine-id guards) are the other half.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmbeddedConfig {
    #[serde(default)]
    pub host_replicas: Option<u32>,
    #[serde(default)]
    pub host_ordinal: Option<u32>,
    #[serde(default)]
    pub leader: Option<bool>,
}

impl EmbeddedConfig {
    /// Refuse unless this host is provably the only writer for `domain`.
    pub fn check_single_writer(&self, domain: &str) -> Result<(), EhError> {
        let refuse = |why: String| {
            Err(EhError::invalid(format!(
                "embedded ehgraph for domain {domain} refuses to start: {why}. An embedded \
                 instance is a single writer and this host cannot guarantee it; run domain \
                 {domain} standalone (ehgraph-server) instead (E2)"
            )))
        };
        match self.host_replicas {
            None => {
                return refuse(
                    "embedded.host_replicas is not declared (it must be set to 1 by the host)"
                        .into(),
                )
            }
            Some(1) => {}
            Some(n) => return refuse(format!("the host runs {n} replicas")),
        }
        if let Some(ordinal) = self.host_ordinal {
            if ordinal != 0 {
                return refuse(format!(
                    "this host is ordinal {ordinal}; only ordinal 0 may be the writer"
                ));
            }
        }
        if self.leader == Some(false) {
            return refuse("this host is not the elected leader".into());
        }
        Ok(())
    }
}

pub use crate::budgets::{BudgetConfig, Budgets};

#[derive(Debug, Clone, Deserialize)]
pub struct SessionConfig {
    #[serde(default = "default_idle")]
    pub idle_timeout_s: u64,
    #[serde(default = "default_lifetime")]
    pub max_lifetime_s: u64,
    #[serde(default = "default_grace")]
    pub grace_s: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StoreSection {
    #[serde(default = "default_seal_bytes")]
    pub seal_max_bytes: u64,
    #[serde(default = "default_seal_records")]
    pub seal_max_records: u64,
    #[serde(default = "default_seal_age")]
    pub seal_max_age_s: u64,
    #[serde(default = "default_keep")]
    pub snapshot_keep: usize,
    /// How long an idempotency key is remembered, on the log clock (C23). A retry
    /// later than this is a new write. Default 24 h.
    #[serde(default = "default_idempotency_window")]
    pub idempotency_window_s: u64,
    /// At most this many idempotency keys per namespace, oldest forgotten first.
    #[serde(default = "default_idempotency_max_keys")]
    pub idempotency_max_keys: u64,
    /// Fold shipped, sealed change-log parts into a full snapshot after each
    /// successful backup (C02). Off by default. A compacted manifest records a
    /// compaction floor, which older builds refuse (E9): it is format 3 while any
    /// format-3 (CSR) snapshot remains listed — normally the case, since compaction
    /// writes its floor snapshot with a `graph.csr` — and format 2 only when no CSR
    /// snapshot remains listed.
    #[serde(default)]
    pub compaction: bool,
    /// Compact only when at least this many parts can go.
    #[serde(default = "default_compact_min_parts")]
    pub compact_min_parts: usize,
    /// Largest serialized snapshot `meta.json` (and so manifest entry) a new snapshot
    /// may have; a larger one (e.g. a huge `Filter`/`Khop` scope) is refused with
    /// `invalid` before any file is written (piece 3, section 4). Default 1 MiB,
    /// accepted range 64 KiB..=16 MiB (never above the read-only default admission).
    #[serde(default = "default_max_snapshot_meta_bytes")]
    pub max_snapshot_meta_bytes: u64,
}

fn default_max_snapshot_meta_bytes() -> u64 {
    ehgraph_store::DEFAULT_SNAPSHOT_META_BYTES
}

fn default_compact_min_parts() -> usize {
    8
}

fn default_idempotency_window() -> u64 {
    24 * 60 * 60
}

fn default_idempotency_max_keys() -> u64 {
    100_000
}

#[derive(Debug, Clone, Deserialize)]
pub struct AuthConfig {
    /// `bearer` or `disabled` (local laptops and tests).
    #[serde(default = "default_auth_mode")]
    pub mode: String,
    /// ⚠ Embedded only. An embedded instance's routes are mounted on the HOST's
    /// listener, which is usually not loopback-only, so `mode = "disabled"` is refused
    /// there unless this is set too. Ignored by the standalone server.
    #[serde(default)]
    pub allow_disabled_embedded: bool,
    #[serde(default)]
    pub grants: Vec<Grant>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Grant {
    pub token: String,
    pub principal: String,
    pub namespace: String,
    #[serde(default)]
    pub read: bool,
    #[serde(default)]
    pub write: bool,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            idle_timeout_s: default_idle(),
            max_lifetime_s: default_lifetime(),
            grace_s: default_grace(),
        }
    }
}

impl Default for StoreSection {
    fn default() -> Self {
        Self {
            seal_max_bytes: default_seal_bytes(),
            seal_max_records: default_seal_records(),
            seal_max_age_s: default_seal_age(),
            snapshot_keep: default_keep(),
            idempotency_window_s: default_idempotency_window(),
            idempotency_max_keys: default_idempotency_max_keys(),
            compaction: false,
            compact_min_parts: default_compact_min_parts(),
            max_snapshot_meta_bytes: default_max_snapshot_meta_bytes(),
        }
    }
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            mode: default_auth_mode(),
            allow_disabled_embedded: false,
            grants: Vec::new(),
        }
    }
}

impl GraphConfig {
    pub fn load(path: &Path) -> Result<Self, EhError> {
        let text = fs::read_to_string(path)?;
        Self::from_toml(&text).map_err(|err| {
            EhError::new(
                err.code,
                format!("config {}: {}", path.display(), err.message),
            )
        })
    }

    /// Parse and validate a TOML document. A host that keeps ehgraph's settings in
    /// its own config file can hand over the sub-table's text.
    pub fn from_toml(text: &str) -> Result<Self, EhError> {
        let cfg: GraphConfig = toml::from_str(text)
            .map_err(|err| EhError::invalid(format!("ehgraph config: {err}")))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), EhError> {
        safe_label("instance_id", &self.instance_id)?;
        safe_label("domain", &self.domain)?;
        if self.role != "primary" && self.role != "replica" && self.role != "standby" {
            return Err(EhError::invalid(
                "role must be primary, replica, or standby",
            ));
        }
        if self.auth.mode != "bearer" && self.auth.mode != "disabled" {
            return Err(EhError::invalid("auth.mode must be bearer or disabled"));
        }
        if self.store.idempotency_window_s == 0 || self.store.idempotency_max_keys == 0 {
            return Err(EhError::invalid(
                "store.idempotency_window_s and store.idempotency_max_keys must be at least 1",
            ));
        }
        let meta_range =
            ehgraph_store::MIN_SNAPSHOT_META_BYTES..=ehgraph_store::MAX_SNAPSHOT_META_BYTES;
        if !meta_range.contains(&self.store.max_snapshot_meta_bytes) {
            return Err(EhError::invalid(format!(
                "store.max_snapshot_meta_bytes must be {}..={}, got {}",
                ehgraph_store::MIN_SNAPSHOT_META_BYTES,
                ehgraph_store::MAX_SNAPSHOT_META_BYTES,
                self.store.max_snapshot_meta_bytes
            )));
        }
        // A bad backup_prefix or [backup] section is a config error at open, not at
        // the first scheduled ship. Building the target does no I/O.
        self.backup_target(None)?;
        Ok(())
    }

    /// The backup target `backup_prefix` names: `gs://bucket/prefix` is Google
    /// Cloud Storage, anything else a directory. `token` overrides `[backup] auth`.
    pub fn backup_target(
        &self,
        token: Option<std::sync::Arc<dyn ehgraph_backup::TokenProvider>>,
    ) -> Result<std::sync::Arc<dyn ehgraph_backup::ObjectStore>, EhError> {
        let prefix = self
            .backup_prefix
            .to_str()
            .ok_or_else(|| EhError::invalid("backup_prefix is not valid UTF-8"))?;
        ehgraph_backup::open_target(prefix, &self.backup, token)
    }

    pub fn role(&self) -> Result<Role, EhError> {
        match self.role.as_str() {
            "primary" => Ok(Role::Primary),
            "replica" => Ok(Role::Replica),
            "standby" => Ok(Role::Standby),
            _ => Err(EhError::invalid("unknown role")),
        }
    }

    pub fn identity(&self) -> Result<InstanceIdentity, EhError> {
        Ok(InstanceIdentity {
            instance_id: self.instance_id.clone(),
            domain: self.domain.clone(),
            role: self.role()?,
        })
    }

    pub fn store_config(&self) -> StoreConfig {
        StoreConfig {
            instance_id: self.instance_id.clone(),
            domain: self.domain.clone(),
            data_dir: self.data_dir.clone(),
            seal_max_bytes: self.store.seal_max_bytes,
            seal_max_records: self.store.seal_max_records,
            seal_max_age: Duration::from_secs(self.store.seal_max_age_s),
            snapshot_keep: self.store.snapshot_keep,
            claim_identity: false,
            idempotency: ehgraph_store::KeyLimits {
                max_age_ms: (self.store.idempotency_window_s.min(i64::MAX as u64 / 1000) as i64)
                    * 1000,
                max_keys: self.store.idempotency_max_keys as usize,
            },
            // Set by open from the resolved budgets (they depend on the mode).
            resident_graph_bytes: 0,
            max_snapshot_meta_bytes: self.store.max_snapshot_meta_bytes,
        }
    }

    /// Budgets after defaults for an embedded (`true`) or standalone instance, using
    /// the detected container memory limit.
    pub fn resolved_budgets(&self, embedded: bool) -> Result<Budgets, EhError> {
        crate::budgets::resolve(
            &self.budgets,
            embedded,
            crate::budgets::detect_host_memory(),
        )
    }

    pub fn limits(&self, budgets: &Budgets) -> Limits {
        Limits {
            global_bytes: budgets.global_bytes,
            per_session_bytes: budgets.per_session_bytes,
            default_idle: Duration::from_secs(self.session.idle_timeout_s),
            default_max_lifetime: Duration::from_secs(self.session.max_lifetime_s),
            grace: Duration::from_secs(self.session.grace_s),
        }
    }

    pub fn build_label(&self) -> String {
        self.build
            .clone()
            .unwrap_or_else(|| format!("ehgraph {}", env!("CARGO_PKG_VERSION")))
    }
}

fn safe_label(field: &str, value: &str) -> Result<(), EhError> {
    if value.is_empty()
        || value
            .chars()
            .any(|c| c.is_control() || c == '"' || c == '\\' || c == '{' || c == '}')
    {
        return Err(EhError::invalid(format!(
            "{field} must be a non-empty label without quotes or control characters"
        )));
    }
    Ok(())
}

fn default_role() -> String {
    "primary".into()
}
fn default_idle() -> u64 {
    300
}
fn default_lifetime() -> u64 {
    24 * 60 * 60
}
fn default_grace() -> u64 {
    2
}
fn default_seal_bytes() -> u64 {
    8 * 1024 * 1024
}
fn default_seal_records() -> u64 {
    1024
}
fn default_seal_age() -> u64 {
    30
}
fn default_keep() -> usize {
    16
}
fn default_auth_mode() -> String {
    "bearer".into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(store: &str) -> Result<GraphConfig, EhError> {
        GraphConfig::from_toml(&format!(
            "instance_id = \"cfg-test\"\ndomain = \"test\"\ndata_dir = \"/tmp/ehgraph-cfg-test\"\n\
             backup_prefix = \"/tmp/ehgraph-cfg-test-backup\"\n\n[store]\n{store}\n"
        ))
    }

    #[test]
    fn max_snapshot_meta_bytes_defaults_and_reaches_the_store_config() {
        let cfg = parse("").unwrap();
        assert_eq!(
            cfg.store.max_snapshot_meta_bytes,
            ehgraph_store::DEFAULT_SNAPSHOT_META_BYTES
        );
        assert_eq!(
            cfg.store_config().max_snapshot_meta_bytes,
            ehgraph_store::DEFAULT_SNAPSHOT_META_BYTES
        );
        assert_eq!(
            StoreSection::default().max_snapshot_meta_bytes,
            ehgraph_store::DEFAULT_SNAPSHOT_META_BYTES
        );
        let cfg = parse("max_snapshot_meta_bytes = 4194304").unwrap();
        assert_eq!(cfg.store_config().max_snapshot_meta_bytes, 4 << 20);
    }

    #[test]
    fn max_snapshot_meta_bytes_outside_its_range_is_refused_at_load() {
        for bad in [
            ehgraph_store::MIN_SNAPSHOT_META_BYTES - 1,
            ehgraph_store::MAX_SNAPSHOT_META_BYTES + 1,
        ] {
            let err = parse(&format!("max_snapshot_meta_bytes = {bad}")).unwrap_err();
            assert!(
                err.message.contains("max_snapshot_meta_bytes"),
                "{}",
                err.message
            );
        }
        for good in [
            ehgraph_store::MIN_SNAPSHOT_META_BYTES,
            ehgraph_store::MAX_SNAPSHOT_META_BYTES,
        ] {
            parse(&format!("max_snapshot_meta_bytes = {good}")).unwrap();
        }
    }
}
