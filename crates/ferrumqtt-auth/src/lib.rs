use std::collections::HashMap;

use argon2::{
    password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
    Argon2,
};
use ferrumqtt_codec::{filter_covers_filter, topic_matches};
use parking_lot::RwLock;
use rand::rngs::OsRng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tracing::info;

#[derive(Debug, Error)]
pub enum AuthError {
    #[error("password hashing failed: {0}")]
    HashError(String),
}

/// Default decision when no ACL rule matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum AclEffect {
    #[default]
    Allow,
    Deny,
}

/// Operation evaluated against ACL rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AclAction {
    Publish,
    Subscribe,
    All,
}

impl AclAction {
    fn matches(self, requested: AclAction) -> bool {
        self == AclAction::All || self == requested
    }
}

/// User entry supporting `$argon2id$...`, `$sha256$<hex>`, or `plain:<pw>` / raw plaintext.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserEntry {
    pub username: String,
    pub password_hash: String,
}

/// Ordered ACL rule supporting `{username}` and `{client_id}` substitution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AclRule {
    pub effect: AclEffect,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub client_id: Option<String>,
    pub action: AclAction,
    pub topic_pattern: String,
}

/// Complete reloadable security configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecurityConfig {
    #[serde(default = "default_true")]
    pub allow_anonymous: bool,
    #[serde(default = "default_allow")]
    pub default_acl: AclEffect,
    #[serde(default)]
    pub use_client_cert_cn: bool,
    #[serde(default)]
    pub users: Vec<UserEntry>,
    #[serde(default)]
    pub acl: Vec<AclRule>,
}

fn default_true() -> bool {
    true
}

fn default_allow() -> AclEffect {
    AclEffect::Allow
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            allow_anonymous: true,
            default_acl: AclEffect::Allow,
            use_client_cert_cn: false,
            users: Vec::new(),
            acl: Vec::new(),
        }
    }
}

/// Outcome of client authentication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthIdentity {
    pub username: Option<String>,
    pub is_anonymous: bool,
    pub from_mtls: bool,
}

/// Generates an Argon2id PHC password hash suitable for `users_acl.toml`.
pub fn hash_password_argon2(plain: &str) -> Result<String, AuthError> {
    let salt = SaltString::generate(&mut OsRng);
    let argon2 = Argon2::default();
    argon2
        .hash_password(plain.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|e| AuthError::HashError(e.to_string()))
}

/// Generates a prefixed SHA-256 hex digest (`$sha256$<hex>`).
pub fn hash_password_sha256(plain: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(plain.as_bytes());
    format!("$sha256${}", hex::encode(hasher.finalize()))
}

/// Constant-time-ish verification against Argon2id, `$sha256$`, `plain:`, or raw plaintext.
pub fn verify_password(plain: &[u8], stored: &str) -> bool {
    if stored.starts_with("$argon2") {
        let Ok(parsed) = PasswordHash::new(stored) else {
            return false;
        };
        Argon2::default().verify_password(plain, &parsed).is_ok()
    } else if let Some(expected_hex) = stored.strip_prefix("$sha256$") {
        let mut hasher = Sha256::new();
        hasher.update(plain);
        let actual = hasher.finalize();
        let Ok(expected) = hex::decode(expected_hex.trim()) else {
            return false;
        };
        constant_time_eq(&actual, &expected)
    } else if let Some(expected) = stored.strip_prefix("plain:") {
        constant_time_eq(plain, expected.as_bytes())
    } else {
        constant_time_eq(plain, stored.as_bytes())
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

struct CompiledSecurity {
    allow_anonymous: bool,
    default_acl: AclEffect,
    use_client_cert_cn: bool,
    users: HashMap<String, String>,
    acl: Vec<AclRule>,
}

impl From<SecurityConfig> for CompiledSecurity {
    fn from(cfg: SecurityConfig) -> Self {
        let mut users = HashMap::with_capacity(cfg.users.len());
        for u in cfg.users {
            users.insert(u.username, u.password_hash);
        }
        Self {
            allow_anonymous: cfg.allow_anonymous,
            default_acl: cfg.default_acl,
            use_client_cert_cn: cfg.use_client_cert_cn,
            users,
            acl: cfg.acl,
        }
    }
}

/// Thread-safe, hot-reloadable authentication and ACL manager.
pub struct SecurityManager {
    inner: RwLock<CompiledSecurity>,
}

impl SecurityManager {
    pub fn new(config: SecurityConfig) -> Self {
        Self {
            inner: RwLock::new(CompiledSecurity::from(config)),
        }
    }

    /// Atomically replaces users, anonymous policy, and ACL rules without dropping connections.
    pub fn reload(&self, config: SecurityConfig) {
        let user_count = config.users.len();
        let rule_count = config.acl.len();
        let allow_anon = config.allow_anonymous;
        *self.inner.write() = CompiledSecurity::from(config);
        info!(
            users = user_count,
            acl_rules = rule_count,
            allow_anonymous = allow_anon,
            "security policy reloaded"
        );
    }

    /// Authenticates a CONNECT request given optional credentials and optional mTLS cert CN.
    pub fn authenticate(
        &self,
        username: Option<&str>,
        password: Option<&[u8]>,
        cert_cn: Option<&str>,
    ) -> Result<AuthIdentity, u8> {
        let guard = self.inner.read();

        // If mTLS CN identity mapping is enabled and client presented a verified cert CN:
        if guard.use_client_cert_cn {
            if let Some(cn) = cert_cn {
                if !cn.is_empty() && username.is_none() {
                    return Ok(AuthIdentity {
                        username: Some(cn.to_owned()),
                        is_anonymous: false,
                        from_mtls: true,
                    });
                }
            }
        }

        match (username, password) {
            (None, None) => {
                if guard.allow_anonymous {
                    Ok(AuthIdentity {
                        username: None,
                        is_anonymous: true,
                        from_mtls: false,
                    })
                } else {
                    Err(0x87) // Not Authorized
                }
            }
            (Some(user), Some(pw)) => {
                if let Some(stored) = guard.users.get(user) {
                    if verify_password(pw, stored) {
                        Ok(AuthIdentity {
                            username: Some(user.to_owned()),
                            is_anonymous: false,
                            from_mtls: false,
                        })
                    } else {
                        Err(0x86) // Bad User Name or Password
                    }
                } else {
                    Err(0x86)
                }
            }
            _ => Err(0x86),
        }
    }

    /// Checks whether a client is permitted to publish to or subscribe to `topic_or_filter`.
    pub fn authorize(
        &self,
        username: Option<&str>,
        client_id: &str,
        action: AclAction,
        topic_or_filter: &str,
    ) -> bool {
        let guard = self.inner.read();
        let user_str = username.unwrap_or("");

        for rule in &guard.acl {
            if !rule.action.matches(action) {
                continue;
            }
            if let Some(u) = &rule.username {
                if u != "*" && u != user_str {
                    continue;
                }
            }
            if let Some(c) = &rule.client_id {
                if c != "*" && c != client_id {
                    continue;
                }
            }
            let pattern = rule
                .topic_pattern
                .replace("{username}", user_str)
                .replace("{client_id}", client_id);

            let matched = match action {
                AclAction::Publish => topic_matches(&pattern, topic_or_filter),
                AclAction::Subscribe => filter_covers_filter(&pattern, topic_or_filter),
                AclAction::All => {
                    topic_matches(&pattern, topic_or_filter)
                        || filter_covers_filter(&pattern, topic_or_filter)
                }
            };
            if matched {
                return rule.effect == AclEffect::Allow;
            }
        }
        guard.default_acl == AclEffect::Allow
    }

    pub fn summary(&self) -> (bool, usize, usize) {
        let guard = self.inner.read();
        (guard.allow_anonymous, guard.users.len(), guard.acl.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn argon2_and_sha256_auth() {
        let argon_hash = hash_password_argon2("s3cr3t!").unwrap();
        let sha_hash = hash_password_sha256("edge-pass");

        let mgr = SecurityManager::new(SecurityConfig {
            allow_anonymous: false,
            default_acl: AclEffect::Deny,
            use_client_cert_cn: true,
            users: vec![
                UserEntry {
                    username: "admin".into(),
                    password_hash: argon_hash,
                },
                UserEntry {
                    username: "sensor".into(),
                    password_hash: sha_hash,
                },
            ],
            acl: vec![
                AclRule {
                    effect: AclEffect::Allow,
                    username: Some("admin".into()),
                    client_id: None,
                    action: AclAction::All,
                    topic_pattern: "#".into(),
                },
                AclRule {
                    effect: AclEffect::Allow,
                    username: None,
                    client_id: None,
                    action: AclAction::Publish,
                    topic_pattern: "devices/{username}/{client_id}/telemetry".into(),
                },
                AclRule {
                    effect: AclEffect::Allow,
                    username: None,
                    client_id: None,
                    action: AclAction::Subscribe,
                    topic_pattern: "devices/{username}/#".into(),
                },
                AclRule {
                    effect: AclEffect::Deny,
                    username: Some("sensor".into()),
                    client_id: None,
                    action: AclAction::All,
                    topic_pattern: "$SYS/#".into(),
                },
            ],
        });

        // Anonymous rejected
        assert_eq!(mgr.authenticate(None, None, None), Err(0x87));
        // Argon2id success & wrong password
        assert!(mgr
            .authenticate(Some("admin"), Some(b"s3cr3t!"), None)
            .is_ok());
        assert_eq!(
            mgr.authenticate(Some("admin"), Some(b"wrong"), None),
            Err(0x86)
        );
        // SHA-256 success
        assert!(mgr
            .authenticate(Some("sensor"), Some(b"edge-pass"), None)
            .is_ok());
        // mTLS CN fallback
        let mtls = mgr.authenticate(None, None, Some("device-001")).unwrap();
        assert_eq!(mtls.username.as_deref(), Some("device-001"));
        assert!(mtls.from_mtls);

        // ACL placeholder & wildcard checks
        assert!(mgr.authorize(
            Some("sensor"),
            "dev-42",
            AclAction::Publish,
            "devices/sensor/dev-42/telemetry"
        ));
        assert!(!mgr.authorize(
            Some("sensor"),
            "dev-42",
            AclAction::Publish,
            "devices/other/dev-42/telemetry"
        ));
        assert!(mgr.authorize(
            Some("sensor"),
            "dev-42",
            AclAction::Subscribe,
            "devices/sensor/+/cmd"
        ));
        assert!(!mgr.authorize(Some("sensor"), "dev-42", AclAction::Subscribe, "$SYS/#"));
        assert!(mgr.authorize(Some("admin"), "ops", AclAction::Publish, "anything/here"));

        // Live reload replaces rules cleanly
        mgr.reload(SecurityConfig {
            allow_anonymous: true,
            default_acl: AclEffect::Allow,
            use_client_cert_cn: false,
            users: vec![],
            acl: vec![],
        });
        assert!(mgr.authenticate(None, None, None).unwrap().is_anonymous);
        assert!(mgr.authorize(None, "anon", AclAction::Publish, "open/topic"));
    }
}
