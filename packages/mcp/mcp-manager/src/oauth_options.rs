//! Configuration for explicit MCP OAuth authorization, aligned with
//! `@deepseek-ai/dsh-mcp-client/src/oauth-options.ts`.
//!
//! One managed entry owns one `mcp-client/<id>` credential address plus an
//! optional pre-registered client identity, an optional requested scope, and the
//! two authorization budgets. Both budgets are integers here; the upstream
//! `z.number()` bounds also admit fractions, which carry no meaning for a
//! millisecond deadline.

use anyhow::bail;
use serde::{Deserialize, Serialize};

use dsh_credentials::is_credential_key;

/// Largest delay a timer seam accepts — `MAX_TIMER_DELAY_MS` in
/// `@deepseek-ai/dsh-timeout`, which bounds both authorization budgets.
pub const MAX_TIMER_DELAY_MS: u64 = 2_147_483_647;

/// Default deadline for each authorization-server request.
pub const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 10_000;

/// Default deadline through the browser callback and the token exchange.
pub const DEFAULT_AUTHORIZATION_TIMEOUT_MS: u64 = 600_000;

/// One server's credential identity and authorization budgets before the
/// budgets receive their defaults (upstream `McpOAuthConfigInput`).
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpOAuthConfigInput {
    /// Stable `mcp-client/<id>` credential-record address, unique per entry.
    pub credential_key: String,
    /// Pre-registered public client; omission enables dynamic registration.
    pub client_id: Option<String>,
    /// Requested scope; omission uses the server's challenge.
    pub scope: Option<String>,
    /// Deadline for each authorization-server request, in milliseconds.
    pub request_timeout_ms: Option<u64>,
    /// Deadline through the browser callback and token exchange, in milliseconds.
    pub authorization_timeout_ms: Option<u64>,
}

/// Validated configuration of one entry's MCP OAuth credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpOAuthConfig {
    credential_key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    client_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope: Option<String>,
    request_timeout_ms: u64,
    authorization_timeout_ms: u64,
}

impl McpOAuthConfig {
    /// Validate explicit OAuth configuration and resolve its budgets
    /// (upstream `OAuthSchema`).
    ///
    /// The credential address is admitted twice, exactly as upstream is: the
    /// schema requires the `mcp-client/` prefix, so an entry can never address
    /// a record another plugin owns, and the key grammar then requires two
    /// lowercase-hyphenated segments.
    pub fn resolve(input: McpOAuthConfigInput) -> anyhow::Result<Self> {
        let credential_key = input.credential_key;
        if !credential_key.starts_with("mcp-client/") {
            bail!("credentialKey must match /^mcp-client\\//, got {credential_key:?}");
        }
        if !is_credential_key(&credential_key) {
            bail!(
                "credentialKey must be \"<scope>/<id>\" with lowercase hyphenated segments, got {credential_key:?}"
            );
        }
        if let Some(client_id) = &input.client_id
            && client_id.trim().is_empty()
        {
            bail!("clientId must contain a non-whitespace character");
        }
        Ok(Self {
            credential_key,
            client_id: input.client_id,
            scope: input.scope,
            request_timeout_ms: resolve_budget(
                "requestTimeoutMs",
                input.request_timeout_ms,
                DEFAULT_REQUEST_TIMEOUT_MS,
            )?,
            authorization_timeout_ms: resolve_budget(
                "authorizationTimeoutMs",
                input.authorization_timeout_ms,
                DEFAULT_AUTHORIZATION_TIMEOUT_MS,
            )?,
        })
    }

    /// Stable `mcp-client/<id>` credential-record address of this entry.
    pub fn credential_key(&self) -> &str {
        &self.credential_key
    }

    /// Pre-registered public client identity, when one is configured.
    pub fn client_id(&self) -> Option<&str> {
        self.client_id.as_deref()
    }

    /// Requested scope, when one is configured.
    pub fn scope(&self) -> Option<&str> {
        self.scope.as_deref()
    }

    /// Deadline for each authorization-server request, in milliseconds.
    pub fn request_timeout_ms(&self) -> u64 {
        self.request_timeout_ms
    }

    /// Deadline through the browser callback and token exchange, in milliseconds.
    pub fn authorization_timeout_ms(&self) -> u64 {
        self.authorization_timeout_ms
    }
}

fn resolve_budget(name: &str, value: Option<u64>, default: u64) -> anyhow::Result<u64> {
    let resolved = value.unwrap_or(default);
    if resolved == 0 || resolved > MAX_TIMER_DELAY_MS {
        bail!("{name} must be an integer from 1 through {MAX_TIMER_DELAY_MS}, got {resolved}");
    }
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_input(credential_key: &str) -> McpOAuthConfigInput {
        McpOAuthConfigInput {
            credential_key: credential_key.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn budgets_default_to_the_upstream_values() {
        let config = McpOAuthConfig::resolve(minimal_input("mcp-client/linear")).unwrap();
        assert_eq!(config.request_timeout_ms(), 10_000);
        assert_eq!(config.authorization_timeout_ms(), 600_000);
        assert_eq!(config.credential_key(), "mcp-client/linear");
        assert_eq!(config.client_id(), None);
        assert_eq!(config.scope(), None);
        let serialized = serde_json::to_value(&config).unwrap();
        assert_eq!(
            serialized,
            serde_json::json!({
                "credentialKey": "mcp-client/linear",
                "requestTimeoutMs": 10_000,
                "authorizationTimeoutMs": 600_000,
            })
        );
    }

    #[test]
    fn explicit_values_are_retained() {
        let config = McpOAuthConfig::resolve(McpOAuthConfigInput {
            credential_key: "mcp-client/linear".to_string(),
            client_id: Some("pre-registered-client".to_string()),
            scope: Some("tools".to_string()),
            request_timeout_ms: Some(1),
            authorization_timeout_ms: Some(MAX_TIMER_DELAY_MS),
        })
        .unwrap();
        assert_eq!(config.client_id(), Some("pre-registered-client"));
        assert_eq!(config.scope(), Some("tools"));
        assert_eq!(config.request_timeout_ms(), 1);
        assert_eq!(config.authorization_timeout_ms(), MAX_TIMER_DELAY_MS);
    }

    #[test]
    fn the_credential_address_must_be_owned_by_mcp_client() {
        let error = McpOAuthConfig::resolve(minimal_input("deepseek-account-platform/default"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("mcp-client"), "unexpected error: {error}");
        for key in [
            "",
            "mcp-client",
            "mcp-client/",
            "mcp-client/Upper",
            "mcp-client/one/two",
        ] {
            assert!(
                McpOAuthConfig::resolve(minimal_input(key)).is_err(),
                "{key:?} must be refused"
            );
        }
    }

    #[test]
    fn a_blank_client_id_is_refused() {
        for client_id in ["", "   "] {
            let input = McpOAuthConfigInput {
                client_id: Some(client_id.to_string()),
                ..minimal_input("mcp-client/linear")
            };
            assert!(McpOAuthConfig::resolve(input).is_err());
        }
    }

    #[test]
    fn budgets_are_bounded_by_the_timer_range() {
        for (field, value) in [
            ("request", 0_u64),
            ("request", MAX_TIMER_DELAY_MS + 1),
            ("authorization", 0_u64),
            ("authorization", MAX_TIMER_DELAY_MS + 1),
        ] {
            let mut config = minimal_input("mcp-client/linear");
            if field == "request" {
                config.request_timeout_ms = Some(value);
            } else {
                config.authorization_timeout_ms = Some(value);
            }
            assert!(
                McpOAuthConfig::resolve(config).is_err(),
                "{field}={value} must be refused"
            );
        }
    }

    #[test]
    fn camel_case_input_is_accepted_from_configuration() {
        let config: McpOAuthConfigInput = serde_json::from_value(serde_json::json!({
            "credentialKey": "mcp-client/linear",
            "clientId": "client-1",
            "scope": "tools",
            "requestTimeoutMs": 5000,
        }))
        .unwrap();
        let config = McpOAuthConfig::resolve(config).unwrap();
        assert_eq!(config.client_id(), Some("client-1"));
        assert_eq!(config.request_timeout_ms(), 5_000);
        assert_eq!(config.authorization_timeout_ms(), 600_000);
    }
}
