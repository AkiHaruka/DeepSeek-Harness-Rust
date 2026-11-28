#![forbid(unsafe_code)]
//! DeepSeek account login/credential management (`deepseek-account`) and unified
//! API-key / account authentication routing (`deepseek-auth`).

pub mod account;
pub mod auth;

pub use account::{
    AccountLinks, AccountProfile, AccountRequestCredential, AccountStatus, AccountView,
    AccountWallet, DeepSeekAccountConfig, DeepSeekAccountPlugin, DeepSeekAccountService,
    SignInAttemptView, SignInPhase, StoredAccountGrant, ACCOUNT_TOKEN_HEADER,
};
pub use auth::{
    normalize_api_key, AuthDestination, DeepSeekAuthBilling, DeepSeekAuthConnection,
    DeepSeekAuthError, DeepSeekAuthKind, DeepSeekAuthPlugin, DeepSeekAuthRequest,
    DeepSeekAuthService, DeepSeekAuthorization, DEEPSEEK_API_KEY_ENV, DEEPSEEK_BASE_URL_ENV,
    OFFICIAL_BASE_URL,
};

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_cordis::{Context, Plugin};
    use serde_json::Value;
    use std::collections::HashMap;

    #[tokio::test]
    async fn auth_routes_api_key_and_account_and_blocks_cross_origin_leakage() {
        let ctx = Context::root();
        DeepSeekAuthPlugin.apply(&ctx, Value::Null).await.unwrap();
        DeepSeekAccountPlugin
            .apply(
                &ctx,
                serde_json::json!({
                    "platformOrigin": "https://platform.deepseek.com",
                    "harnessOrigin": "https://harness.deepseek.com",
                    "inferenceOrigin": "https://api.deepseek.com"
                }),
            )
            .await
            .unwrap();

        let acct = ctx.get::<DeepSeekAccountService>().unwrap();
        acct.store_grant("tok-secret-123".into(), None).unwrap();

        let auth = ctx.get::<DeepSeekAuthService>().unwrap();
        let mut conns = HashMap::new();
        conns.insert(
            DeepSeekAuthKind::Account,
            DeepSeekAuthConnection {
                base_url: "https://api.deepseek.com".into(),
                reference: None,
                owner: None,
            },
        );
        let ok = auth
            .authorize(&DeepSeekAuthRequest {
                consumer: "test".into(),
                route: Some("deepseek-account".into()),
                accepts: vec![DeepSeekAuthKind::Account],
                billing: DeepSeekAuthBilling::Account,
                destination: AuthDestination::Url("https://api.deepseek.com/v1/messages".into()),
                api_key_headers: vec!["x-api-key".into()],
                connections: conns.clone(),
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ok.headers.get(ACCOUNT_TOKEN_HEADER).map(String::as_str), Some("tok-secret-123"));
        assert!(!ok.revoked.as_ref().unwrap().is_cancelled());

        // Cross-origin URL must be refused cleanly.
        let blocked = auth
            .authorize(&DeepSeekAuthRequest {
                consumer: "test".into(),
                route: Some("deepseek-account".into()),
                accepts: vec![DeepSeekAuthKind::Account],
                billing: DeepSeekAuthBilling::Account,
                destination: AuthDestination::Url("https://evil.example.com/v1/messages".into()),
                api_key_headers: vec![],
                connections: conns,
            })
            .await
            .unwrap();
        assert!(blocked.is_none());

        // Sign-out cancels active credential revocations immediately.
        acct.sign_out().unwrap();
        assert!(ok.revoked.as_ref().unwrap().is_cancelled());
    }
}
