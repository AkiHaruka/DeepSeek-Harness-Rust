use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_credentials::CredentialsService;
use dsh_gateway::RpcFailure;
use serde_json::{Value, json};

use crate::{get_service, require_gateway, require_str};

pub struct CredentialsControllerPlugin;

impl Plugin for CredentialsControllerPlugin {
    fn name(&self) -> &'static str {
        "api-credentials-controller"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("credentials/list", move |_params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let creds = get_service::<CredentialsService>(&ctx_c, "credentials")
                            .ok_or_else(|| RpcFailure::new("unavailable", "credentials not mounted"))?;
                        let records = creds.list_records();
                        Ok(json!({ "records": records }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("credentials/describe", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let creds = get_service::<CredentialsService>(&ctx_c, "credentials")
                            .ok_or_else(|| RpcFailure::new("unavailable", "credentials not mounted"))?;
                        let key = require_str(&params, "key")?;
                        Ok(json!({ "info": creds.describe(&key) }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("credentials/set", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let creds = get_service::<CredentialsService>(&ctx_c, "credentials")
                            .ok_or_else(|| RpcFailure::new("unavailable", "credentials not mounted"))?;
                        let key = require_str(&params, "key")?;
                        let value = require_str(&params, "value")?;
                        creds
                            .set_ref(&key, &value)
                            .map_err(|e| RpcFailure::new("credentials_error", e.to_string()))?;
                        Ok(json!({ "ok": true }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("credentials/unset", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let creds = get_service::<CredentialsService>(&ctx_c, "credentials")
                            .ok_or_else(|| RpcFailure::new("unavailable", "credentials not mounted"))?;
                        let key = require_str(&params, "key")?;
                        let removed = creds
                            .unset_ref(&key)
                            .map_err(|e| RpcFailure::new("credentials_error", e.to_string()))?;
                        Ok(json!({ "removed": removed }))
                    })
                });
            }

            Ok(())
        })
    }
}
