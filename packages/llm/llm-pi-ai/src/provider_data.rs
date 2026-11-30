//! Installed provider endpoints and environment names.
//!
//! Translation of `packages/llm/llm-pi-ai/src/provider-data.generated.ts` from
//! the upstream Harness: provider order, `env`, `defaultBaseURL` and
//! `baseURLEnv` are reproduced field for field, so a configuration surface
//! reads the same catalog the TypeScript package reads. No credential is
//! evaluated here; the names are metadata, not secrets.
//!
//! `providerDefaultsOf` in `provider-data.ts` is {@link provider_defaults_of}.
//! It answers for a provider this table does not record (a consumer may install
//! a newer pi-ai within the dependency range) without guessing authentication.

/// One provider's generated endpoint and environment metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderData {
    /// Environment names the provider's own credential resolver reads, in resolver order.
    pub env: &'static [&'static str],
    /// Fixed public endpoint, when the catalog states one.
    pub default_base_url: Option<&'static str>,
    /// Environment names the endpoint is derived from, when it is not fixed.
    pub base_url_env: &'static [&'static str],
}

/// Catalog endpoints and environment names, in catalog order.
pub const PROVIDER_DATA: &[(&str, ProviderData)] = &[
    (
        "amazon-bedrock",
        ProviderData {
            env: &[
                "AWS_BEARER_TOKEN_BEDROCK",
                "AWS_PROFILE",
                "AWS_ACCESS_KEY_ID",
                "AWS_SECRET_ACCESS_KEY",
                "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
                "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                "AWS_WEB_IDENTITY_TOKEN_FILE",
            ],
            default_base_url: None,
            base_url_env: &["AWS_REGION", "AWS_DEFAULT_REGION"],
        },
    ),
    (
        "ant-ling",
        ProviderData {
            env: &["ANT_LING_API_KEY"],
            default_base_url: Some("https://api.ant-ling.com/v1"),
            base_url_env: &[],
        },
    ),
    (
        "anthropic",
        ProviderData {
            env: &[
                "ANTHROPIC_AUTH_TOKEN",
                "ANTHROPIC_OAUTH_TOKEN",
                "ANTHROPIC_API_KEY",
                "ANTHROPIC_FEDERATION_RULE_ID",
                "ANTHROPIC_ORGANIZATION_ID",
                "ANTHROPIC_IDENTITY_TOKEN_FILE",
                "ANTHROPIC_SERVICE_ACCOUNT_ID",
                "ANTHROPIC_WORKSPACE_ID",
            ],
            default_base_url: Some("https://api.anthropic.com"),
            base_url_env: &[],
        },
    ),
    (
        "azure",
        ProviderData {
            env: &["AZURE_OPENAI_API_KEY"],
            default_base_url: None,
            base_url_env: &["AZURE_OPENAI_BASE_URL", "AZURE_OPENAI_RESOURCE_NAME"],
        },
    ),
    (
        "baseten",
        ProviderData {
            env: &["BASETEN_API_KEY"],
            default_base_url: Some("https://inference.baseten.co/v1"),
            base_url_env: &[],
        },
    ),
    (
        "cerebras",
        ProviderData {
            env: &["CEREBRAS_API_KEY"],
            default_base_url: Some("https://api.cerebras.ai/v1"),
            base_url_env: &[],
        },
    ),
    (
        "cloudflare-ai-gateway",
        ProviderData {
            env: &[
                "CLOUDFLARE_API_KEY",
                "CLOUDFLARE_ACCOUNT_ID",
                "CLOUDFLARE_GATEWAY_ID",
            ],
            default_base_url: None,
            base_url_env: &["CLOUDFLARE_ACCOUNT_ID", "CLOUDFLARE_GATEWAY_ID"],
        },
    ),
    (
        "cloudflare-workers-ai",
        ProviderData {
            env: &["CLOUDFLARE_API_KEY", "CLOUDFLARE_ACCOUNT_ID"],
            default_base_url: None,
            base_url_env: &["CLOUDFLARE_ACCOUNT_ID"],
        },
    ),
    (
        "deepseek",
        ProviderData {
            env: &["DEEPSEEK_API_KEY"],
            default_base_url: Some("https://api.deepseek.com"),
            base_url_env: &[],
        },
    ),
    (
        "fireworks",
        ProviderData {
            env: &["FIREWORKS_API_KEY"],
            default_base_url: Some("https://api.fireworks.ai/inference"),
            base_url_env: &[],
        },
    ),
    (
        "github-copilot",
        ProviderData {
            env: &["COPILOT_GITHUB_TOKEN"],
            default_base_url: Some("https://api.individual.githubcopilot.com"),
            base_url_env: &[],
        },
    ),
    (
        "google",
        ProviderData {
            env: &["GEMINI_API_KEY"],
            default_base_url: Some("https://generativelanguage.googleapis.com/v1beta"),
            base_url_env: &[],
        },
    ),
    (
        "google-vertex",
        ProviderData {
            env: &[
                "GOOGLE_CLOUD_API_KEY",
                "GOOGLE_APPLICATION_CREDENTIALS",
                "GOOGLE_CLOUD_PROJECT",
                "GCLOUD_PROJECT",
                "GOOGLE_CLOUD_LOCATION",
            ],
            default_base_url: None,
            base_url_env: &[
                "GOOGLE_CLOUD_PROJECT",
                "GCLOUD_PROJECT",
                "GOOGLE_CLOUD_LOCATION",
            ],
        },
    ),
    (
        "groq",
        ProviderData {
            env: &["GROQ_API_KEY"],
            default_base_url: Some("https://api.groq.com/openai/v1"),
            base_url_env: &[],
        },
    ),
    (
        "huggingface",
        ProviderData {
            env: &["HF_TOKEN"],
            default_base_url: Some("https://router.huggingface.co/v1"),
            base_url_env: &[],
        },
    ),
    (
        "kimi-coding",
        ProviderData {
            env: &["KIMI_API_KEY"],
            default_base_url: Some("https://api.kimi.com/coding/v1"),
            base_url_env: &[],
        },
    ),
    (
        "meta",
        ProviderData {
            env: &["META_API_KEY"],
            default_base_url: Some("https://api.meta.ai/v1"),
            base_url_env: &[],
        },
    ),
    (
        "minimax",
        ProviderData {
            env: &["MINIMAX_API_KEY"],
            default_base_url: Some("https://api.minimax.io/anthropic"),
            base_url_env: &[],
        },
    ),
    (
        "minimax-cn",
        ProviderData {
            env: &["MINIMAX_CN_API_KEY"],
            default_base_url: Some("https://api.minimaxi.com/anthropic"),
            base_url_env: &[],
        },
    ),
    (
        "mistral",
        ProviderData {
            env: &["MISTRAL_API_KEY"],
            default_base_url: Some("https://api.mistral.ai"),
            base_url_env: &[],
        },
    ),
    (
        "moonshotai",
        ProviderData {
            env: &["MOONSHOT_API_KEY"],
            default_base_url: Some("https://api.moonshot.ai/v1"),
            base_url_env: &[],
        },
    ),
    (
        "moonshotai-cn",
        ProviderData {
            env: &["MOONSHOT_API_KEY"],
            default_base_url: Some("https://api.moonshot.cn/v1"),
            base_url_env: &[],
        },
    ),
    (
        "nvidia",
        ProviderData {
            env: &["NVIDIA_API_KEY"],
            default_base_url: Some("https://integrate.api.nvidia.com/v1"),
            base_url_env: &[],
        },
    ),
    (
        "openai",
        ProviderData {
            env: &["OPENAI_API_KEY"],
            default_base_url: Some("https://api.openai.com/v1"),
            base_url_env: &[],
        },
    ),
    (
        "openai-codex",
        ProviderData {
            env: &[],
            default_base_url: Some("https://chatgpt.com/backend-api"),
            base_url_env: &[],
        },
    ),
    (
        "opencode",
        ProviderData {
            env: &["OPENCODE_API_KEY"],
            default_base_url: None,
            base_url_env: &[],
        },
    ),
    (
        "opencode-go",
        ProviderData {
            env: &["OPENCODE_API_KEY"],
            default_base_url: None,
            base_url_env: &[],
        },
    ),
    (
        "openrouter",
        ProviderData {
            env: &["OPENROUTER_API_KEY"],
            default_base_url: Some("https://openrouter.ai/api/v1"),
            base_url_env: &[],
        },
    ),
    (
        "qwen-token-plan",
        ProviderData {
            env: &["QWEN_TOKEN_PLAN_API_KEY"],
            default_base_url: Some(
                "https://token-plan.ap-southeast-1.maas.aliyuncs.com/compatible-mode/v1",
            ),
            base_url_env: &[],
        },
    ),
    (
        "qwen-token-plan-cn",
        ProviderData {
            env: &["QWEN_TOKEN_PLAN_CN_API_KEY"],
            default_base_url: Some(
                "https://token-plan.cn-beijing.maas.aliyuncs.com/compatible-mode/v1",
            ),
            base_url_env: &[],
        },
    ),
    (
        "qwen-token-plan-individual",
        ProviderData {
            env: &["QWEN_TOKEN_PLAN_API_KEY"],
            default_base_url: Some(
                "https://token-plan.ap-southeast-1.maas.aliyuncs.com/compatible-mode/v1",
            ),
            base_url_env: &[],
        },
    ),
    (
        "radius",
        ProviderData {
            env: &["RADIUS_API_KEY"],
            default_base_url: Some("https://radius.pi.dev/v1"),
            base_url_env: &[],
        },
    ),
    (
        "together",
        ProviderData {
            env: &["TOGETHER_API_KEY"],
            default_base_url: Some("https://api.together.ai/v1"),
            base_url_env: &[],
        },
    ),
    (
        "typesafe",
        ProviderData {
            env: &["TYPESAFE_API_KEY"],
            default_base_url: None,
            base_url_env: &[],
        },
    ),
    (
        "vercel-ai-gateway",
        ProviderData {
            env: &["AI_GATEWAY_API_KEY"],
            default_base_url: Some("https://ai-gateway.vercel.sh"),
            base_url_env: &[],
        },
    ),
    (
        "xai",
        ProviderData {
            env: &["XAI_API_KEY"],
            default_base_url: Some("https://api.x.ai/v1"),
            base_url_env: &[],
        },
    ),
    (
        "xiaomi",
        ProviderData {
            env: &["XIAOMI_API_KEY"],
            default_base_url: Some("https://api.xiaomimimo.com/v1"),
            base_url_env: &[],
        },
    ),
    (
        "xiaomi-token-plan-ams",
        ProviderData {
            env: &["XIAOMI_TOKEN_PLAN_AMS_API_KEY"],
            default_base_url: Some("https://token-plan-ams.xiaomimimo.com/v1"),
            base_url_env: &[],
        },
    ),
    (
        "xiaomi-token-plan-cn",
        ProviderData {
            env: &["XIAOMI_TOKEN_PLAN_CN_API_KEY"],
            default_base_url: Some("https://token-plan-cn.xiaomimimo.com/v1"),
            base_url_env: &[],
        },
    ),
    (
        "xiaomi-token-plan-sgp",
        ProviderData {
            env: &["XIAOMI_TOKEN_PLAN_SGP_API_KEY"],
            default_base_url: Some("https://token-plan-sgp.xiaomimimo.com/v1"),
            base_url_env: &[],
        },
    ),
    (
        "zai",
        ProviderData {
            env: &["ZAI_API_KEY"],
            default_base_url: Some("https://api.z.ai/api/coding/paas/v4"),
            base_url_env: &[],
        },
    ),
    (
        "zai-coding-cn",
        ProviderData {
            env: &["ZAI_CODING_CN_API_KEY"],
            default_base_url: Some("https://open.bigmodel.cn/api/coding/paas/v4"),
            base_url_env: &[],
        },
    ),
];

/// The generated metadata for one provider, when the catalog records it.
pub fn provider_data(provider: &str) -> Option<&'static ProviderData> {
    PROVIDER_DATA
        .iter()
        .find(|(id, _)| *id == provider)
        .map(|(_, data)| data)
}

/// The env names and OAuth presence one route's native discovery reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeAuth {
    /// Environment names the resolver reads, in resolver order.
    pub env: &'static [&'static str],
    /// Whether the installed provider also offers an OAuth method.
    pub oauth: bool,
}

/// Display metadata for one provider, materialized without executing authentication.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProviderDefaults {
    /// Native discovery metadata, when the catalog records the provider.
    pub native_auth: Option<NativeAuth>,
    /// Fixed public endpoint, when one is known.
    pub default_base_url: Option<String>,
    /// Environment names a non-fixed endpoint is derived from, when the catalog names any.
    pub base_url_env: Option<Vec<String>>,
}

/// Return generated display metadata without executing authentication.
///
/// A consumer can install a newer pi-ai within the dependency range. An
/// unrecorded provider stays configurable without guessed auth metadata: only
/// the fixed public endpoint its own declaration states is answered, and a
/// templated endpoint (`https://{location}-aiplatform.googleapis.com`) is not.
pub fn provider_defaults_of(
    provider: &str,
    catalog_base_url: Option<&str>,
    catalog_oauth: bool,
) -> ProviderDefaults {
    let Some(data) = provider_data(provider) else {
        return ProviderDefaults {
            native_auth: None,
            default_base_url: catalog_base_url
                .filter(|url| !url.contains('{'))
                .map(ToOwned::to_owned),
            base_url_env: None,
        };
    };
    ProviderDefaults {
        native_auth: Some(NativeAuth {
            env: data.env,
            oauth: catalog_oauth,
        }),
        default_base_url: data.default_base_url.map(ToOwned::to_owned),
        base_url_env: (!data.base_url_env.is_empty()).then(|| {
            data.base_url_env
                .iter()
                .map(|name| (*name).to_string())
                .collect::<Vec<String>>()
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The upstream table this file translates, read verbatim.
    const UPSTREAM: &str = include_str!(
        "../../../../../deepseek-harness/packages/llm/llm-pi-ai/src/provider-data.generated.ts"
    );

    /// The body of one generated entry, from its `id`: { ... } line.
    fn generated_entries() -> Vec<(&'static str, &'static str)> {
        UPSTREAM
            .lines()
            .filter_map(|line| {
                let rest = line.strip_prefix("  '")?;
                let (id, body) = rest.split_once("': { ")?;
                let body = body
                    .strip_suffix(" },")
                    .or_else(|| body.strip_suffix(" }"))?;
                Some((id, body))
            })
            .collect()
    }

    /// One `name: ['A', 'B']` list, in written order.
    fn names(body: &str, key: &str) -> Vec<String> {
        let Some(start) = body.find(&format!("{key}: [")) else {
            return Vec::new();
        };
        let rest = &body[start + key.len() + 3..];
        let end = rest.find(']').expect("a generated list is closed");
        rest[..end]
            .split(", ")
            .filter(|name| !name.is_empty())
            .map(|name| name.trim_matches('\'').to_string())
            .collect()
    }

    /// One `name: 'value'` string.
    fn string(body: &str, key: &str) -> Option<String> {
        let start = body.find(&format!("{key}: '"))?;
        let rest = &body[start + key.len() + 3..];
        let end = rest.find('\'')?;
        Some(rest[..end].to_string())
    }

    #[test]
    fn the_table_carries_every_generated_provider_in_order() {
        let generated = generated_entries();
        assert_eq!(
            PROVIDER_DATA.len(),
            generated.len(),
            "provider count drifted from provider-data.generated.ts"
        );
        for ((id, data), (expected_id, body)) in PROVIDER_DATA.iter().zip(&generated) {
            assert_eq!(id, expected_id, "provider order drifted");

            let env: Vec<String> = data.env.iter().map(|name| (*name).to_string()).collect();
            assert_eq!(env, names(body, "env"), "{id}: env drifted");

            assert_eq!(
                data.default_base_url.map(ToOwned::to_owned),
                string(body, "defaultBaseURL"),
                "{id}: defaultBaseURL drifted"
            );

            let base_url_env: Vec<String> = data
                .base_url_env
                .iter()
                .map(|name| (*name).to_string())
                .collect();
            assert_eq!(
                base_url_env,
                names(body, "baseURLEnv"),
                "{id}: baseURLEnv drifted"
            );
        }
    }

    #[test]
    fn provider_env_names_are_pinned_by_the_upstream_generated_table() {
        assert_eq!(
            provider_data("deepseek").unwrap().default_base_url,
            Some("https://api.deepseek.com")
        );
        assert_eq!(
            provider_data("azure").unwrap().base_url_env,
            &["AZURE_OPENAI_BASE_URL", "AZURE_OPENAI_RESOURCE_NAME"]
        );
        assert_eq!(
            provider_data("opencode-go").unwrap().env,
            &["OPENCODE_API_KEY"]
        );
        assert!(provider_data("openai-codex").unwrap().env.is_empty());
    }

    #[test]
    fn unknown_provider_answers_only_a_fixed_catalog_endpoint() {
        let known = provider_defaults_of("deepseek", None, false);
        assert_eq!(
            known.native_auth.as_ref().unwrap().env,
            &["DEEPSEEK_API_KEY"]
        );
        assert_eq!(
            known.default_base_url.as_deref(),
            Some("https://api.deepseek.com")
        );
        assert_eq!(known.base_url_env, None);

        let templated = provider_defaults_of("acme", Some("https://{location}.acme.test"), false);
        assert!(templated.native_auth.is_none());
        assert_eq!(templated.default_base_url, None);

        let fixed = provider_defaults_of("acme", Some("https://acme.test/v1"), true);
        assert_eq!(
            fixed.default_base_url.as_deref(),
            Some("https://acme.test/v1")
        );
        assert!(fixed.native_auth.is_none());
    }
}
