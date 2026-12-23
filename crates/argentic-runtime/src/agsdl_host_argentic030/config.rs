use crate::agsdl_host_work_admission030::pointer_token030;
use crate::persistence::{failure, Result};
use argentic_harness::{
    config::Settings,
    providers::{
        reasoning_capability, AnthropicMessages, ChatCompletions, ChatOptions,
        ChatOutputTokenField, HttpClient, ModelName, OpenAiResponses, Provider,
        ReasoningCapability, ReasoningReplay,
    },
    tools::ShellNetwork,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, num::NonZeroU32, path::PathBuf, sync::Arc, time::Duration};
use url::Url;
use zeroize::Zeroizing;

/// Trusted host lookup, repeated for each session, reviewer and recovery.
/// The model includes its provider and optional variant. The URL is the final
/// protocol endpoint. None refuses the request without any environment fallback.
pub trait ProviderCredentials030: Send + Sync {
    fn credential<'a>(
        &'a self,
        model: &'a str,
        endpoint: &'a Url,
    ) -> futures::future::BoxFuture<'a, Option<Zeroizing<String>>>;
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArgenticConfig030 {
    #[serde(skip)]
    pub(super) credentials: Option<Arc<dyn ProviderCredentials030>>,
    providers: BTreeMap<String, ProviderConfig>,
    pub(super) default_model: Option<String>,
    pub(super) system_prompt: Option<String>,
    pub(super) append_system_prompt: Option<String>,
    pub(super) reviewer_model: Option<String>,
    #[serde(default = "person_available")]
    pub(super) person_review_available: bool,
    pub(super) shell_staging_directory: Option<PathBuf>,
    #[serde(default)]
    pub(super) shell_network: ShellNetwork,
    #[serde(default)]
    pub(super) defer_mcp_tools: Option<bool>,
    pub(super) max_run_provider_requests: Option<NonZeroU32>,
    pub(super) stop_cleanup_ms: Option<NonZeroU32>,
    #[serde(default = "empty_settings")]
    settings: Value,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ProviderConfig {
    protocol: Protocol,
    base_url: String,
    api_key_env: Option<String>,
    reasoning_catalog: Option<String>,
    models: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt_caching: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    context_window_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_context_window_tokens: BTreeMap<String, u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream_idle_timeout_ms: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning_replay: Option<ReasoningReplay>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_reasoning_replay: BTreeMap<String, ReasoningReplay>,
    #[serde(skip_serializing_if = "Option::is_none")]
    strip_inline_think: Option<bool>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_strip_inline_think: BTreeMap<String, bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt_cache_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_token_field: Option<ChatOutputTokenField>,
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    top_p: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    seed: Option<i64>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    extra_body: Map<String, Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_chat_options: BTreeMap<String, ChatOptions>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Protocol {
    ChatCompletions,
    AnthropicMessages,
    #[serde(rename = "openai-responses")]
    OpenAiResponses,
}

fn person_available() -> bool {
    true
}

fn empty_settings() -> Value {
    json!({})
}

fn config_error(message: &str) -> crate::persistence::dto::EngineFailure {
    failure("ARGENTIC_PROVIDER_CONFIG", "providers", message)
}

pub(super) fn screened_credential(credential: Option<&str>) -> Option<String> {
    credential
        .filter(|value| value.len() >= argentic_harness::providers::MIN_SCREENED_CREDENTIAL_BYTES)
        .map(str::to_owned)
}

pub(super) fn invalid_model(pointer: &str) -> crate::persistence::dto::EngineFailure {
    failure(
        "MODEL_UNAVAILABLE",
        pointer,
        "Select a configured Argentic provider/model or provider/model#variant",
    )
}

impl ProviderConfig {
    fn reasoning_replay(&self, model: &ModelName) -> ReasoningReplay {
        self.model_reasoning_replay
            .get(configured_model_name(model).as_ref())
            .copied()
            .or(self.reasoning_replay)
            .unwrap_or_default()
    }

    fn chat_options(&self, model: Option<&ModelName>) -> ChatOptions {
        let mut options = ChatOptions {
            temperature: self.temperature,
            top_p: self.top_p,
            seed: self.seed,
            extra_body: self.extra_body.clone(),
        };
        if let Some(overrides) = model.and_then(|model| {
            self.model_chat_options
                .get(configured_model_name(model).as_ref())
        }) {
            options.temperature = overrides.temperature.or(options.temperature);
            options.top_p = overrides.top_p.or(options.top_p);
            options.seed = overrides.seed.or(options.seed);
            options.extra_body.extend(overrides.extra_body.clone());
        }
        options
    }

    fn catalog<'a>(&'a self, provider_id: &'a str) -> &'a str {
        self.reasoning_catalog
            .as_deref()
            .unwrap_or(match self.protocol {
                Protocol::ChatCompletions => provider_id,
                Protocol::AnthropicMessages => AnthropicMessages::REASONING_CATALOG,
                Protocol::OpenAiResponses => "openai",
            })
    }

    fn capability(&self, id: &str, model: &str) -> Result<Option<&'static ReasoningCapability>> {
        let catalog = self.catalog(id);
        match self.protocol {
            Protocol::AnthropicMessages => AnthropicMessages::reasoning_capability(catalog, model)
                .map_err(|error| {
                    failure(
                        "ARGENTIC_PROVIDER_CONFIG",
                        &format!("/providers/{}/reasoningCatalog", pointer_token030(id)),
                        &error.to_string(),
                    )
                }),
            _ => reasoning_capability(catalog, model)
                .map_err(|_| config_error("Argentic reasoning catalogue is unavailable")),
        }
    }

    fn endpoint(&self, host_credentials: bool) -> Result<Url> {
        let mut endpoint =
            Url::parse(&self.base_url).map_err(|_| config_error("Invalid provider base URL"))?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(config_error(
                "Expected an HTTP(S) base URL without credentials, query or fragment",
            ));
        }
        if host_credentials || self.api_key_env.is_some() {
            argentic_harness::providers::validate_credential_endpoint(&endpoint)
                .map_err(|error| config_error(&error.to_string()))?;
        }
        let mut path = endpoint
            .path_segments_mut()
            .map_err(|_| config_error("Invalid provider base URL"))?;
        path.pop_if_empty();
        match self.protocol {
            Protocol::ChatCompletions => path.extend(["chat", "completions"]),
            Protocol::AnthropicMessages => path.extend(["v1", "messages"]),
            Protocol::OpenAiResponses => path.push("responses"),
        };
        drop(path);
        Ok(endpoint)
    }
}

impl ArgenticConfig030 {
    pub(super) fn stop_cleanup_ms(&self) -> u32 {
        self.stop_cleanup_ms.map_or(5_000, NonZeroU32::get)
    }

    pub(super) fn protocol_label(&self, model: &ModelName) -> &'static str {
        match self
            .providers
            .get(model.provider())
            .map(|provider| &provider.protocol)
        {
            Some(Protocol::ChatCompletions) => "Chat Completions",
            Some(Protocol::AnthropicMessages) => "Anthropic Messages",
            Some(Protocol::OpenAiResponses) => "OpenAI Responses",
            None => "Provider",
        }
    }

    pub(super) fn validate(&self) -> Result<Settings> {
        if self.providers.is_empty() {
            return Err(config_error("Configure at least one Argentic provider"));
        }
        for (id, provider) in &self.providers {
            if self.credentials.is_some() && provider.api_key_env.is_some() {
                return Err(config_error(
                    "Host credentials cannot be combined with apiKeyEnv",
                ));
            }
            provider.endpoint(self.credentials.is_some())?;
            if provider.prompt_caching == Some(true)
                && !matches!(provider.protocol, Protocol::AnthropicMessages)
            {
                return Err(config_error("promptCaching requires anthropic-messages"));
            }
            if !matches!(provider.protocol, Protocol::ChatCompletions)
                && (provider.reasoning_replay.is_some()
                    || !provider.model_reasoning_replay.is_empty())
            {
                return Err(config_error(
                    "Reasoning replay settings require chat-completions",
                ));
            }
            if matches!(provider.protocol, Protocol::ChatCompletions) {
                for options in std::iter::once(&provider.chat_options(None))
                    .chain(provider.model_chat_options.values())
                {
                    options
                        .validate()
                        .map_err(|error| config_error(&error.to_string()))?;
                }
            } else if provider.output_token_field.is_some()
                || provider.temperature.is_some()
                || provider.top_p.is_some()
                || provider.seed.is_some()
                || !provider.extra_body.is_empty()
                || !provider.model_chat_options.is_empty()
            {
                return Err(config_error(
                    "Chat request options require chat-completions",
                ));
            }
            if let Some(key) = &provider.prompt_cache_key {
                if !matches!(provider.protocol, Protocol::OpenAiResponses) {
                    return Err(config_error("promptCacheKey requires openai-responses"));
                }
                if key.trim().is_empty() || key.len() > 64 {
                    return Err(config_error("promptCacheKey must contain 1 to 64 bytes"));
                }
            }
            if provider.context_window_tokens == Some(0) {
                return Err(config_error(
                    "Provider contextWindowTokens must be positive",
                ));
            }
            if provider.models.is_empty()
                || provider
                    .api_key_env
                    .as_ref()
                    .is_some_and(|name| name.is_empty() || name.contains(['=', '\0']))
            {
                return Err(config_error(
                    "Provider models and credential environment variable names must be nonempty",
                ));
            }
            let mut seen = std::collections::HashSet::new();
            for model in &provider.models {
                let full = format!("{id}/{model}");
                let parsed: ModelName = full
                    .parse()
                    .map_err(|_| config_error("Invalid configured model name"))?;
                if parsed.provider() != id || !seen.insert(model) {
                    return Err(config_error("Invalid provider id or duplicate model name"));
                }
                provider.capability(id, parsed.model())?;
            }
            if provider
                .model_context_window_tokens
                .iter()
                .any(|(model, window)| *window == 0 || !seen.contains(model))
            {
                return Err(config_error(
                    "Each modelContextWindowTokens entry must name a configured model and have a positive window",
                ));
            }
            if provider
                .model_strip_inline_think
                .keys()
                .any(|model| !seen.contains(model))
            {
                return Err(config_error(
                    "Each modelStripInlineThink entry must name a configured model",
                ));
            }
            if provider
                .model_reasoning_replay
                .keys()
                .any(|model| !seen.contains(model))
            {
                return Err(config_error(
                    "Each modelReasoningReplay entry must name a configured model",
                ));
            }
            if provider
                .model_chat_options
                .keys()
                .any(|model| !seen.contains(model))
            {
                return Err(config_error(
                    "Each modelChatOptions entry must name a configured model",
                ));
            }
        }
        if let Some(name) = &self.default_model {
            if !self.catalogue()?.iter().any(|model| model["name"] == *name) {
                return Err(config_error(
                    "The default model must be a configured provider/model",
                ));
            }
        }
        if let Some(name) = &self.reviewer_model {
            if !self.catalogue()?.iter().any(|model| model["name"] == *name) {
                return Err(invalid_model("/reviewerModel"));
            }
        }
        if self
            .shell_staging_directory
            .as_ref()
            .is_some_and(|path| !path.is_absolute() || !path.is_dir())
        {
            return Err(failure(
                "HARNESS_SETTINGS",
                "/shellStagingDirectory",
                "Expected an existing absolute shell staging directory",
            ));
        }
        let empty = empty_settings();
        let settings = Settings::resolve(&self.settings, &empty, &empty)
            .map_err(|detail| failure("HARNESS_SETTINGS", "/settings", &detail))?;
        if self
            .providers
            .values()
            .any(|p| matches!(p.protocol, Protocol::OpenAiResponses))
        {
            validate_responses_limits(&settings, "/settings")?;
        }
        Ok(settings)
    }

    pub(super) fn catalogue(&self) -> Result<Vec<Value>> {
        let mut models = Vec::new();
        for (id, provider) in &self.providers {
            for name in &provider.models {
                let full = format!("{id}/{name}");
                let model: ModelName = full
                    .parse()
                    .map_err(|_| config_error("Invalid configured model name"))?;
                let capability = provider.capability(id, model.model())?;
                models.push(json!({"name":full,"efforts":capability.map(|c| c.efforts.as_slice()).unwrap_or_default(),
                    "defaultEffort":capability.map(|c| &c.default_effort)}));
            }
        }
        Ok(models)
    }

    pub(super) fn fingerprint(&self) -> Result<String> {
        let legacy = (&self.providers, &self.settings);
        let bytes = match (
            &self.default_model,
            &self.shell_staging_directory,
            self.shell_network,
        ) {
            (name, path, ShellNetwork::Intercept) => {
                serde_json::to_vec(&(legacy.0, legacy.1, name, path, self.shell_network))?
            }
            (name, Some(path), ShellNetwork::Blanket) => {
                serde_json::to_vec(&(legacy.0, legacy.1, name, path))?
            }
            (Some(name), None, ShellNetwork::Blanket) => {
                serde_json::to_vec(&(legacy.0, legacy.1, name))?
            }
            (None, None, ShellNetwork::Blanket) => serde_json::to_vec(&legacy)?,
        };
        let bytes = if self.reviewer_model.is_some() || !self.person_review_available {
            serde_json::to_vec(&(bytes, &self.reviewer_model, self.person_review_available))?
        } else {
            bytes
        };
        // Preserve existing fingerprints and distinguish authenticated host
        // sessions from identical configurations that send no credential.
        let bytes = if self.credentials.is_some() {
            serde_json::to_vec(&(bytes, "hostCredentials"))?
        } else {
            bytes
        };
        let bytes = match self.defer_mcp_tools {
            Some(true) => serde_json::to_vec(&(bytes, "deferMcpTools"))?,
            Some(false) => serde_json::to_vec(&(bytes, "directMcpTools"))?,
            None => bytes,
        };
        let bytes = if let Some(limit) = self.max_run_provider_requests {
            serde_json::to_vec(&(bytes, "maxRunProviderRequests", limit))?
        } else {
            bytes
        };
        let bytes = if let Some(limit) = self.stop_cleanup_ms {
            serde_json::to_vec(&(bytes, "stopCleanupMs", limit))?
        } else {
            bytes
        };
        let bytes = if self.system_prompt.is_some() || self.append_system_prompt.is_some() {
            serde_json::to_vec(&(
                bytes,
                "systemPrompt",
                &self.system_prompt,
                &self.append_system_prompt,
            ))?
        } else {
            bytes
        };
        Ok(format!("sha256:{:x}", Sha256::digest(bytes)))
    }

    pub(super) fn settings(&self, settings: &Value, pointer: &str) -> Result<Settings> {
        if settings.get("recoverTextualToolCalls").is_some() {
            return Err(failure(
                "HARNESS_SETTINGS",
                &format!("{pointer}/recoverTextualToolCalls"),
                "recoverTextualToolCalls must be set by the host or user",
            ));
        }
        Settings::resolve(&self.settings, &empty_settings(), settings).map_err(|_| {
            failure(
                "HARNESS_SETTINGS",
                pointer,
                "Invalid Argentic settings or a limit exceeds the host ceiling",
            )
        })
    }

    pub(super) fn strip_inline_think(&self, model: &ModelName) -> bool {
        self.providers
            .get(model.provider())
            .is_some_and(|provider| {
                provider
                    .model_strip_inline_think
                    .get(configured_model_name(model).as_ref())
                    .copied()
                    .or(provider.strip_inline_think)
                    .unwrap_or(false)
            })
    }

    pub(super) fn settings_for_model(
        &self,
        model: &ModelName,
        settings: &Value,
        pointer: &str,
    ) -> Result<Settings> {
        let settings = self.settings(settings, pointer)?;
        if self
            .providers
            .get(model.provider())
            .is_some_and(|provider| matches!(provider.protocol, Protocol::OpenAiResponses))
        {
            validate_responses_limits(&settings, pointer)?;
        }
        Ok(settings)
    }

    pub(super) async fn provider(
        &self,
        model: &ModelName,
        http: HttpClient,
    ) -> Result<(Arc<dyn Provider>, Option<Zeroizing<String>>)> {
        let provider = self
            .providers
            .get(model.provider())
            .ok_or_else(|| invalid_model("model"))?;
        let endpoint = provider.endpoint(self.credentials.is_some())?;
        let key = match (&self.credentials, &provider.api_key_env) {
            (Some(source), None) => {
                let name = configured_model_name(model);
                if !provider.models.iter().any(|entry| entry == name.as_ref()) {
                    return Err(invalid_model("model"));
                }
                let full_name = format!("{}/{}", model.provider(), name);
                source.credential(&full_name, &endpoint).await
            }
            (None, Some(name)) => std::env::var(name).ok().map(Zeroizing::new),
            (None, None) => None,
            (Some(_), Some(_)) => return Err(config_error("Ambiguous provider credentials")),
        };
        if (self.credentials.is_some() || provider.api_key_env.is_some())
            && key.as_deref().is_none_or(|value| value.trim().is_empty())
        {
            return Err(config_error(
                "The configured provider credential is unavailable",
            ));
        }
        let id = model.provider();
        let credential = key.as_deref().map(String::as_str);
        let map_error = |_| config_error("Cannot initialize the configured provider or credential");
        let idle_timeout = provider
            .stream_idle_timeout_ms
            .map(|ms| Duration::from_millis(u64::from(ms.get())));
        let client: Arc<dyn Provider> = match provider.protocol {
            Protocol::ChatCompletions => {
                let mut client = ChatCompletions::with_http_client(id, endpoint, credential, http)
                    .map_err(map_error)?
                    .with_reasoning_replay(provider.reasoning_replay(model))
                    .with_output_token_field(provider.output_token_field.unwrap_or_default())
                    .with_options(provider.chat_options(Some(model)))
                    .map_err(|error| config_error(&error.to_string()))?
                    .with_attempt_effort_fallback();
                if let Some(timeout) = idle_timeout {
                    client = client.with_stream_idle_timeout(timeout);
                }
                Arc::new(client)
            }
            Protocol::AnthropicMessages => {
                let mut client =
                    AnthropicMessages::with_http_client(id, endpoint, credential, http)
                        .map_err(map_error)?
                        .with_reasoning_catalog(provider.catalog(id))
                        .with_prompt_caching(provider.prompt_caching.unwrap_or(true))
                        .with_attempt_effort_fallback();
                if let Some(timeout) = idle_timeout {
                    client = client.with_stream_idle_timeout(timeout);
                }
                Arc::new(client)
            }
            Protocol::OpenAiResponses => {
                let mut client = OpenAiResponses::with_http_client(id, endpoint, credential, http)
                    .map_err(map_error)?
                    .with_attempt_effort_fallback();
                if let Some(timeout) = idle_timeout {
                    client = client.with_stream_idle_timeout(timeout);
                }
                if let Some(key) = &provider.prompt_cache_key {
                    client = client.with_prompt_cache_key(key);
                }
                Arc::new(client)
            }
        };
        Ok((client, key))
    }

    pub(super) fn reviewer_effort(&self, model: &ModelName) -> Option<&'static str> {
        let provider = self.providers.get(model.provider())?;
        match provider.capability(model.provider(), model.model()).ok()? {
            Some(capability) => ["minimal", "low"].into_iter().find(|effort| {
                capability
                    .efforts
                    .iter()
                    .any(|supported| supported.as_str() == *effort)
            }),
            None if matches!(provider.protocol, Protocol::AnthropicMessages) => None,
            None => Some("low"),
        }
    }

    pub(super) fn context_window(&self, model: &ModelName) -> Option<u32> {
        let provider = self.providers.get(model.provider())?;
        provider
            .model_context_window_tokens
            .get(configured_model_name(model).as_ref())
            .copied()
            .or(provider.context_window_tokens)
    }
}

fn configured_model_name(model: &ModelName) -> std::borrow::Cow<'_, str> {
    match model.variant() {
        Some(variant) => std::borrow::Cow::Owned(format!("{}#{variant}", model.model())),
        None => std::borrow::Cow::Borrowed(model.model()),
    }
}

fn validate_responses_limits(settings: &Settings, pointer: &str) -> Result<()> {
    for key in ["maxOutputTokens", "maxTotalTokens"] {
        if settings
            .get(key)
            .is_some_and(|(value, _)| value < OpenAiResponses::MIN_OUTPUT_TOKENS)
        {
            return Err(failure(
                "HARNESS_SETTINGS",
                &format!("{pointer}/{key}"),
                &format!(
                    "OpenAI Responses requires {key} of at least {}",
                    OpenAiResponses::MIN_OUTPUT_TOKENS
                ),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Vault(std::sync::Mutex<Option<String>>);

    impl ProviderCredentials030 for Vault {
        fn credential<'a>(
            &'a self,
            model: &'a str,
            endpoint: &'a Url,
        ) -> futures::future::BoxFuture<'a, Option<Zeroizing<String>>> {
            Box::pin(async move {
                assert_eq!(model, "local/model#fast");
                assert_eq!(
                    endpoint.as_str(),
                    "https://provider.test/v1/chat/completions"
                );
                self.0.lock().unwrap().clone().map(Zeroizing::new)
            })
        }
    }

    #[tokio::test]
    async fn host_credentials_are_scoped_refreshed_and_required() {
        let config: ArgenticConfig030 = serde_json::from_value(json!({"providers":{"local":{
            "protocol":"chat-completions","baseUrl":"https://provider.test/v1",
            "models":["model#fast"]
        }}}))
        .unwrap();
        let public = config.fingerprint().unwrap();
        let vault = Arc::new(Vault(Default::default()));
        let adapter =
            super::super::ArgenticAdapter030::with_credentials(config, vault.clone()).unwrap();
        let config = &adapter.0;
        let fingerprint = config.fingerprint().unwrap();
        assert_ne!(public, fingerprint);
        let http = HttpClient::for_counted_run().unwrap();
        let model = "local/model#fast".parse().unwrap();
        for value in [
            Some("fixture-first"),
            Some("fixture-renewed"),
            None,
            Some(" "),
        ] {
            *vault.0.lock().unwrap() = value.map(String::from);
            let result = config.provider(&model, http.clone()).await;
            if value.is_some_and(|v| !v.trim().is_empty()) {
                assert_eq!(result.unwrap().1.as_deref().map(String::as_str), value);
            } else {
                assert!(result.is_err());
            }
            assert_eq!(config.fingerprint().unwrap(), fingerprint);
        }
        let other = "local/model".parse().unwrap();
        assert!(config.provider(&other, http).await.is_err());
    }

    #[test]
    fn host_credentials_reject_mixed_sources_and_insecure_destinations() {
        for (url, env) in [
            ("http://provider.test", None),
            ("https://provider.test", Some("TEST_KEY")),
        ] {
            let config = serde_json::from_value(json!({"providers":{"local":{
                "protocol":"chat-completions","baseUrl":url,"models":["model"],"apiKeyEnv":env
            }}}))
            .unwrap();
            assert!(super::super::ArgenticAdapter030::with_credentials(
                config,
                Arc::new(Vault(Default::default()))
            )
            .is_err());
        }
    }

    #[test]
    fn provider_credentials_require_encrypted_or_loopback_transport() {
        for protocol in ["chat-completions", "anthropic-messages", "openai-responses"] {
            for (url, accepted) in [
                ("https://provider.test", true),
                ("http://127.0.0.2:8042", true),
                ("http://[::1]:8042", true),
                ("http://localhost:8042", true),
                ("http://provider.test", false),
                ("http://localhost.provider.test", false),
                ("http://192.0.2.1:8042", false),
            ] {
                let mut value = json!({"providers":{"upstream":{
                    "protocol":protocol, "baseUrl":url, "models":["model"]
                }}});
                let public: ArgenticConfig030 = serde_json::from_value(value.clone()).unwrap();
                public.validate().unwrap();
                value["providers"]["upstream"]["apiKeyEnv"] = json!("TEST_PROVIDER_KEY");
                let private: ArgenticConfig030 = serde_json::from_value(value).unwrap();
                assert_eq!(private.validate().is_ok(), accepted, "{protocol} at {url}");
            }
        }
    }

    #[test]
    fn chat_options_merge_exact_model_overrides_and_validate_configuration() {
        let value = json!({"providers":{"local":{
            "protocol":"chat-completions",
            "baseUrl":"http://127.0.0.1:8000/v1",
            "models":["model","model#fast"],
            "outputTokenField":"max_tokens",
            "temperature":0.2,"topP":0.7,"seed":32,
            "extraBody":{"top_k":10,"min_p":0.1},
            "modelChatOptions":{"model#fast":{"temperature":0,"seed":0,"extraBody":{"top_k":5}}}
        }}});
        let config: ArgenticConfig030 = serde_json::from_value(value.clone()).unwrap();
        config.validate().unwrap();
        let provider = &config.providers["local"];
        let baseline = provider.chat_options(Some(&"local/model".parse().unwrap()));
        assert_eq!(baseline.temperature, Some(0.2));
        assert_eq!(baseline.seed, Some(32));
        assert_eq!(baseline.extra_body["top_k"], 10);
        let fast = provider.chat_options(Some(&"local/model#fast".parse().unwrap()));
        assert_eq!(fast.temperature, Some(0.0));
        assert_eq!(fast.seed, Some(0));
        assert_eq!(fast.top_p, Some(0.7));
        assert_eq!(fast.extra_body["top_k"], 5);
        assert_eq!(fast.extra_body["min_p"], 0.1);
        for (field, invalid_value) in [
            ("modelChatOptions", json!({"unknown":{"temperature":0}})),
            ("modelChatOptions", json!({"model":{"topP":3}})),
            ("extraBody", json!({"stream":false})),
            ("protocol", json!("openai-responses")),
        ] {
            let mut invalid = value.clone();
            invalid["providers"]["local"][field] = invalid_value;
            let config: ArgenticConfig030 = serde_json::from_value(invalid).unwrap();
            assert_eq!(
                config.validate().unwrap_err().code,
                "ARGENTIC_PROVIDER_CONFIG"
            );
        }
    }

    #[test]
    fn model_reasoning_replay_overrides_the_provider_mode() {
        let value = json!({"providers":{"local":{
            "protocol":"chat-completions",
            "baseUrl":"http://127.0.0.1:8000/v1",
            "models":["Qwen/Qwen3-8B","Qwen/Qwen3-8B#plain"],
            "reasoningReplay":"reasoning_content",
            "modelReasoningReplay":{"Qwen/Qwen3-8B#plain":"off"},
            "streamIdleTimeoutMs":2500
        }}});
        let config: ArgenticConfig030 = serde_json::from_value(value.clone()).unwrap();
        config.validate().unwrap();
        let provider = &config.providers["local"];
        assert_eq!(provider.stream_idle_timeout_ms.unwrap().get(), 2500);
        assert_eq!(
            provider.reasoning_replay(&"local/Qwen/Qwen3-8B".parse().unwrap()),
            ReasoningReplay::ReasoningContent
        );
        assert_eq!(
            provider.reasoning_replay(&"local/Qwen/Qwen3-8B#plain".parse().unwrap()),
            ReasoningReplay::Off
        );

        for (field, invalid_value) in [
            ("modelReasoningReplay", json!({"unknown":"reasoning"})),
            ("protocol", json!("openai-responses")),
            ("promptCacheKey", json!("wrong-protocol")),
        ] {
            let mut value = value.clone();
            value["providers"]["local"][field] = invalid_value;
            let config: ArgenticConfig030 = serde_json::from_value(value).unwrap();
            assert_eq!(
                config.validate().unwrap_err().code,
                "ARGENTIC_PROVIDER_CONFIG"
            );
        }
    }
}
