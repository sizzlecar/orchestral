//! OpenAI-compatible HTTP adapter for the canonical Orchestral Model Protocol.

mod continuation;
mod endpoint;
pub use endpoint::{discover_model_metadata, discover_models, DiscoveredModel, OpenAiEndpoint};
mod reasoning;
pub use reasoning::{
    OpenAiReasoningCapabilities, OpenAiReasoningControl, OpenAiReasoningEffort,
    OpenAiThinkingCapability,
};
mod sampling;
pub use sampling::OpenAiSamplingConfig;
mod responses;
mod tool_result;
mod tool_schema;
mod vision;
pub use tool_result::OpenAiToolResultFormat;

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::BoxStream;
use futures_util::{stream, StreamExt};
use orchestral_core::agent_protocol::wire::Digest;
use orchestral_core::config::ReasoningPreference;
use orchestral_core::model_protocol::{
    ModelBackend, ModelCapabilities, ModelContent, ModelContextEstimate, ModelDescriptor,
    ModelError, ModelErrorCode, ModelEvent, ModelEventId, ModelFinishReason, ModelMessage,
    ModelReasoningCapabilities, ModelRequest, ModelRequestId, ModelRole, ModelStream,
    ModelStreamEvent, ModelTokenAccounting, ModelTokenMeter, ModelTokenMeterDescriptor,
    ModelToolCallId, ModelToolDefinition, ModelUsage,
};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio_util::sync::CancellationToken;

/// Wire protocol for an OpenAI-compatible service. An official OpenAI base
/// selects Responses; other bases select Chat Completions unless overridden.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpenAiApi {
    ChatCompletions,
    Responses,
}

#[derive(Clone)]
pub struct OpenAiCompatibleConfig {
    pub backend_id: String,
    pub endpoint: String,
    /// Bearer credential. An empty string explicitly selects unauthenticated HTTP.
    pub api_key: String,
    pub model: String,
    pub temperature: f32,
    pub default_max_output_tokens: u64,
    pub max_context_tokens: Option<u64>,
    /// Maximum time without response activity. Streaming generations have no
    /// total deadline and may legitimately run longer than this duration.
    pub timeout: Duration,
    pub structured_output: bool,
    pub max_buffered_events: usize,
}

impl OpenAiCompatibleConfig {
    pub fn validate(&self) -> Result<(), ModelError> {
        if self.backend_id.trim().is_empty()
            || self.endpoint.trim().is_empty()
            || self.model.trim().is_empty()
            || !(0.0..=2.0).contains(&self.temperature)
            || self.default_max_output_tokens == 0
            || self.max_buffered_events == 0
            || self.timeout.is_zero()
        {
            return Err(ModelError::invalid_request(
                "invalid OpenAI-compatible ModelBackend configuration",
            ));
        }
        OpenAiEndpoint::parse(&self.endpoint)?;
        Ok(())
    }
}

pub struct OpenAiCompatibleBackend {
    client: Client,
    config: OpenAiCompatibleConfig,
    sampling: OpenAiSamplingConfig,
    reasoning: Option<OpenAiReasoningControl>,
    tool_result_format: OpenAiToolResultFormat,
    api: OpenAiApi,
}

impl OpenAiCompatibleBackend {
    /// Build an adapter with YAML tool-result text. Select `Json` explicitly
    /// when retaining the encoding identity of an earlier JSON-configured Run.
    pub fn new(config: OpenAiCompatibleConfig) -> Result<Self, ModelError> {
        config.validate()?;
        let api = OpenAiEndpoint::parse(&config.endpoint)?.default_api();
        let client = Client::builder()
            .connect_timeout(config.timeout.min(Duration::from_secs(30)))
            .read_timeout(config.timeout)
            .build()
            .map_err(|error| ModelError::new(ModelErrorCode::Internal, error.to_string()))?;
        Ok(Self {
            client,
            config,
            sampling: OpenAiSamplingConfig::default(),
            reasoning: None,
            tool_result_format: OpenAiToolResultFormat::default(),
            api,
        })
    }

    /// Override the service default, including Responses-compatible proxies.
    pub fn with_api(mut self, api: OpenAiApi) -> Self {
        self.api = api;
        self
    }

    fn continuation_namespace(&self) -> &'static str {
        match self.api {
            OpenAiApi::ChatCompletions => continuation::NAMESPACE,
            OpenAiApi::Responses => responses::NAMESPACE,
        }
    }

    /// Select explicit sampling parameters without changing omitted defaults.
    pub fn with_sampling(mut self, sampling: OpenAiSamplingConfig) -> Result<Self, ModelError> {
        sampling.validate()?;
        self.sampling = sampling;
        Ok(self)
    }

    /// Select an explicit reasoning request. None retains the endpoint default;
    /// model support is declared by discovery or validated by the service.
    pub fn with_reasoning_control(mut self, control: Option<OpenAiReasoningControl>) -> Self {
        self.reasoning = control;
        self
    }

    /// Apply provider-neutral reasoning through the OpenAI-compatible protocol.
    pub fn with_reasoning_preference(
        mut self,
        preference: ReasoningPreference,
    ) -> Result<Self, ModelError> {
        self.reasoning = OpenAiReasoningControl::from_preference(&preference)?;
        if self.api == OpenAiApi::Responses {
            responses::validate_reasoning(self.reasoning.as_ref())?;
        }
        Ok(self)
    }

    /// Select the text encoding of complete ToolResult envelopes. Canonical
    /// messages stay unchanged; this also applies to earlier session history.
    /// Run recovery remains bound to the original encoding identity.
    pub fn with_tool_result_format(mut self, format: OpenAiToolResultFormat) -> Self {
        self.tool_result_format = format;
        self
    }

    fn build_request_body(&self, request: &ModelRequest) -> Result<Value, ModelError> {
        if self.api == OpenAiApi::Responses {
            return responses::request_body(self, request);
        }
        if request.tool_calls_suppressed() {
            return Err(ModelError::new(
                ModelErrorCode::Unsupported,
                "tool suppression is not advertised by this backend",
            ));
        }
        let mut body = Map::new();
        body.insert("model".to_owned(), Value::String(self.config.model.clone()));
        body.insert(
            "messages".to_owned(),
            Value::Array(encode_messages(&request.messages, self.tool_result_format)?),
        );
        body.insert("stream".to_owned(), Value::Bool(true));
        body.insert("stream_options".to_owned(), json!({"include_usage": true}));
        body.insert("temperature".to_owned(), json!(self.config.temperature));
        let sampling = serde_json::to_value(&self.sampling)
            .map_err(|error| ModelError::invalid_request(error.to_string()))?;
        if let Value::Object(sampling) = sampling {
            body.extend(sampling);
        }
        match &self.reasoning {
            Some(OpenAiReasoningControl::Effort(effort)) => {
                if effort.as_str().trim().is_empty() {
                    return Err(ModelError::invalid_request(
                        "reasoning effort must be non-empty",
                    ));
                }
                body.insert("reasoning_effort".to_owned(), json!(effort));
            }
            Some(OpenAiReasoningControl::Thinking(enabled)) => {
                body.insert(
                    "chat_template_kwargs".to_owned(),
                    json!({"enable_thinking": enabled}),
                );
            }
            None => {}
        }
        body.insert(
            "max_tokens".to_owned(),
            json!(request
                .max_output_tokens
                .unwrap_or(self.config.default_max_output_tokens)),
        );
        if !request.tools.is_empty() {
            body.insert(
                "tools".to_owned(),
                Value::Array(
                    request
                        .tools
                        .iter()
                        .map(|tool| {
                            Ok(json!({
                                "type": "function",
                                "function": {
                                    "name": tool.name,
                                    "description": tool.description,
                                    "parameters": tool_schema::parameters(&tool.input_schema)?,
                                }
                            }))
                        })
                        .collect::<Result<Vec<_>, ModelError>>()?,
                ),
            );
            body.insert("tool_choice".to_owned(), Value::String("auto".to_owned()));
        }
        if let Some(schema) = &request.output_schema {
            if !self.config.structured_output {
                return Err(ModelError::new(
                    ModelErrorCode::Unsupported,
                    "this OpenAI-compatible endpoint does not advertise structured output",
                ));
            }
            body.insert(
                "response_format".to_owned(),
                json!({
                    "type": "json_schema",
                    "json_schema": {
                        "name": "orchestral_response",
                        "strict": true,
                        "schema": schema,
                    }
                }),
            );
        }
        Ok(Value::Object(body))
    }

    fn input_wire_size(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<(u64, u64), ModelError> {
        let request = ModelRequest {
            request_id: ModelRequestId::new("token-meter"),
            messages: messages.to_vec(),
            tools: tools.to_vec(),
            output_schema: None,
            max_output_tokens: None,
            extensions: BTreeMap::new(),
        };
        let body = self.build_request_body(&request)?;
        let wire_bytes = serde_json::to_vec(&body)
            .map_err(|error| ModelError::invalid_request(error.to_string()))?
            .len() as u64;
        let framing = 64_u64
            .saturating_add((messages.len() as u64).saturating_mul(16))
            .saturating_add((tools.len() as u64).saturating_mul(32));
        Ok((wire_bytes, framing))
    }
}

// A planning heuristic for mixed prose, code, and tool JSON. This is not a
// tokenizer and cannot certify a context-window or resource limit.
const CONTEXT_ESTIMATE_BYTES_PER_TOKEN: u64 = 3;

impl ModelTokenMeter for OpenAiCompatibleBackend {
    fn historical_transport_overhead(
        &self,
        _: &[ModelMessage],
        _: &[ModelToolDefinition],
        outputs: &[(&ModelMessage, u64)],
    ) -> u64 {
        if self.api != OpenAiApi::Responses {
            return 0;
        }
        outputs.iter().fold(0u64, |sum, (message, tokens)| {
            sum.saturating_add(responses::transport_overhead(message, *tokens))
        })
    }

    fn supports_observed_prefix_estimation(&self) -> bool {
        true
    }

    fn meter_descriptor(&self) -> ModelTokenMeterDescriptor {
        let config = (
            &self.config.model,
            self.config.temperature.to_bits(),
            self.config.default_max_output_tokens,
            self.config.structured_output,
            &self.sampling,
            CONTEXT_ESTIMATE_BYTES_PER_TOKEN,
            "observed-prefix-input-delta/v1",
        );
        // Bind both the encoding and opt-in observed-prefix planning semantics.
        let (strategy, version, config) = match self.tool_result_format {
            OpenAiToolResultFormat::Text => (
                "openai-compatible/wire-json-text-tool-upper-bound",
                "1",
                serde_json::to_vec(&(config, tool_result::TEXT_ENCODING_IDENTITY)),
            ),
            OpenAiToolResultFormat::Json => (
                "openai-compatible/wire-json-upper-bound",
                "3",
                serde_json::to_vec(&config),
            ),
            OpenAiToolResultFormat::Yaml => (
                "openai-compatible/wire-json-yaml-tool-upper-bound",
                "2",
                serde_json::to_vec(&(config, tool_result::YAML_ENCODING_IDENTITY)),
            ),
            OpenAiToolResultFormat::TextParts => (
                "openai-compatible/wire-json-text-parts-tool-upper-bound",
                "2",
                serde_json::to_vec(&(config, tool_result::TEXT_PARTS_ENCODING_IDENTITY)),
            ),
        };
        let config = config.expect("OpenAI token meter scalar configuration is serializable");
        let config = serde_json::to_vec(&(
            config,
            tool_schema::IDENTITY,
            self.api,
            vision::PLANNING_IDENTITY,
        ))
        .expect("tool schema encoding identity is serializable");
        let config = match self.api {
            OpenAiApi::Responses => serde_json::to_vec(&("responses-history-transport/v1", config))
                .expect("Responses history planning identity is serializable"),
            OpenAiApi::ChatCompletions => config,
        };
        // Preserve existing recovery identities when no control was selected.
        // Explicit controls affect both wire size and the model's continuation.
        let config = match &self.reasoning {
            Some(control) => serde_json::to_vec(&("reasoning-control/v1", config, control))
                .expect("typed reasoning control is serializable"),
            None => config,
        };
        ModelTokenMeterDescriptor {
            strategy: strategy.to_owned(),
            version: version.to_owned(),
            accounting: ModelTokenAccounting::ConservativeUpperBound,
            config_digest: Digest::sha256(config),
        }
    }

    fn count_request_input(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<u64, ModelError> {
        let (wire_bytes, framing) = self.input_wire_size(messages, tools)?;
        // A UTF-8 token consumes at least one byte. The explicit per-request,
        // per-message, and per-tool allowance also covers provider framing
        // that is not present in the HTTP JSON body.
        Ok(wire_bytes.saturating_add(framing))
    }

    fn estimate_context_input(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelToolDefinition],
    ) -> Result<ModelContextEstimate, ModelError> {
        let (wire_bytes, framing) = self.input_wire_size(messages, tools)?;
        let (image_bytes, image_tokens) = vision::planning_size(messages)?;
        Ok(ModelContextEstimate {
            tokens: wire_bytes
                .saturating_sub(image_bytes)
                .div_ceil(CONTEXT_ESTIMATE_BYTES_PER_TOKEN)
                .saturating_add(framing)
                .saturating_add(image_tokens)
                .min(wire_bytes.saturating_add(framing)),
            accounting: ModelTokenAccounting::Estimated,
        })
    }
}

#[async_trait]
impl ModelBackend for OpenAiCompatibleBackend {
    fn reasoning_preference_candidates(&self) -> Vec<ReasoningPreference> {
        OpenAiReasoningEffort::ALL
            .into_iter()
            .map(|effort| ReasoningPreference::from_effort(effort.as_str()).expect("known effort"))
            .collect()
    }

    async fn list_models(&self) -> Result<Option<Vec<String>>, ModelError> {
        let endpoint = OpenAiEndpoint::parse(&self.config.endpoint)?;
        discover_models(&endpoint, &self.config.api_key)
            .await
            .map(Some)
            .map_err(|error| ModelError::new(ModelErrorCode::Unavailable, error))
    }

    async fn resolve_reasoning_capabilities(
        &self,
    ) -> Result<ModelReasoningCapabilities, ModelError> {
        let endpoint = OpenAiEndpoint::parse(&self.config.endpoint)?;
        let model = discover_model_metadata(&endpoint, &self.config.api_key).await
            .map_err(|error| ModelError::new(ModelErrorCode::Unavailable, error))?
            .into_iter().find(|model| model.id == self.config.model)
            .ok_or_else(|| ModelError::invalid_request("The selected model is absent from the service's model list; refresh /model first"))?;
        let capabilities = model
            .reasoning
            .map(TryInto::try_into)
            .transpose()?
            .unwrap_or_default();
        ModelReasoningCapabilities::validate(&capabilities)?;
        Ok(capabilities)
    }

    fn validate_reasoning_preference(
        &self,
        preference: &ReasoningPreference,
    ) -> Result<(), ModelError> {
        let control = OpenAiReasoningControl::from_preference(preference)?;
        if self.api == OpenAiApi::Responses {
            responses::validate_reasoning(control.as_ref())?;
        }
        Ok(())
    }

    fn descriptor(&self) -> ModelDescriptor {
        let mut extensions = BTreeMap::from([(
            "openai-compatible/model".to_owned(),
            Value::String(self.config.model.clone()),
        )]);
        extensions.insert(
            "openai-compatible/continuation".to_owned(),
            Value::String(self.continuation_namespace().to_owned()),
        );
        if self.api == OpenAiApi::Responses {
            extensions.insert("openai-compatible/api".to_owned(), json!(self.api));
        }
        extensions.insert(
            "openai-compatible/tool-schema".to_owned(),
            Value::String(tool_schema::IDENTITY.to_owned()),
        );
        let encoding_identity = match self.tool_result_format {
            OpenAiToolResultFormat::Text => Some(tool_result::TEXT_ENCODING_IDENTITY),
            OpenAiToolResultFormat::Json => None,
            OpenAiToolResultFormat::Yaml => Some(tool_result::YAML_ENCODING_IDENTITY),
            OpenAiToolResultFormat::TextParts => Some(tool_result::TEXT_PARTS_ENCODING_IDENTITY),
        };
        if let Some(encoding_identity) = encoding_identity {
            extensions.insert(
                "openai-compatible/tool-result-encoding".to_owned(),
                Value::String(encoding_identity.to_owned()),
            );
        }
        if let Some(control) = &self.reasoning {
            extensions.insert(
                "openai-compatible/reasoning-control".to_owned(),
                json!(control),
            );
        }
        let descriptor = ModelDescriptor {
            backend_id: self.config.backend_id.clone(),
            capabilities: ModelCapabilities {
                streaming: true,
                tool_calls: true,
                parallel_tool_calls: true,
                structured_output: self.config.structured_output,
                max_context_tokens: self.config.max_context_tokens,
                max_output_tokens: None,
            },
            extensions,
        };
        if self.api == OpenAiApi::Responses {
            descriptor.with_tool_suppression()
        } else {
            descriptor
        }
    }

    async fn start(
        &self,
        request: ModelRequest,
        cancellation: CancellationToken,
    ) -> Result<ModelStream, ModelError> {
        request.validate_for(&self.descriptor())?;
        let body = self.build_request_body(&request)?;
        let endpoint = OpenAiEndpoint::parse(&self.config.endpoint)?;
        let url = match self.api {
            OpenAiApi::ChatCompletions => endpoint.completions_url(),
            OpenAiApi::Responses => endpoint.responses_url(),
        };
        let mut http_request = self.client.post(url).json(&body);
        if !self.config.api_key.is_empty() {
            http_request = http_request.bearer_auth(&self.config.api_key);
        }
        let response = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(cancelled_error()),
            response = http_request.send() => response,
        }
        .map_err(map_transport_error)?;
        let status = response.status();
        if !status.is_success() {
            let bytes = tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(cancelled_error()),
                bytes = response.bytes() => bytes,
            }
            .map_err(map_transport_error)?;
            return Err(map_http_error(status, &bytes));
        }
        // Some compatible endpoints return a complete JSON response even to
        // a streaming request. It follows the same canonical terminal rules.
        if response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(';')
                    .next()
                    .is_some_and(|mime| mime.trim() == "application/json")
            })
        {
            let bytes = tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(cancelled_error()),
                bytes = response.bytes() => bytes,
            }
            .map_err(map_transport_error)?;
            let value = serde_json::from_slice(&bytes)
                .map_err(|error| ModelError::protocol(format!("invalid OpenAI JSON: {error}")))?;
            let events = match self.api {
                OpenAiApi::ChatCompletions => parse_response(&request, &value)?,
                OpenAiApi::Responses => sequence_events(
                    &request,
                    responses::Decoder::new(
                        request.request_id.clone(),
                        self.config.max_buffered_events,
                    )
                    .complete(&value)?,
                ),
            };
            return Ok(stream::iter(events.into_iter().map(Ok)).boxed());
        }
        Ok(event_stream(
            request,
            response.bytes_stream().boxed(),
            cancellation,
            self.config.max_buffered_events,
            self.api,
        ))
    }
}

const MAX_SSE_FRAME_BYTES: usize = 1024 * 1024;

type HttpByteStream = BoxStream<'static, Result<Bytes, reqwest::Error>>;

struct SseDecoder {
    buffer: Vec<u8>,
    data_lines: Vec<String>,
    frames: VecDeque<String>,
    max_frames: usize,
}

impl SseDecoder {
    fn new(max_frames: usize) -> Self {
        Self {
            buffer: Vec::new(),
            data_lines: Vec::new(),
            frames: VecDeque::new(),
            max_frames,
        }
    }

    fn push(&mut self, bytes: &[u8]) -> Result<(), ModelError> {
        self.buffer.extend_from_slice(bytes);
        if self.buffer.len() > MAX_SSE_FRAME_BYTES {
            return Err(ModelError::protocol(
                "OpenAI SSE frame exceeds the Host limit",
            ));
        }
        while let Some(position) = self.buffer.iter().position(|byte| *byte == b'\n') {
            let mut line = self.buffer.drain(..=position).collect::<Vec<_>>();
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            self.process_line(&line)?;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<(), ModelError> {
        if !self.buffer.is_empty() {
            let line = std::mem::take(&mut self.buffer);
            self.process_line(&line)?;
        }
        self.dispatch_frame()?;
        Ok(())
    }

    fn process_line(&mut self, line: &[u8]) -> Result<(), ModelError> {
        let line = std::str::from_utf8(line)
            .map_err(|error| ModelError::protocol(format!("OpenAI SSE is not UTF-8: {error}")))?;
        if line.is_empty() {
            self.dispatch_frame()?;
        } else if !line.starts_with(':') {
            if let Some(data) = line.strip_prefix("data:") {
                let data = data.strip_prefix(' ').unwrap_or(data);
                self.data_lines.push(data.to_owned());
                if self.data_lines.iter().map(String::len).sum::<usize>() > MAX_SSE_FRAME_BYTES {
                    return Err(ModelError::protocol(
                        "OpenAI SSE data exceeds the Host limit",
                    ));
                }
            }
        }
        Ok(())
    }

    fn dispatch_frame(&mut self) -> Result<(), ModelError> {
        if !self.data_lines.is_empty() {
            if self.frames.len() >= self.max_frames {
                return Err(ModelError::protocol(
                    "OpenAI SSE buffered-event limit exceeded",
                ));
            }
            self.frames.push_back(self.data_lines.join("\n"));
            self.data_lines.clear();
        }
        Ok(())
    }
}

#[derive(Default)]
struct OpenAiToolCallState {
    call_id: Option<ModelToolCallId>,
    native_call_id: Option<String>,
    name: String,
    started: bool,
    ended: bool,
}

struct OpenAiStreamState {
    request_id: orchestral_core::model_protocol::ModelRequestId,
    bytes: HttpByteStream,
    cancellation: CancellationToken,
    decoder: SseDecoder,
    pending: VecDeque<Result<ModelStreamEvent, ModelError>>,
    sequence: u64,
    calls: BTreeMap<u64, OpenAiToolCallState>,
    reasoning: continuation::Reasoning,
    finish_reason: Option<ModelFinishReason>,
    emitted_content: bool,
    terminated: bool,
    max_buffered_events: usize,
    responses: Option<responses::Decoder>,
}

impl OpenAiStreamState {
    fn emit(&mut self, payload: ModelEvent) -> Result<(), ModelError> {
        if self.pending.len() >= self.max_buffered_events {
            return Err(ModelError::protocol(
                "OpenAI canonical-event buffer limit exceeded",
            ));
        }
        self.sequence += 1;
        self.pending.push_back(Ok(ModelStreamEvent {
            request_id: self.request_id.clone(),
            event_id: ModelEventId::new(format!(
                "{}-openai-{}",
                self.request_id.as_str(),
                self.sequence
            )),
            sequence: self.sequence,
            payload,
        }));
        Ok(())
    }

    fn fail(&mut self, error: ModelError) {
        self.terminated = true;
        self.pending.push_back(Err(error));
    }

    fn handle_frame(&mut self, frame: String) -> Result<(), ModelError> {
        if let Some(responses) = &mut self.responses {
            for event in responses.handle_frame(&frame)? {
                let terminal = matches!(event, ModelEvent::Finish { .. });
                self.emit(event)?;
                self.terminated |= terminal;
            }
            return Ok(());
        }
        if frame.trim() == "[DONE]" {
            return self.finalize();
        }
        let payload: Value = serde_json::from_str(&frame)
            .map_err(|error| ModelError::protocol(format!("invalid OpenAI SSE JSON: {error}")))?;
        if let Some(error) = payload.get("error") {
            return Err(ModelError::new(
                ModelErrorCode::Unavailable,
                error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("OpenAI-compatible endpoint returned an error"),
            ));
        }

        if let Some(choice) = payload
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|choices| choices.first())
        {
            if let Some(delta) = choice.get("delta") {
                if self.finish_reason.is_some()
                    && delta.as_object().is_none_or(|delta| !delta.is_empty())
                {
                    return Err(ModelError::protocol(
                        "OpenAI content arrived after finish_reason",
                    ));
                }
                self.reasoning.append(delta)?;
                if let Some(text) = delta
                    .get("content")
                    .and_then(Value::as_str)
                    .filter(|text| !text.is_empty())
                {
                    self.emitted_content = true;
                    self.emit(ModelEvent::TextDelta {
                        delta: text.to_owned(),
                    })?;
                }
                for fragment in delta
                    .get("tool_calls")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    self.handle_tool_fragment(fragment)?;
                }
            }
            if let Some(reason) = choice
                .get("finish_reason")
                .and_then(Value::as_str)
                .filter(|reason| !reason.is_empty())
            {
                self.close_tool_calls()?;
                self.finish_reason = Some(map_finish_reason(reason));
            }
        }
        if let Some(usage) = payload.get("usage").filter(|usage| !usage.is_null()) {
            self.emit(ModelEvent::Usage {
                usage: ModelUsage {
                    input_tokens: usage.get("prompt_tokens").and_then(Value::as_u64),
                    output_tokens: usage.get("completion_tokens").and_then(Value::as_u64),
                },
            })?;
        }
        Ok(())
    }

    fn handle_tool_fragment(&mut self, fragment: &Value) -> Result<(), ModelError> {
        let index = fragment
            .get("index")
            .and_then(Value::as_u64)
            .ok_or_else(|| ModelError::protocol("OpenAI Tool delta omitted index"))?;
        let state = self.calls.entry(index).or_default();
        if let Some(id) = fragment
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
        {
            let incoming = scoped_tool_call_id(&self.request_id, id);
            if state
                .call_id
                .as_ref()
                .is_some_and(|existing| existing != &incoming)
            {
                return Err(ModelError::protocol(
                    "OpenAI changed a Tool call id while streaming",
                ));
            }
            state.call_id = Some(incoming);
            state.native_call_id = Some(id.to_owned());
        }
        if let Some(name) = fragment.pointer("/function/name").and_then(Value::as_str) {
            state.name.push_str(name);
        }
        let arguments = fragment
            .pointer("/function/arguments")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        let start = if !state.started {
            match (&state.call_id, state.name.is_empty()) {
                (Some(call_id), false) => {
                    state.started = true;
                    Some((call_id.clone(), state.name.clone()))
                }
                _ => None,
            }
        } else {
            None
        };
        let call_id = state.call_id.clone();
        let native_call_id = state.native_call_id.clone();
        if let Some((call_id, name)) = start {
            self.emitted_content = true;
            self.emit(ModelEvent::ToolCallStart {
                call_id,
                name,
                extensions: native_tool_call_extensions(
                    native_call_id.expect("started call has native identity"),
                ),
            })?;
        }
        if let Some(delta) = arguments {
            let call_id = call_id.ok_or_else(|| {
                ModelError::protocol("OpenAI Tool arguments arrived before call identity")
            })?;
            if !self.calls.get(&index).is_some_and(|state| state.started) {
                return Err(ModelError::protocol(
                    "OpenAI Tool arguments arrived before name",
                ));
            }
            self.emit(ModelEvent::ToolCallArgumentsDelta { call_id, delta })?;
        }
        Ok(())
    }

    fn close_tool_calls(&mut self) -> Result<(), ModelError> {
        let indexes = self.calls.keys().copied().collect::<Vec<_>>();
        for index in indexes {
            let state = self.calls.get_mut(&index).expect("known Tool call");
            if !state.started {
                return Err(ModelError::protocol("OpenAI ended an incomplete Tool call"));
            }
            if !state.ended {
                state.ended = true;
                let call_id = state.call_id.clone().expect("started call has identity");
                self.emit(ModelEvent::ToolCallEnd { call_id })?;
            }
        }
        Ok(())
    }

    fn finalize(&mut self) -> Result<(), ModelError> {
        if self.terminated {
            return Ok(());
        }
        if self.responses.is_some() {
            return Err(ModelError::protocol(
                "Responses stream ended without a terminal response event",
            ));
        }
        let mut reason = self
            .finish_reason
            .clone()
            .ok_or_else(|| ModelError::protocol("OpenAI stream ended without finish_reason"))?;
        self.close_tool_calls()?;
        let continuation = std::mem::take(&mut self.reasoning).into_event();
        if !self.emitted_content && continuation.is_none() {
            return Err(ModelError::protocol(
                "OpenAI stream contained neither text nor Tool calls",
            ));
        }
        if !self.calls.is_empty() && reason == ModelFinishReason::Stop {
            reason = ModelFinishReason::ToolCalls;
        }
        if let Some(continuation) = continuation {
            self.emit(continuation)?;
        }
        self.emit(ModelEvent::Finish { reason })?;
        self.terminated = true;
        Ok(())
    }
}

#[cfg(test)]
fn openai_event_stream(
    request: ModelRequest,
    bytes: HttpByteStream,
    cancellation: CancellationToken,
    max_buffered_events: usize,
) -> ModelStream {
    event_stream(
        request,
        bytes,
        cancellation,
        max_buffered_events,
        OpenAiApi::ChatCompletions,
    )
}

fn event_stream(
    request: ModelRequest,
    bytes: HttpByteStream,
    cancellation: CancellationToken,
    max_buffered_events: usize,
    api: OpenAiApi,
) -> ModelStream {
    let responses = (api == OpenAiApi::Responses)
        .then(|| responses::Decoder::new(request.request_id.clone(), max_buffered_events));
    let state = OpenAiStreamState {
        request_id: request.request_id,
        bytes,
        cancellation,
        decoder: SseDecoder::new(max_buffered_events),
        pending: VecDeque::new(),
        sequence: 0,
        calls: BTreeMap::new(),
        reasoning: continuation::Reasoning::default(),
        finish_reason: None,
        emitted_content: false,
        terminated: false,
        max_buffered_events,
        responses,
    };
    stream::unfold(state, |mut state| async move {
        loop {
            if let Some(item) = state.pending.pop_front() {
                return Some((item, state));
            }
            if state.terminated {
                return None;
            }
            if let Some(frame) = state.decoder.frames.pop_front() {
                if let Err(error) = state.handle_frame(frame) {
                    state.fail(error);
                }
                continue;
            }
            let next = tokio::select! {
                biased;
                _ = state.cancellation.cancelled() => {
                    state.fail(cancelled_error());
                    continue;
                }
                next = state.bytes.next() => next,
            };
            match next {
                Some(Ok(chunk)) => {
                    if let Err(error) = state.decoder.push(&chunk) {
                        state.fail(error);
                    }
                }
                Some(Err(error)) => state.fail(map_transport_error(error)),
                None => {
                    if let Err(error) = state.decoder.finish() {
                        state.fail(error);
                    } else if state.decoder.frames.is_empty() {
                        if let Err(error) = state.finalize() {
                            state.fail(error);
                        }
                    }
                }
            }
        }
    })
    .boxed()
}

fn map_finish_reason(reason: &str) -> ModelFinishReason {
    match reason {
        "stop" => ModelFinishReason::Stop,
        "length" => ModelFinishReason::Length,
        "content_filter" => ModelFinishReason::ContentFilter,
        "tool_calls" | "function_call" => ModelFinishReason::ToolCalls,
        _ => ModelFinishReason::Other,
    }
}

const OPENAI_TOOL_CALL_ID_EXTENSION: &str = "openai/tool_call_id";

// Some compatible servers reuse native call IDs across completions. Scope the
// canonical identity to the logical request so distinct model steps cannot
// collide in the Run's effect journal. Retries of that request stay identical.
fn scoped_tool_call_id(request_id: &ModelRequestId, native_call_id: &str) -> ModelToolCallId {
    let identity = serde_json::to_vec(&(request_id.as_str(), native_call_id))
        .expect("tool identity strings serialize");
    ModelToolCallId::new(format!("openai-{}", Digest::sha256(identity).as_str()))
}

fn native_tool_call_extensions(native_call_id: String) -> BTreeMap<String, Value> {
    BTreeMap::from([(
        OPENAI_TOOL_CALL_ID_EXTENSION.to_owned(),
        Value::String(native_call_id),
    )])
}

fn encode_messages(
    messages: &[ModelMessage],
    tool_result_format: OpenAiToolResultFormat,
) -> Result<Vec<Value>, ModelError> {
    // Native continuation IDs survive journaling in provider-owned metadata.
    // Older history without this metadata already contains native IDs.
    let mut native_ids = BTreeMap::new();
    for message in messages {
        for content in &message.content {
            if let ModelContent::ToolCall {
                call_id,
                extensions,
                ..
            } = content
            {
                if let Some(native_id) = extensions
                    .get(OPENAI_TOOL_CALL_ID_EXTENSION)
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                {
                    native_ids.insert(call_id.as_str(), native_id);
                }
            }
        }
    }
    let wire_call_id = |call_id: &ModelToolCallId| {
        native_ids
            .get(call_id.as_str())
            .copied()
            .unwrap_or(call_id.as_str())
            .to_owned()
    };
    let mut encoded = Vec::new();
    let mut reads = tool_result::PendingReads::default();
    for message in messages {
        reads.observe(message);
        match message.role {
            ModelRole::System => {
                encoded.push(json!({
                    "role": "system",
                    "content": flatten_text(&message.content)?,
                }));
            }
            ModelRole::User => {
                encoded.push(json!({
                    "role": "user",
                    "content": encode_user_content(&message.content)?,
                }));
            }
            ModelRole::Assistant => {
                let mut text = Vec::new();
                let mut calls = Vec::new();
                let mut value = Map::new();
                for content in &message.content {
                    match content {
                        ModelContent::Text { text: value } => text.push(value.clone()),
                        ModelContent::Json { value } | ModelContent::Data { value, .. } => {
                            text.push(value.to_string())
                        }
                        ModelContent::Continuation { namespace, value: state } => {
                            continuation::insert(&mut value, namespace, state)?;
                        }
                        ModelContent::ToolCall {
                            call_id,
                            name,
                            arguments,
                            ..
                        } => calls.push(json!({
                            "id": wire_call_id(call_id),
                            "type": "function",
                            "function": {
                                "name": name,
                                "arguments": serde_json::to_string(arguments).map_err(|error| {
                                    ModelError::invalid_request(format!("invalid Tool arguments: {error}"))
                                })?,
                            }
                        })),
                        ModelContent::ToolResult { .. } => {
                            return Err(ModelError::invalid_request(
                                "ToolResult content requires the Tool role",
                            ))
                        }
                        _ => {
                            return Err(ModelError::new(
                                ModelErrorCode::Unsupported,
                                "unsupported canonical content block",
                            ))
                        }
                    }
                }
                value.insert("role".to_owned(), Value::String("assistant".to_owned()));
                value.insert(
                    "content".to_owned(),
                    if text.is_empty() {
                        Value::Null
                    } else {
                        Value::String(text.join("\n"))
                    },
                );
                if !calls.is_empty() {
                    value.insert("tool_calls".to_owned(), Value::Array(calls));
                }
                encoded.push(Value::Object(value));
            }
            ModelRole::Tool => {
                for content in &message.content {
                    let ModelContent::ToolResult {
                        call_id,
                        result,
                        is_error,
                    } = content
                    else {
                        return Err(ModelError::invalid_request(
                            "Tool messages may contain ToolResult blocks only",
                        ));
                    };
                    encoded.push(json!({
                        "role": "tool",
                        "tool_call_id": wire_call_id(call_id),
                        "content": tool_result_format.encode(result, *is_error, reads.take(call_id.as_str()))?,
                    }));
                }
            }
            _ => {
                return Err(ModelError::new(
                    ModelErrorCode::Unsupported,
                    "unsupported canonical model role",
                ))
            }
        }
    }
    Ok(encoded)
}

fn encode_user_content(content: &[ModelContent]) -> Result<Value, ModelError> {
    let has_inline_image = content.iter().any(|item| {
        matches!(
            item,
            ModelContent::Data {
                media_type,
                value: Value::String(data),
            } if media_type.starts_with("image/") && !data.trim().is_empty()
        )
    });
    if !has_inline_image {
        return flatten_text(content).map(Value::String);
    }
    let mut parts = Vec::with_capacity(content.len());
    for item in content {
        match item {
            ModelContent::Text { text } => parts.push(json!({
                "type": "text",
                "text": text,
            })),
            ModelContent::Data {
                media_type,
                value: Value::String(data),
            } if media_type.starts_with("image/") && !data.trim().is_empty() => {
                let url = if data.starts_with("data:") {
                    data.clone()
                } else {
                    format!("data:{media_type};base64,{data}")
                };
                parts.push(json!({
                    "type": "image_url",
                    "image_url": { "url": url },
                }));
            }
            ModelContent::Json { value } | ModelContent::Data { value, .. } => parts.push(json!({
                "type": "text",
                "text": value.to_string(),
            })),
            _ => {
                return Err(ModelError::invalid_request(
                    "this role cannot contain Tool call/result blocks",
                ))
            }
        }
    }
    Ok(Value::Array(parts))
}

fn flatten_text(content: &[ModelContent]) -> Result<String, ModelError> {
    content
        .iter()
        .map(|content| match content {
            ModelContent::Text { text } => Ok(text.clone()),
            ModelContent::Json { value } | ModelContent::Data { value, .. } => {
                Ok(value.to_string())
            }
            _ => Err(ModelError::invalid_request(
                "this role cannot contain Tool call/result blocks",
            )),
        })
        .collect::<Result<Vec<_>, _>>()
        .map(|parts| parts.join("\n"))
}

fn parse_response(
    request: &ModelRequest,
    response: &Value,
) -> Result<Vec<ModelStreamEvent>, ModelError> {
    let choice = response
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|choices| choices.first())
        .ok_or_else(|| ModelError::protocol("OpenAI response contains no choice"))?;
    let message = choice
        .get("message")
        .and_then(Value::as_object)
        .ok_or_else(|| ModelError::protocol("OpenAI choice contains no message"))?;
    let mut payloads = Vec::new();
    let mut reasoning = continuation::Reasoning::default();
    reasoning.append(&Value::Object(message.clone()))?;
    if let Some(continuation) = reasoning.into_event() {
        payloads.push(continuation);
    }
    if let Some(text) = message
        .get("content")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
    {
        payloads.push(ModelEvent::TextDelta {
            delta: text.to_owned(),
        });
    }
    let mut tool_count = 0_usize;
    for call in message
        .get("tool_calls")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let id = call
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| ModelError::protocol("OpenAI Tool call omitted id"))?;
        let function = call
            .get("function")
            .and_then(Value::as_object)
            .ok_or_else(|| ModelError::protocol("OpenAI Tool call omitted function"))?;
        let name = function
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .ok_or_else(|| ModelError::protocol("OpenAI Tool call omitted name"))?;
        let arguments = function
            .get("arguments")
            .and_then(Value::as_str)
            .filter(|arguments| !arguments.is_empty())
            .unwrap_or("{}");
        let call_id = scoped_tool_call_id(&request.request_id, id);
        payloads.extend([
            ModelEvent::ToolCallStart {
                call_id: call_id.clone(),
                name: name.to_owned(),
                extensions: native_tool_call_extensions(id.to_owned()),
            },
            ModelEvent::ToolCallArgumentsDelta {
                call_id: call_id.clone(),
                delta: arguments.to_owned(),
            },
            ModelEvent::ToolCallEnd { call_id },
        ]);
        tool_count += 1;
    }
    if let Some(usage) = response.get("usage") {
        payloads.push(ModelEvent::Usage {
            usage: ModelUsage {
                input_tokens: usage.get("prompt_tokens").and_then(Value::as_u64),
                output_tokens: usage.get("completion_tokens").and_then(Value::as_u64),
            },
        });
    }
    if payloads.is_empty() {
        return Err(ModelError::protocol(
            "OpenAI response contains neither content nor Tool calls",
        ));
    }
    let mut finish = map_finish_reason(
        choice
            .get("finish_reason")
            .and_then(Value::as_str)
            .filter(|reason| !reason.is_empty())
            .ok_or_else(|| ModelError::protocol("OpenAI response omitted finish_reason"))?,
    );
    if tool_count > 0 && finish == ModelFinishReason::Stop {
        finish = ModelFinishReason::ToolCalls;
    }
    payloads.push(ModelEvent::Finish { reason: finish });
    Ok(sequence_events(request, payloads))
}

fn sequence_events(request: &ModelRequest, payloads: Vec<ModelEvent>) -> Vec<ModelStreamEvent> {
    payloads
        .into_iter()
        .enumerate()
        .map(|(index, payload)| {
            let sequence = index as u64 + 1;
            ModelStreamEvent {
                request_id: request.request_id.clone(),
                event_id: ModelEventId::new(format!(
                    "{}-openai-{sequence}",
                    request.request_id.as_str()
                )),
                sequence,
                payload,
            }
        })
        .collect()
}

fn cancelled_error() -> ModelError {
    ModelError::new(ModelErrorCode::Cancelled, "model request cancelled")
}

fn map_transport_error(error: reqwest::Error) -> ModelError {
    ModelError::new(ModelErrorCode::Unavailable, error.to_string()).with_retryable(true)
}

fn map_http_error(status: StatusCode, body: &[u8]) -> ModelError {
    let parsed = serde_json::from_slice::<Value>(body).ok();
    let context_rejected = status == StatusCode::BAD_REQUEST
        && parsed.as_ref().is_some_and(|body| {
            body.pointer("/error/code").and_then(Value::as_str) == Some("context_length_exceeded")
        });
    let code = match status.as_u16() {
        400 if context_rejected => ModelErrorCode::ContextLengthExceeded,
        401 | 403 => ModelErrorCode::Authentication,
        429 => ModelErrorCode::RateLimited,
        500..=599 => ModelErrorCode::Unavailable,
        _ => ModelErrorCode::InvalidRequest,
    };
    let message = parsed
        .and_then(|value| {
            value
                .pointer("/error/message")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| String::from_utf8_lossy(body).chars().take(1_000).collect());
    ModelError::new(code, format!("HTTP {status}: {message}"))
        .with_retryable(status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error())
}

#[cfg(test)]
mod tests {
    use super::*;
    use orchestral_core::model_protocol::{ModelRequestId, ModelToolDefinition};
    use orchestral_model_protocol_testkit::{
        ModelConformanceSuite, ModelFixtureFactory, ModelFixtureResponse, ModelFixtureScenario,
        ModelStreamStressCase, ModelStreamStressFault, ModelStreamStressSuite, PacedSseServer,
    };

    struct OpenAiConformanceFixture;

    #[test]
    fn only_structured_bad_request_capacity_errors_enable_context_recovery() {
        let body = serde_json::to_vec(&json!({"error": {
            "code":"context_length_exceeded", "message":"input reservation rejected",
        }}))
        .unwrap();
        let error = map_http_error(StatusCode::BAD_REQUEST, &body);
        assert_eq!(error.code, ModelErrorCode::ContextLengthExceeded);
        assert!(
            !error.retryable,
            "an unchanged request must not enter transport retries"
        );
        for status in [
            StatusCode::UNAUTHORIZED,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::INTERNAL_SERVER_ERROR,
        ] {
            assert_ne!(
                map_http_error(status, &body).code,
                ModelErrorCode::ContextLengthExceeded
            );
        }
        for body in [
            json!({"error":{"message":"context_length_exceeded"}}),
            json!({"error":{"code":"invalid_parameter","message":"too many tokens"}}),
            json!({"code":"context_length_exceeded"}),
        ] {
            assert_eq!(
                map_http_error(StatusCode::BAD_REQUEST, &serde_json::to_vec(&body).unwrap()).code,
                ModelErrorCode::InvalidRequest
            );
        }
    }

    impl ModelFixtureFactory for OpenAiConformanceFixture {
        fn adapter_name(&self) -> &'static str {
            "openai-compatible"
        }

        fn backend(
            &self,
            _scenario: ModelFixtureScenario,
            endpoint: &str,
        ) -> Result<std::sync::Arc<dyn ModelBackend>, ModelError> {
            OpenAiCompatibleBackend::new(OpenAiCompatibleConfig {
                backend_id: "openai-conformance".to_owned(),
                endpoint: endpoint.to_owned(),
                api_key: "fixture-key".to_owned(),
                model: "fixture-model".to_owned(),
                temperature: 0.0,
                default_max_output_tokens: 64,
                max_context_tokens: Some(8_192),
                timeout: Duration::from_secs(1),
                structured_output: true,
                max_buffered_events: 128,
            })
            .map(|backend| std::sync::Arc::new(backend) as std::sync::Arc<dyn ModelBackend>)
        }

        fn response(&self, scenario: ModelFixtureScenario) -> ModelFixtureResponse {
            let body = match scenario {
                ModelFixtureScenario::Text => concat!(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"hello \"}}]}\n\n",
                    "data: {\"choices\":[{\"delta\":{\"content\":\"world\"},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":2}}\n\n",
                    "data: [DONE]\n\n"
                )
                .as_bytes()
                .to_vec(),
                ModelFixtureScenario::Tool => concat!(
                    "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call-1\",\"function\":{\"name\":\"echo\",\"arguments\":\"{\\\"value\\\":\\\"hello\\\"}\"}}]}}]}\n\n",
                    "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
                    "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":3}}\n\n",
                    "data: [DONE]\n\n"
                )
                .as_bytes()
                .to_vec(),
                ModelFixtureScenario::Malformed => b"data: not-json\n\n".to_vec(),
                ModelFixtureScenario::Stalled => return ModelFixtureResponse::Stall,
            };
            ModelFixtureResponse::Complete(body)
        }
    }

    pub(super) fn request() -> ModelRequest {
        ModelRequest {
            request_id: ModelRequestId::new("request-1"),
            messages: vec![ModelMessage::text(ModelRole::User, "use echo")],
            tools: vec![ModelToolDefinition {
                name: "echo".to_owned(),
                description: "Echo a value".to_owned(),
                input_schema: json!({"type": "object"}),
            }],
            output_schema: None,
            max_output_tokens: Some(128),
            extensions: BTreeMap::new(),
        }
    }

    #[test]
    fn explicit_sampling_reaches_chat_body_without_overriding_the_request_contract() {
        let backend = OpenAiCompatibleBackend::new(OpenAiCompatibleConfig {
            backend_id: "sampling-wire".to_owned(),
            endpoint: "http://127.0.0.1/v1".to_owned(),
            api_key: String::new(),
            model: "local-model".to_owned(),
            temperature: 0.6,
            default_max_output_tokens: 8_192,
            max_context_tokens: Some(32_768),
            timeout: Duration::from_secs(1),
            structured_output: true,
            max_buffered_events: 8,
        })
        .unwrap();
        let request = request();
        let default_body = backend.build_request_body(&request).unwrap();
        let default_digest = backend.meter_descriptor().config_digest;
        assert!(default_body.get("repetition_penalty").is_none());
        assert!(default_body.get("top_k").is_none());
        let sampling = json!({
            "top_p": 0.95, "top_k": 20, "min_p": 0.0,
            "repetition_penalty": 1.0, "presence_penalty": 0.0,
            "frequency_penalty": 0.0, "seed": 20260912,
        });
        let backend = backend
            .with_sampling(serde_json::from_value(sampling).unwrap())
            .unwrap();
        let body = backend.build_request_body(&request).unwrap();
        assert_eq!(body["top_k"], 20);
        assert!((body["top_p"].as_f64().unwrap() - 0.95).abs() < 1e-6);
        assert_eq!(body["repetition_penalty"], 1.0);
        assert_eq!(body["presence_penalty"], 0.0);
        assert_eq!(body["frequency_penalty"], 0.0);
        assert_eq!(body["min_p"], 0.0);
        assert_eq!(body["seed"], 20260912);
        for field in [
            "model",
            "messages",
            "tools",
            "tool_choice",
            "temperature",
            "max_tokens",
            "stream",
            "stream_options",
        ] {
            assert_eq!(body[field], default_body[field], "sampling changed {field}");
        }
        assert_ne!(backend.meter_descriptor().config_digest, default_digest);
        let measured = backend
            .count_request_input(&request.messages, &request.tools)
            .unwrap();
        assert!(measured >= serde_json::to_vec(&body).unwrap().len() as u64);
    }

    #[test]
    fn code_context_estimate_does_not_replace_the_wire_reservation() {
        let backend = OpenAiCompatibleBackend::new(OpenAiCompatibleConfig {
            backend_id: "context-planning".to_owned(),
            endpoint: "http://127.0.0.1/v1".to_owned(),
            api_key: String::new(),
            model: "local-model".to_owned(),
            temperature: 0.6,
            default_max_output_tokens: 2_048,
            max_context_tokens: Some(32_768),
            timeout: Duration::from_secs(1),
            structured_output: false,
            max_buffered_events: 8,
        })
        .unwrap();
        let mut request = request();
        request.max_output_tokens = None;
        request.messages.push(ModelMessage::text(
            ModelRole::User,
            "fn keep_newline(text: &str) -> bool { text.ends_with('\\n') }\n".repeat(600),
        ));
        let body = backend.build_request_body(&request).unwrap();
        let wire_bytes = serde_json::to_vec(&body).unwrap().len() as u64;
        let upper_bound = backend
            .count_request_input(&request.messages, &request.tools)
            .unwrap();
        let estimate = backend
            .estimate_context_input(&request.messages, &request.tools)
            .unwrap();
        assert!(upper_bound >= wire_bytes);
        assert!(upper_bound > 32_768 - 2_048);
        assert!(estimate.tokens < 32_768 - 2_048);
        assert_eq!(estimate.accounting, ModelTokenAccounting::Estimated);
        // Planning must leave the actual model request and hard meter intact.
        assert_eq!(backend.build_request_body(&request).unwrap(), body);
        assert_eq!(
            backend
                .count_request_input(&request.messages, &request.tools)
                .unwrap(),
            upper_bound
        );
        let mut descriptor = backend.meter_descriptor();
        descriptor.validate().unwrap();
        descriptor.accounting = ModelTokenAccounting::Estimated;
        assert!(descriptor.validate().is_err());
    }

    #[test]
    fn ten_thousand_openai_wire_requests_never_exceed_the_metered_upper_bound() {
        let backend = OpenAiCompatibleBackend::new(OpenAiCompatibleConfig {
            backend_id: "openai-meter-gate".to_owned(),
            endpoint: "http://127.0.0.1".to_owned(),
            api_key: "fixture-key".to_owned(),
            model: "fixture-model".to_owned(),
            temperature: 0.2,
            default_max_output_tokens: 256,
            max_context_tokens: Some(32_768),
            timeout: Duration::from_secs(1),
            structured_output: true,
            max_buffered_events: 8,
        })
        .unwrap();
        let descriptor = backend.meter_descriptor();
        descriptor.validate().unwrap();
        assert_eq!(
            descriptor.accounting,
            ModelTokenAccounting::ConservativeUpperBound
        );

        let mut state = 0x6a09_e667_f3bc_c909_u64;
        for case in 0..10_000_u64 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let text = format!(
                "case={case}; nonce={state:016x}; {}",
                "wire-context-安全".repeat((state as usize % 17) + 1)
            );
            let messages = vec![ModelMessage::text(ModelRole::User, text)];
            let tools = if state & 1 == 0 {
                vec![ModelToolDefinition {
                    name: format!("tool_{}", case % 13),
                    description: "Generated tool for token accounting".to_owned(),
                    input_schema: json!({
                        "type": "object",
                        "properties": {"value": {"type": "string"}}
                    }),
                }]
            } else {
                Vec::new()
            };
            let actual = ModelRequest {
                request_id: ModelRequestId::new(format!("meter-{case}")),
                messages: messages.clone(),
                tools: tools.clone(),
                output_schema: None,
                max_output_tokens: None,
                extensions: BTreeMap::new(),
            };
            let wire_bytes = serde_json::to_vec(&backend.build_request_body(&actual).unwrap())
                .unwrap()
                .len() as u64;
            let upper_bound = backend.count_request_input(&messages, &tools).unwrap();
            assert!(upper_bound >= wire_bytes, "case {case} under-counted");
        }
    }

    #[tokio::test]
    async fn passes_shared_model_backend_conformance_suite() {
        let report = ModelConformanceSuite::default()
            .run(&OpenAiConformanceFixture)
            .await;
        assert!(report.is_conformant(), "{:#?}", report.results());
    }

    #[tokio::test]
    async fn active_stream_may_outlive_its_idle_timeout() {
        let server = PacedSseServer::start(
            vec![
                b"data: {\"choices\":[{\"delta\":{\"content\":\"hello \"}}]}\n\n".to_vec(),
                b"data: {\"choices\":[{\"delta\":{\"content\":\"world\"}}]}\n\n".to_vec(),
                b"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n".to_vec(),
            ],
            Duration::from_millis(550),
        )
        .await
        .unwrap();
        let backend = OpenAiCompatibleBackend::new(OpenAiCompatibleConfig {
            backend_id: "openai-paced-stream".to_owned(),
            endpoint: server.endpoint().to_owned(),
            api_key: "fixture-key".to_owned(),
            model: "fixture-model".to_owned(),
            temperature: 0.0,
            default_max_output_tokens: 64,
            max_context_tokens: Some(8_192),
            timeout: Duration::from_secs(1),
            structured_output: true,
            max_buffered_events: 128,
        })
        .unwrap();
        let started = tokio::time::Instant::now();
        let mut stream = backend
            .start(request(), CancellationToken::new())
            .await
            .unwrap();
        let mut finished = false;
        while let Some(event) = stream.next().await {
            finished |= matches!(
                event.unwrap().payload,
                ModelEvent::Finish {
                    reason: ModelFinishReason::Stop
                }
            );
        }
        assert!(started.elapsed() > Duration::from_secs(1));
        assert!(finished);
        server.finish().await.unwrap();
    }

    fn stress_request(case: &ModelStreamStressCase) -> ModelRequest {
        let mut request = request();
        request.request_id = case.request_id();
        request
    }

    fn stress_wire(case: &ModelStreamStressCase) -> Vec<u8> {
        let fragments = case.text_fragments();
        let data = |value: Value| format!("data: {}\n\n", value);
        match case.fault() {
            ModelStreamStressFault::MalformedFrame => format!(
                "{}data: not-json\n\n{}",
                data(json!({"choices":[{"delta":{"content": fragments[0]}}]})),
                data(json!({"choices":[{"delta":{"content":"must-not-arrive"},"finish_reason":"stop"}]})),
            )
            .into_bytes(),
            ModelStreamStressFault::BufferedBurst if case.index() % 10 == 3 => data(json!({
                "choices": [{"delta": {"tool_calls": [
                    {"index": 0, "id": "burst-a", "function": {"name": "echo", "arguments": "{}"}},
                    {"index": 1, "id": "burst-b", "function": {"name": "echo", "arguments": "{}"}}
                ]}}]
            }))
            .into_bytes(),
            ModelStreamStressFault::BufferedBurst => (0..5)
                .map(|index| {
                    data(json!({
                        "choices": [{"delta": {"content": format!("burst-{index}")}}]
                    }))
                })
                .collect::<String>()
                .into_bytes(),
            ModelStreamStressFault::None
            | ModelStreamStressFault::ExtraAfterTerminal
            | ModelStreamStressFault::CancelBeforePoll => {
                let mut body = format!(
                    "{}{}{}data: [DONE]\n\n",
                    data(json!({"choices":[{"delta":{"content": fragments[0]}}]})),
                    data(json!({"choices":[{"delta":{"content": fragments[1]},"finish_reason":"stop"}]})),
                    data(json!({"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":2}})),
                );
                if case.fault() == ModelStreamStressFault::ExtraAfterTerminal {
                    body.push_str(&data(json!({
                        "choices": [{"delta": {"content": "must-not-arrive"}}]
                    })));
                    body.push_str("data: [DONE]\n\n");
                }
                body.into_bytes()
            }
        }
    }

    #[tokio::test]
    async fn ten_thousand_chunk_fault_and_backpressure_plans_preserve_openai_stream_invariants() {
        let report = ModelStreamStressSuite::default()
            .run("openai-compatible", |case| {
                let cancellation = CancellationToken::new();
                if case.cancel_before_poll() {
                    cancellation.cancel();
                }
                let chunks = case
                    .split_wire(&stress_wire(case))
                    .into_iter()
                    .map(|chunk| Ok::<Bytes, reqwest::Error>(Bytes::from(chunk)));
                Ok(openai_event_stream(
                    stress_request(case),
                    futures_util::stream::iter(chunks).boxed(),
                    cancellation,
                    case.max_buffered_events(),
                ))
            })
            .await;
        assert!(report.is_conformant(), "{report:#?}");
        assert_eq!(report.total_cases(), 10_000);
        assert_eq!(report.successful_cases(), 4_000);
        assert_eq!(report.protocol_failures(), 4_000);
        assert_eq!(report.cancellations(), 2_000);
    }

    #[test]
    fn parses_parallel_tool_calls_into_canonical_sequence() {
        let request = request();
        let events = parse_response(
            &request,
            &json!({
                "choices": [{
                    "message": {"tool_calls": [
                        {"id": "a", "function": {"name": "echo", "arguments": "{\"value\":1}"}},
                        {"id": "b", "function": {"name": "echo", "arguments": "{\"value\":2}"}}
                    ]},
                    "finish_reason": "tool_calls"
                }],
                "usage": {"prompt_tokens": 10, "completion_tokens": 4}
            }),
        )
        .unwrap();
        assert_eq!(events.len(), 8);
        for (index, event) in events.iter().enumerate() {
            event
                .validate_for(&request.request_id, index as u64 + 1)
                .unwrap();
        }
        assert!(matches!(
            events.last().unwrap().payload,
            ModelEvent::Finish {
                reason: ModelFinishReason::ToolCalls
            }
        ));
    }

    #[test]
    fn maps_tool_history_without_flattening_call_identity() {
        let messages = vec![
            ModelMessage {
                role: ModelRole::Assistant,
                content: vec![ModelContent::ToolCall {
                    call_id: ModelToolCallId::new("call-1"),
                    name: "echo".to_owned(),
                    arguments: json!({"value": "hello"}),
                    extensions: BTreeMap::new(),
                }],
            },
            ModelMessage {
                role: ModelRole::Tool,
                content: vec![ModelContent::ToolResult {
                    call_id: ModelToolCallId::new("call-1"),
                    result: json!({"result": "hello"}),
                    is_error: false,
                }],
            },
        ];
        let encoded = encode_messages(&messages, OpenAiToolResultFormat::Json).unwrap();
        assert_eq!(encoded[0]["tool_calls"][0]["id"], "call-1");
        assert_eq!(encoded[1]["tool_call_id"], "call-1");
    }

    #[tokio::test]
    async fn reused_native_tool_ids_are_scoped_and_round_trip_through_history() {
        let mut calls = Vec::new();
        for request_id in ["step-1", "step-2", "step-1"] {
            let mut request = request();
            request.request_id = ModelRequestId::new(request_id);
            let payload = json!({"choices": [{
                "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "reused-native-id",
                    "function": {"name": "echo", "arguments": "{\"value\":1}"}
                }]},
                "finish_reason": "tool_calls"
            }]});
            let wire = format!("data: {payload}\n\ndata: [DONE]\n\n");
            let events = openai_event_stream(
                request,
                stream::iter([Ok(Bytes::from(wire))]).boxed(),
                CancellationToken::new(),
                128,
            )
            .collect::<Vec<_>>()
            .await;
            assert!(events.iter().all(Result::is_ok));
            let (call_id, extensions) = events
                .into_iter()
                .find_map(|event| match event.unwrap().payload {
                    ModelEvent::ToolCallStart {
                        call_id,
                        extensions,
                        ..
                    } => Some((call_id, extensions)),
                    _ => None,
                })
                .expect("tool call start");
            calls.push((call_id, extensions));
        }
        assert_ne!(
            calls[0].0, calls[1].0,
            "different requests must not collide"
        );
        assert_eq!(calls[0], calls[2], "replaying a request keeps its identity");

        let mut history = Vec::new();
        for (call_id, extensions) in calls.into_iter().take(2) {
            history.push(ModelMessage {
                role: ModelRole::Assistant,
                content: vec![ModelContent::ToolCall {
                    call_id: call_id.clone(),
                    name: "echo".to_owned(),
                    arguments: json!({"value": 1}),
                    extensions,
                }],
            });
            history.push(ModelMessage {
                role: ModelRole::Tool,
                content: vec![ModelContent::ToolResult {
                    call_id,
                    result: json!({"value": 1}),
                    is_error: false,
                }],
            });
        }
        // Continuation metadata must survive a process restart, not depend on
        // an adapter-instance lookup table.
        let saved = serde_json::to_vec(&history).unwrap();
        let restored = serde_json::from_slice::<Vec<ModelMessage>>(&saved).unwrap();
        let wire = encode_messages(&restored, OpenAiToolResultFormat::Json).unwrap();
        for pair in wire.chunks_exact(2) {
            assert_eq!(pair[0]["tool_calls"][0]["id"], "reused-native-id");
            assert_eq!(pair[1]["tool_call_id"], "reused-native-id");
        }
    }

    #[tokio::test]
    async fn fragmented_sse_preserves_parallel_tool_call_identity_and_order() {
        let request = request();
        let raw = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[",
            "{\"index\":0,\"id\":\"call-a\",\"function\":{\"name\":\"echo\",\"arguments\":\"{\\\"value\\\":\"}},",
            "{\"index\":1,\"id\":\"call-b\",\"function\":{\"name\":\"echo\",\"arguments\":\"{\\\"value\\\":\"}}",
            "]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[",
            "{\"index\":0,\"function\":{\"arguments\":\"1}\"}},",
            "{\"index\":1,\"function\":{\"arguments\":\"2}\"}}",
            "]},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":4}}\n\n",
            "data: [DONE]\n\n"
        );
        let split = raw.len() / 3;
        let chunks = vec![
            Ok::<Bytes, reqwest::Error>(Bytes::copy_from_slice(&raw.as_bytes()[..split])),
            Ok(Bytes::copy_from_slice(&raw.as_bytes()[split..split + 7])),
            Ok(Bytes::copy_from_slice(&raw.as_bytes()[split + 7..])),
        ];
        let mut stream = openai_event_stream(
            request.clone(),
            stream::iter(chunks).boxed(),
            CancellationToken::new(),
            128,
        );
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            events.push(event.expect("valid event"));
        }
        for (index, event) in events.iter().enumerate() {
            event
                .validate_for(&request.request_id, index as u64 + 1)
                .expect("contiguous sequence");
        }
        let starts = events
            .iter()
            .filter_map(|event| match &event.payload {
                ModelEvent::ToolCallStart { call_id, .. } => Some(call_id.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>();
        let expected = ["call-a", "call-b"].map(|id| scoped_tool_call_id(&request.request_id, id));
        assert_eq!(
            starts,
            expected
                .iter()
                .map(ModelToolCallId::as_str)
                .collect::<Vec<_>>()
        );
        assert!(matches!(
            events.last().map(|event| &event.payload),
            Some(ModelEvent::Finish {
                reason: ModelFinishReason::ToolCalls
            })
        ));
    }

    #[tokio::test]
    async fn streams_ten_thousand_deltas_without_sequence_gaps() {
        let mut bytes = Vec::with_capacity(10_001);
        for _ in 0..10_000 {
            bytes.push(Ok::<Bytes, reqwest::Error>(Bytes::from_static(
                b"data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n",
            )));
        }
        bytes.push(Ok(Bytes::from_static(
            b"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
        )));
        let request = request();
        let mut stream = openai_event_stream(
            request.clone(),
            stream::iter(bytes).boxed(),
            CancellationToken::new(),
            128,
        );
        let mut count = 0_u64;
        while let Some(event) = stream.next().await {
            let event = event.expect("valid event");
            count += 1;
            event
                .validate_for(&request.request_id, count)
                .expect("contiguous sequence");
        }
        assert_eq!(count, 10_001);
    }
}
